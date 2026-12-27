package deploy

// Replays of the deployer being replaced while it deploys (qits-4722, seen as qpubs-rr-24): the
// process handed its own update to swarm, began another deployment, and was stopped six seconds
// later. They use nothing the fix added, so they run on the code before it too.

import (
	"context"
	"slices"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

const (
	selfApp = "qits-deployments-goservice"
	selfSvc = "dev-" + selfApp
)

// stoppable is the docker CLI of one process: it is killed with the process.
type stoppable struct{ *fakeDocker }

func (s stoppable) Run(ctx context.Context, env []string, stdin, name string, args ...string) (swarm.CmdResult, error) {
	if err := ctx.Err(); err != nil {
		return swarm.CmdResult{}, err
	}
	res, err := s.fakeDocker.Run(ctx, env, stdin, name, args...)
	if ctx.Err() != nil && res.ExitCode != 0 {
		return swarm.CmdResult{}, ctx.Err()
	}
	return res, err
}

// process is one run of the deployer over the harness's database, docker and peers.
type process struct {
	ctx  context.Context
	stop context.CancelFunc
	done chan struct{}
}

// newProcess replaces the harness's engine by a fresh one, as a restart does.
func (h *harness) newProcess() {
	cfg := h.driver.Cfg
	cfg.HealthTimeout = time.Minute
	h.driver = swarm.NewDriver(cfg, stoppable{h.docker})
	o := h.e
	h.e = NewEngine(&Engine{
		Pool: o.Pool, Driver: h.driver, Topology: o.Topology, Settings: o.Settings, HostClaims: o.HostClaims,
		SplitCheck: o.SplitCheck, Resources: o.Resources, DBDrops: o.DBDrops, Egress: o.Egress, PublicClaims: o.PublicClaims,
		Certs: o.Certs, Announcer: o.Announcer, GitHost: o.GitHost, Artifacts: o.Artifacts, Projects: o.Projects,
		Release: o.Release, PlatformDomain: o.PlatformDomain, Log: discardLog,
	})
}

// work runs the queued operations, one after the other, until the process is stopped.
func (h *harness) work() *process {
	p := &process{done: make(chan struct{})}
	p.ctx, p.stop = context.WithCancel(h.ctx)
	h.t.Cleanup(p.stop)
	e := h.e
	go func() {
		defer close(p.done)
		for p.ctx.Err() == nil && len(e.workCh) > 0 {
			(<-e.workCh)(p.ctx)
		}
		e.settleWatches(func(*watch) bool { return true })
	}()
	return p
}

func (p *process) end(t *testing.T) {
	t.Helper()
	p.stop()
	select {
	case <-p.done:
	case <-time.After(10 * time.Second):
		t.Fatal("the stopped process goes on")
	}
}

// takeRelease takes a release off the bus without running it.
func (h *harness) takeRelease(app, version string) string {
	h.t.Helper()
	id := ids.New().String()
	if err := h.e.HandleSoftwareRelease(h.ctx, id, busPayload(app, version)); err != nil {
		h.t.Fatal(err)
	}
	return id
}

func (h *harness) wantEvents(name string, want int) {
	h.t.Helper()
	if got := h.events.named(name); len(got) != want {
		h.t.Fatalf("%d %s, want %d: %v", len(got), name, want, got)
	}
}

func isUpdateOf(args []string, service string) bool {
	return len(args) > 2 && args[0] == "service" && args[1] == "update" && args[len(args)-1] == service
}

// live ships vOld of app and leaves every later update without a verdict.
func (h *harness) live(app string) {
	h.t.Helper()
	h.spec(vOld, "routes: /x\n")
	h.spec(vNew, "routes: /x\n")
	h.ship(app, vOld)
	h.docker.Mu.Lock()
	h.docker.Outcome = func(string) (string, string) { return "updating", "" }
	h.docker.Mu.Unlock()
	h.events.reset()
	h.docker.ResetCalls()
}

func (h *harness) completes(service string) {
	h.docker.Mu.Lock()
	defer h.docker.Mu.Unlock()
	h.docker.Outcome = nil
	svc := h.docker.Services[service]
	svc.UpdateState, svc.TaskDep = "completed", svc.DeploymentID
}

func TestReplayADeploymentTheSuccessorTakesOverIsNotAnnouncedAsFailed(t *testing.T) {
	h := newHarness(t)
	h.live("qits-public")
	h.newProcess()
	h.takeRelease("qits-public", vNew)
	old := h.work()
	waitFor(t, func() bool { return len(h.docker.CallsLike("service", "update")) > 0 })
	old.end(t)

	h.wantEvents("DeploymentFailed", 0)
	if r := h.requests("qits-public")[0]; deref(r.DeploymentStatus) != "STARTING" {
		t.Fatalf("the request shows %s", deref(r.DeploymentStatus))
	}

	h.completes("dev-qits-public")
	h.newProcess()
	h.e.SweepInFlight(h.ctx)
	rows := h.deployments("qits-public")
	if len(rows) != 2 || rows[0].Status != "ACTIVE" || rows[1].Status != "DECOMMISSIONED" {
		t.Fatalf("rows %+v", rows)
	}
	mustContain(t, deref(rows[0].Detail), "adopted at startup")
	h.wantEvents("DeploymentFailed", 0)
	h.wantEvents("DeploymentActive", 1)
}

func TestReplayADeployerBeingReplacedBeginsNoOtherDeployment(t *testing.T) {
	h := newHarness(t)
	h.docker.Self = selfSvc
	h.docker.Put(selfSvc, &fakeSvc{Image: "registry/qits/" + selfApp + ":" + vOld, DeploymentID: "previous", Tasks: "Running", Replicas: 1})
	h.live("qits-public")
	h.newProcess()
	h.takeRelease(selfApp, vNew)
	h.takeRelease("qits-public", vNew)
	old := h.work()
	waitFor(t, func() bool {
		return slices.ContainsFunc(h.docker.CallsLike("service", "update"), func(a []string) bool { return isUpdateOf(a, selfSvc) })
	})
	select { // the seconds until swarm stops it
	case <-old.done:
	case <-time.After(300 * time.Millisecond):
	}
	if rows := h.deployments("qits-public"); len(rows) != 1 {
		t.Fatalf("the replaced process began a deployment: %+v", rows[0])
	}
	old.end(t)
	h.wantEvents("DeploymentFailed", 0)
	if n := len(h.docker.CallsLike("pull")); n != 1 {
		t.Fatalf("%d pulls, want the deployer's own", n)
	}

	// The successor serves, ends its own deployment and takes up the release that waited.
	h.completes(selfSvc)
	h.newProcess()
	h.e.SweepInFlight(h.ctx)
	waitFor(t, func() bool { h.drain(); return h.deployments(selfApp)[0].Status == "ACTIVE" })
	h.e.OwedReleaseSweep(h.ctx)
	h.drain()
	if row := h.deployments("qits-public")[0]; row.Status != "ACTIVE" || deref(row.Version) != vNew {
		t.Fatalf("row %+v", row)
	}
	h.wantEvents("DeploymentFailed", 0)
}

// Stopped before swarm has the update: the next process deploys, and nobody heard of a failure.
func TestReplayAStopBeforeTheUpdateReachedSwarm(t *testing.T) {
	for name, at := range map[string]func([]string) bool{
		"while the image is pulled": func(a []string) bool { return a[0] == "pull" },
		"as docker refuses the update": func(a []string) bool {
			return isUpdateOf(a, "dev-qits-public") && slices.Contains(a, "--image")
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.live("qits-public")
			h.newProcess()
			h.takeRelease("qits-public", vNew)
			var old *process
			ready := make(chan struct{})
			h.docker.SetScript(func(args []string) (swarmRes, bool) {
				if at(args) {
					<-ready
					old.stop()
					return failRes("Error response from daemon"), true
				}
				return swarmRes{}, false
			})
			old = h.work()
			close(ready)
			<-old.done
			h.wantEvents("DeploymentFailed", 0)
			if r := h.requests("qits-public")[0]; deref(r.DeploymentStatus) != "STARTING" {
				t.Fatalf("the request shows %s", deref(r.DeploymentStatus))
			}

			h.docker.SetScript(nil)
			h.docker.Outcome = nil
			h.newProcess()
			h.e.SweepInFlight(h.ctx)
			rows := h.deployments("qits-public")
			if len(rows) != 2 || rows[0].Status != "ACTIVE" || len(h.requests("qits-public")) != 2 {
				t.Fatalf("rows %+v", rows)
			}
			h.wantEvents("DeploymentFailed", 0)
			h.wantEvents("DeploymentActive", 1)
		})
	}
}

func TestReplayADeploymentThatReallyFailedAroundTheReplacementIsAnnouncedOnce(t *testing.T) {
	h := newHarness(t)
	h.live("qits-public")
	h.newProcess()
	h.takeRelease("qits-public", vNew)
	old := h.work()
	waitFor(t, func() bool { return len(h.docker.CallsLike("service", "update")) > 0 })
	old.end(t)

	// Swarm takes the update back while no deployer runs.
	h.docker.Mu.Lock()
	svc := h.docker.Services["dev-qits-public"]
	h.docker.Revert(svc)
	svc.UpdateState, svc.UpdateMsg, svc.StartedAt = "rollback_completed", "task failed its health check", h.docker.Stamp()
	h.docker.Mu.Unlock()

	h.newProcess()
	h.e.SweepInFlight(h.ctx)
	rows := h.deployments("qits-public")
	if rows[0].Status != "ROLLED_BACK" || rows[1].Status != "ACTIVE" {
		t.Fatalf("rows %s, %s", rows[0].Status, rows[1].Status)
	}
	h.wantEvents("DeploymentFailed", 1)
	p := h.events.named("DeploymentFailed")[0].Payload
	if p["status"] != "ROLLED_BACK" || p["detail"] != "[task failed its health check]" || p["version"] != vNew || p["environmentName"] != "dev" {
		t.Fatalf("payload %v", p)
	}
}
