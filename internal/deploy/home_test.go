package deploy

// qits-5343: a service that is at home at nodes-control, and the way there and back.

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm/swarmtest"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

func (h *harness) homeOf(app string) homes.Home { return h.driver.HomeOf("dev-" + app) }

func (h *harness) nodesCalled(want ...string) {
	h.t.Helper()
	if got := h.nodes.Called(); !slices.Equal(got, want) {
		h.t.Fatalf("nodes-control was asked %q, want %q", got, want)
	}
}

// Each way to a write of a service, and what it asks of nodes-control.
func TestEachWayToAWriteAsksNodesControl(t *testing.T) {
	version := func(h *harness, want string) {
		h.t.Helper()
		if got := h.state("a"); got != want {
			h.t.Fatalf("a is %q, want %q: %s", got, want, deref(h.deployments("a")[0].Detail))
		}
	}
	for _, c := range []struct {
		name  string
		run   func(h *harness)
		asked []string
	}{
		{"a release", func(h *harness) {
			h.spec("2.0.0", plain)
			h.announce(rel{app: "a", version: "2.0.0"})
			version(h, "2.0.0 ACTIVE")
		}, []string{"PUT"}},
		{"a release that keeps the task", func(h *harness) {
			h.nodes.Set(func() { h.nodes.Keeps = true })
			h.spec("2.0.0", plain)
			h.announce(rel{app: "a", version: "2.0.0"})
			version(h, "2.0.0 ACTIVE")
			mustContain(h.t, deref(h.deployments("a")[0].Detail), "task kept")
			if !h.driver.ServesDeployment(h.ctx, swarm.ServiceSpec{ServiceName: "dev-a", DeploymentID: h.deployments("a")[0].ID}) {
				h.t.Fatal("the kept task does not serve the new deployment")
			}
		}, []string{"PUT"}},
		{"a release that is rolled back", func(h *harness) {
			h.nodes.Set(func() { h.nodes.Outcome = nodescontrol.OutcomeRolledBack })
			h.spec("2.0.0", plain)
			h.announce(rel{app: "a", version: "2.0.0"})
			version(h, "2.0.0 ROLLED_BACK")
		}, []string{"PUT"}},
		{"a release with a volume", func(h *harness) {
			h.spec("2.0.0", plain+"volumes: private:data:/data\nupdate_order: stop-first\n")
			h.announce(rel{app: "a", version: "2.0.0"})
			version(h, "2.0.0 ACTIVE")
			def := h.nodes.Defined()[0]
			if len(def.Directories) != 1 || def.Directories[0].Path != "/data" || def.Project != "qits" || def.Component != "a" {
				h.t.Fatalf("%+v", def)
			}
		}, []string{"PUT"}},
		{"a redeploy", func(h *harness) {
			h.spec("1.0.0", plain)
			if _, err := h.e.Redeploy(h.ctx, h.appID("a")); err != nil {
				h.t.Fatal(err)
			}
			h.drain()
			version(h, "1.0.0 ACTIVE")
		}, []string{"PUT"}},
		{"a restart", func(h *harness) {
			if _, err := h.e.Restart(h.ctx, h.appID("a"), "x"); err != nil {
				h.t.Fatal(err)
			}
			h.drain()
			mustContain(h.t, deref(h.deployments("a")[0].Detail), "restarted by x")
		}, []string{"POST restart"}},
		{"a scale", func(h *harness) {
			for _, n := range []int{0, 1} {
				if _, err := h.e.Scale(h.ctx, h.appID("a"), &n, "x"); err != nil {
					h.t.Fatal(err)
				}
				h.drain()
			}
		}, []string{"PUT replicas", "PUT replicas"}},
		{"a rollback", func(h *harness) {
			h.spec("0.9.0", plain)
			h.seedDeployment(depSeed{app: "a", status: "DECOMMISSIONED", version: "0.9.0", container: "dev-a"})
			h.seedRequest(reqSeed{app: "a", version: "0.9.0", repo: "repo-a", settled: true})
			if _, err := h.e.Rollback(h.ctx, h.appID("a"), &RollbackRequest{Version: "0.9.0", Reason: "why"}, "x"); err != nil {
				h.t.Fatal(err)
			}
			h.drain()
			version(h, "0.9.0 ACTIVE")
		}, []string{"PUT"}},
		{"swarm's own copy put back", func(h *harness) {
			h.spec("2.0.0", plain)
			before := h.deployments("a")[0].ID
			h.announce(rel{app: "a", version: "2.0.0"})
			if done, err := h.driver.RevertTo(h.ctx, "dev-a", before); !done {
				h.t.Fatal("the version before was not put back", err)
			}
		}, []string{"PUT", "POST rollback"}},
		{"a retirement", func(h *harness) {
			if _, err := h.e.Retire(h.ctx, h.appID("a"), nil, "x"); err != nil {
				h.t.Fatal(err)
			}
			h.drain()
			if h.docker.Service("dev-a") != nil || h.homeOf("a").State != homes.Docker || len(h.driver.Nodes.Homes.All()) != 0 {
				h.t.Fatalf("the service is still there, or its home: %+v", h.driver.Nodes.Homes.All())
			}
		}, []string{"DELETE"}},
		{"the removal of an environment", func(h *harness) {
			h.docker.Put(selfSvc, &fakeSvc{Tasks: "Running", ByHand: true, Labels: map[string]string{domain.LabelEnvironment: "another"}})
			if err := h.driver.RemoveEnvironmentContainers(h.ctx, h.env.ID); err != nil {
				h.t.Fatal(err)
			}
		}, []string{"DELETE"}},
		{"a rename", func(h *harness) {
			h.spec("2.0.0", plain+"renamed_from: a\n")
			h.announce(rel{app: "b", version: "2.0.0"})
			if got := h.state("b"); got != "2.0.0 ACTIVE" {
				h.t.Fatalf("b is %q: %s", got, deref(h.deployments("b")[0].Detail))
			}
			if h.docker.Service("dev-a") != nil || h.docker.Service("dev-b") == nil || !slices.Equal(h.rows(), []string{"dev-b nodes"}) {
				h.t.Fatalf("homes %q", h.rows())
			}
		}, []string{"PUT", "DELETE"}},
		{"the alignment of the DNS servers by hand", func(h *harness) {
			h.spec("1.0.0", plain)
			h.e.AlignAtNodes(h.ctx, swarm.ResolverDriftDTO{Services: []swarm.ResolverServiceItem{{Service: "dev-a", Application: "a", Verdict: "rolling"}}})
			h.drain()
		}, []string{"PUT"}},
		{"a crash after the release", func(h *harness) {
			at := time.Now().UTC().Add(-time.Minute)
			h.activeSince(h.deployments("a")[0].ID, at)
			h.docker.Mu.Lock()
			h.docker.Services["dev-a"].Ended = []swarmtest.Task{{Node: "n1", State: "failed", Err: "boom", At: at.Add(time.Second), ExitCode: 1}}
			h.docker.Mu.Unlock()
			h.e.reportCrashes(h.ctx, crashesSaid{crashed: map[string]bool{}, unanswered: map[string]bool{}})
			mustContain(h.t, deref(h.deployments("a")[0].Detail), "crashed at")
		}, nil},
		{"a service that is gone, as observed", func(h *harness) {
			h.docker.Mu.Lock()
			delete(h.docker.Services, "dev-a")
			h.docker.Mu.Unlock()
			for range strikesToDemote + 1 {
				h.e.Observer.ObserveOnce(h.ctx)
			}
			version(h, "1.0.0 GONE")
		}, nil},
		{"a restart before the request", func(h *harness) {
			h.spec("2.0.0", plain)
			row := h.seedDeployment(depSeed{app: "a", status: "STARTING", version: "2.0.0", container: "dev-a"})
			h.seedRequest(reqSeed{app: "a", version: "2.0.0", repo: "repo-a", settled: true, depID: row.ID})
			h.e.SweepInFlight(h.ctx)
			h.drain()
			version(h, "2.0.0 ACTIVE")
		}, []string{"PUT"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.atNodes("a")
			c.run(h)
			h.nodesCalled(c.asked...)
		})
	}
}

func TestWhatNodesControlIsTold(t *testing.T) {
	h := newHarness(t)
	h.driver.Cfg.PlatformDomain = "wohlben.eu"
	h.atNodes("a")
	h.spec("2.0.0", plain+"memory: 128m\nupdate_order: stop-first\n")
	h.announce(rel{app: "a", version: "2.0.0"})
	got := h.nodes.Defined()
	if len(got) != 1 {
		t.Fatalf("%d definitions", len(got))
	}
	r, dep := got[0], h.deployments("a")[0].ID
	if r.Consumer != "qits-deployments" || r.Swarm != "swarm-1" || r.Name != "dev-a" || r.Deployment != dep || r.Replicas != 1 ||
		r.MemoryMb != 128 || !r.Init || r.Update.Order != "stop-first" || r.Update.MonitorSeconds != 30 || r.StopGraceSeconds != 30 {
		t.Fatalf("%+v", r)
	}
	if r.Labels[domain.LabelDeployment] != dep || r.ContainerLabels[domain.LabelDeployment] != dep || r.Environment["OTEL_SERVICE_NAME"] != "a" {
		t.Fatalf("labels %v, container %v, environment %v", r.Labels, r.ContainerLabels, r.Environment)
	}
	if fmt.Sprint(r.RegistryLogin) != "***" || r.RegistryLogin.Username != "deployer" || r.RegistryLogin.Password != "pull-secret" {
		t.Fatal("no login for the platform's registry, or it prints itself")
	}
}

func TestAFailedVersionAtNodesControlLeavesItsEvidenceWithoutSecrets(t *testing.T) {
	h := newHarness(t)
	h.atNodes("a")
	if _, err := h.q.UpsertSetting(h.ctx, store.UpsertSettingParams{ID: ids.New().String(), ApplicationName: "a", EnvironmentName: "dev",
		SettingKey: "API_TOKEN", Value: "hunter2hunter2", Secret: true, UpdatedAt: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	h.nodes.Set(func() {
		h.nodes.Outcome = nodescontrol.OutcomeFailed
		h.nodes.Failed = []nodescontrol.FailedTask{{ID: "t1", State: "failed", Error: sp("task: non-zero exit (1)"), Log: sp("cannot log in with hunter2hunter2")}}
	})
	h.spec("2.0.0", plain)
	h.announce(rel{app: "a", version: "2.0.0"})
	row := h.deployments("a")[0]
	if row.Status != "FAILED" {
		t.Fatalf("%s", row.Status)
	}
	detail := deref(row.Detail)
	mustContain(t, detail, "[the health check said no (unhealthy)]")
	mustContain(t, detail, "--- task t1: failed — task: non-zero exit (1)")
	mustContain(t, detail, "cannot log in with ***")
	if strings.Contains(detail, "hunter2") {
		t.Fatal(detail)
	}
}

// ---------------------------------------------------------------- nodes-control is away

func TestADeploymentWaitsWhileNodesControlIsAwayAndNeverFallsBack(t *testing.T) {
	h := newHarness(t)
	h.atNodes("a")
	h.nodes.Set(func() { h.nodes.Down = true })
	h.spec("2.0.0", plain)
	h.announce(rel{app: "a", version: "2.0.0"})
	if got := h.state("a"); got != "2.0.0 QUEUED" {
		t.Fatalf("a is %q: %s", got, deref(h.deployments("a")[0].Detail))
	}
	mustContain(t, deref(h.deployments("a")[0].Detail), "[waiting for nodes-control")
	// Also long after what else may be waited for.
	if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment SET created_at = created_at - interval '3 days' WHERE application_name = 'a'"); err != nil {
		t.Fatal(err)
	}
	h.e.started = time.Now().Add(-48 * time.Hour)
	h.e.CheckNodes(h.ctx)
	h.e.RetryRedeploys(h.ctx)
	if got := h.state("a"); got != "2.0.0 QUEUED" {
		t.Fatalf("a is %q: %s", got, deref(h.deployments("a")[0].Detail))
	}
	h.nodes.Set(func() { h.nodes.Down = false })
	h.e.CheckNodes(h.ctx)
	h.e.RetryRedeploys(h.ctx)
	h.drain()
	if got := h.state("a"); got != "2.0.0 ACTIVE" {
		t.Fatalf("a is %q: %s", got, deref(h.deployments("a")[0].Detail))
	}
	h.wantEvents("DeploymentFailed", 0)
}

func TestALostAnswerDoesNotRequestAVersionTwice(t *testing.T) {
	h := newHarness(t)
	h.atNodes("a")
	h.nodes.Set(func() { h.nodes.Lose = true })
	h.spec("2.0.0", plain)
	h.announce(rel{app: "a", version: "2.0.0"})
	if got := h.state("a"); got != "2.0.0 ACTIVE" {
		t.Fatalf("a is %q", got)
	}
	h.nodesCalled("PUT") // the result is read before a second one
	if n := len(h.nodes.Defined()); n != 1 {
		t.Fatalf("%d generations", n)
	}
}

func TestAPendingVersionIsAdoptedAfterARestart(t *testing.T) {
	h := newHarness(t)
	id := h.atNodes("a")
	h.nodes.Set(func() { h.nodes.Outcome = nodescontrol.OutcomePending })
	h.spec("2.0.0", plain)
	h.announce(rel{app: "a", version: "2.0.0"}) // no result for too long, so it waits
	if got := h.state("a"); got != "2.0.0 QUEUED" {
		t.Fatalf("a is %q: %s", got, deref(h.deployments("a")[0].Detail))
	}
	h.runsAs("dev-qits-deployments-goservice") // another process
	clear(h.e.heldRedeploys)
	h.nodes.Finish(id, nodescontrol.OutcomeHealthy)
	h.e.SweepInFlight(h.ctx)
	h.drain()
	if got := h.state("a"); got != "2.0.0 ACTIVE" {
		t.Fatalf("a is %q: %s", got, deref(h.deployments("a")[0].Detail))
	}
	h.nodesCalled("PUT")
}

func TestTheDeployersOwnVersionAtNodesControlIsAdoptedByTheNextProcess(t *testing.T) {
	h := newHarness(t)
	const own = "qits-deployments-goservice"
	id := h.atNodes(own)
	h.nodes.Set(func() { h.nodes.Outcome = nodescontrol.OutcomePending })
	row := h.seedDeployment(depSeed{app: own, status: "STARTING", version: "2.0.0", container: "dev-" + own})
	h.nodes.Set(func() {
		s := h.nodes.Services[id]
		s.Results = append([]nodescontrol.Result{{Generation: 2, Operation: "deploy", Deployment: &row.ID, Outcome: "pending"}}, s.Results...)
	})
	// The old version was only started again: its successor is still being pulled.
	h.e.SweepInFlight(h.ctx)
	if got := h.state(own); got != "2.0.0 STARTING" {
		t.Fatalf("it is %q: %s", got, deref(h.deployments(own)[0].Detail))
	}
	h.docker.Mu.Lock()
	h.docker.Services["dev-"+own].DeploymentID = row.ID
	h.docker.Mu.Unlock()
	h.nodes.Finish(id, nodescontrol.OutcomeHealthy)
	h.drain()
	if got := h.state(own); got != "2.0.0 ACTIVE" {
		t.Fatalf("it is %q: %s", got, deref(h.deployments(own)[0].Detail))
	}
	h.nodesCalled()
}

// ---------------------------------------------------------------- the move

func TestAServiceMovesToNodesControlWithItsTask(t *testing.T) {
	h := newHarness(t)
	live := h.atDocker("a")
	h.spec("1.0.0", plain)
	h.nodes.Set(func() { h.nodes.Keeps = true })
	compared, err := h.e.CompareHome(h.ctx, h.appID("a"))
	if err != nil || compared.Blocked != nil || compared.Service != "dev-a" {
		t.Fatalf("%+v, %v", compared, err)
	}
	h.nodesCalled()
	before, err := h.e.MoveHome(h.ctx, h.appID("a"), homes.Nodes, "somebody")
	if err != nil || before.Home.String() != "docker" || before.ApplicationName != "a" || deref(before.EnvironmentName) != "dev" {
		t.Fatalf("%+v, %v", before, err)
	}
	h.drain()
	home := h.homeOf("a")
	if home.State != homes.Nodes || home.Problem != "" || home.ChangedBy != "somebody" {
		t.Fatalf("%+v", home)
	}
	h.nodesCalled("POST takeover", "PUT")
	if d := h.nodes.Defined()[0]; d.Deployment != live || d.Image != "x/a:1.0.0" {
		t.Fatalf("it was defined as %+v", d)
	}
	if svc := h.docker.Service("dev-a"); svc.TaskDep != live || svc.Labels[nodescontrol.LabelID] != home.ID {
		t.Fatalf("%+v", svc)
	}
	listed, err := h.e.Homes(h.ctx)
	if err != nil || len(listed) != 1 || listed[0].Home.String() != "nodes" || deref(listed[0].NodesID) != home.ID {
		t.Fatalf("%+v, %v", listed, err)
	}

	// There is no way back to docker.
	if _, err := h.e.MoveHome(h.ctx, h.appID("a"), homes.Docker, "somebody"); statusOf(t, err) != 409 {
		t.Fatal(err)
	}
	h.nodesCalled("POST takeover", "PUT")
}

func TestAMoveThatWouldTouchATaskDoesNotBegin(t *testing.T) {
	yes, no := true, false
	for _, c := range []struct {
		name string
		says nodescontrol.Comparison
		why  string
	}{
		{"it replaces tasks", nodescontrol.Comparison{Found: &yes, ReplacesTasks: &yes, Changes: []nodescontrol.Change{
			{Field: "environment", Name: sp("X"), Change: "changed", ReplacesTasks: true}}}, "replace the tasks: environment X changed"},
		{"it is not known", nodescontrol.Comparison{Problem: sp("no manager")}, "no manager"},
		{"it is not known without a word", nodescontrol.Comparison{Found: &yes}, "is not known"},
		{"there is none", nodescontrol.Comparison{Found: &no, ReplacesTasks: &no}, "has no service"},
		{"it would fail", nodescontrol.Comparison{Found: &yes, ReplacesTasks: &no, Problems: []string{"no such secret"}}, "no such secret"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.atDocker("a")
			h.spec("1.0.0", plain)
			h.nodes.Set(func() { h.nodes.Comparison = &c.says })
			_, err := h.e.MoveHome(h.ctx, h.appID("a"), homes.Nodes, "x")
			var blocked HomeBlocked
			if !errors.As(err, &blocked) || blocked.Comparison.Blocked == nil {
				t.Fatalf("%v", err)
			}
			mustContain(t, blocked.Why, c.why)
			h.drain()
			// The same on the worker, when it was fine a moment before.
			h.e.moveToNodes(h.ctx, h.appID("a"), "x")
			if home := h.homeOf("a"); home.State != homes.Docker || !strings.Contains(home.Problem, c.why) {
				t.Fatalf("%+v", home)
			}
			h.nodesCalled()
		})
	}
}

func TestAMoveIsRefusedWhenWhatRunsIsNotWhatIsOnRecord(t *testing.T) {
	h := newHarness(t)
	h.atDocker("a")
	h.spec("1.0.0", plain)
	h.docker.Mu.Lock()
	h.docker.Services["dev-a"].DeploymentID = "another"
	h.docker.Mu.Unlock()
	if _, err := h.e.MoveHome(h.ctx, h.appID("a"), homes.Nodes, "x"); statusOf(t, err) != 409 {
		t.Fatal(err)
	}
	if _, err := h.e.MoveHome(h.ctx, h.appID("a"), "elsewhere", "x"); statusOf(t, err) != 400 {
		t.Fatal(err)
	}
	h.nodesCalled()
}

func TestATakeoverThatFailsIsUndone(t *testing.T) {
	h := newHarness(t)
	h.atDocker("a")
	h.spec("1.0.0", plain)
	h.nodes.Set(func() { h.nodes.Outcome = nodescontrol.OutcomeFailed })
	h.e.moveToNodes(h.ctx, h.appID("a"), "x")
	home := h.homeOf("a")
	if home.State != homes.Docker || !strings.Contains(home.Problem, "the takeover failed: the health check said no") {
		t.Fatalf("%+v", home)
	}
	h.nodesCalled("POST takeover", "POST handback")
}

// A move that breaks off at each place where it can, and the next process.
func TestAMoveThatBreaksOffHasOneWriterAndEnds(t *testing.T) {
	for _, c := range []struct {
		name   string
		breaks func(h *harness)
		during homes.State
		ends   homes.State
	}{
		{"nodes-control goes away before the takeover", func(h *harness) {
			h.nodes.Set(func() { h.nodes.Down = true })
			h.home("a", homes.TakingOver, "11111111-1111-4111-8111-111111111111")
			h.e.Driver.FinishMoves(h.ctx)
		}, homes.TakingOver, homes.Nodes},
		{"the process ends before the takeover", func(h *harness) {
			h.home("a", homes.TakingOver, "11111111-1111-4111-8111-111111111111")
		}, homes.TakingOver, homes.Nodes},
		{"the takeover has no result yet", func(h *harness) {
			h.nodes.Set(func() { h.nodes.Outcome = nodescontrol.OutcomePending })
			h.e.moveToNodes(h.ctx, h.appID("a"), "x")
			id := h.homeOf("a").ID
			h.nodes.Finish(id, nodescontrol.OutcomeHealthy)
			h.nodes.Set(func() { h.nodes.Label("dev-a", id) })
		}, homes.TakingOver, homes.Nodes},
		{"nodes-control goes away before a removal", func(h *harness) {
			h.e.moveToNodes(h.ctx, h.appID("a"), "x")
			h.nodes.Set(func() { h.nodes.Down = true })
			_ = h.driver.RemoveService(h.ctx, "dev-a")
		}, homes.Removing, homes.Docker},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.atDocker("a")
			h.spec("1.0.0", plain)
			c.breaks(h)
			h.runsAs("dev-qits-deployments-goservice") // another process, which has only the table
			if got := h.homeOf("a").State; got != c.during {
				t.Fatalf("it is %s, want %s", got, c.during)
			}
			// Nobody writes the service meanwhile.
			h.nodes.Set(func() { h.nodes.Calls = nil })
			h.spec("2.0.0", plain)
			h.announce(rel{app: "a", version: "2.0.0"})
			if got := h.state("a"); got != "2.0.0 QUEUED" {
				t.Fatalf("a is %q: %s", got, deref(h.deployments("a")[0].Detail))
			}
			h.nodesCalled()
			h.nodes.Set(func() { h.nodes.Down = false; h.nodes.Outcome = nodescontrol.OutcomeHealthy })
			h.driver.FinishMoves(h.ctx)
			if home := h.homeOf("a"); home.State != c.ends {
				t.Fatalf("%+v, want %s", home, c.ends)
			}
			h.e.CheckNodes(h.ctx)
			h.e.RetryRedeploys(h.ctx)
			h.drain()
			if got := h.state("a"); got != "2.0.0 ACTIVE" {
				t.Fatalf("a is %q: %s", got, deref(h.deployments("a")[0].Detail))
			}
		})
	}
}

func TestANodesControlThatLostItsDatabaseIsToldAgain(t *testing.T) {
	h := newHarness(t)
	id := h.atNodes("a")
	h.nodes.Set(func() { delete(h.nodes.Services, id) })
	h.spec("2.0.0", plain)
	h.announce(rel{app: "a", version: "2.0.0"})
	if got := h.state("a"); got != "2.0.0 ACTIVE" {
		t.Fatalf("a is %q", got)
	}
	if h.homeOf("a").ID != id || h.nodes.Services[id] == nil {
		t.Fatal("it was not told with the id it had")
	}
}

// Somebody took the label of nodes-control off by hand. A deployment does not take the service over by itself, and one
// call for a move does, although its home says nodes.
func TestAServiceWithoutItsLabelIsTakenOverAgainByOneCall(t *testing.T) {
	h := newHarness(t)
	id := h.atNodes("a")
	h.spec("1.0.0", plain)
	h.nodes.Label("dev-a", "")
	h.spec("2.0.0", plain)
	h.announce(rel{app: "a", version: "2.0.0"})
	h.isNow("a", "2.0.0 FAILED")
	mustContain(t, deref(h.deployments("a")[0].Detail), "take it over again (`qits deployments homes move --to nodes`)")
	h.nodesCalled()
	if h.homeOf("a").State != homes.Nodes {
		t.Fatalf("homes %q", h.rows())
	}

	h.nodes.Set(func() { h.nodes.Keeps = true })
	if _, err := h.e.MoveHome(h.ctx, h.appID("a"), homes.Nodes, "somebody"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	home := h.homeOf("a")
	if home.State != homes.Nodes || home.ID == id || home.Problem != "" || home.ChangedBy != "somebody" || h.docker.Service("dev-a").Labels[nodescontrol.LabelID] != home.ID {
		t.Fatalf("%+v", home)
	}
	h.nodesCalled("POST handback", "POST takeover", "PUT")
	// Once it has its label, the same call changes nothing.
	if _, err := h.e.MoveHome(h.ctx, h.appID("a"), homes.Nodes, "somebody"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	h.nodesCalled("POST handback", "POST takeover", "PUT")
	h.nodes.Set(func() { h.nodes.Keeps = false })
	h.spec("2.0.1", plain)
	h.announce(rel{app: "a", version: "2.0.1"})
	h.isNow("a", "2.0.1 ACTIVE")

	// While it is not known what runs, the call does nothing.
	h.nodes.Label("dev-a", "")
	h.nodes.Set(func() { h.nodes.Stale = true })
	if _, err := h.e.MoveHome(h.ctx, h.appID("a"), homes.Nodes, "somebody"); statusOf(t, err) != 502 {
		t.Fatal(err)
	}
}
