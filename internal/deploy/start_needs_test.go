package deploy

// qits-5570: a start at which something does not answer: what a deployment needs, docker, or the sweep's
// own reading of an event that comes again just then. No answer is no verdict.

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

const (
	withDatabase    = "routes: /x\nresources: postgresql:db\n"
	withCertificate = "routes: /x\ntls: wildcard\n"
)

func (h *harness) database(err error) {
	h.pg.mu.Lock()
	h.pg.err = err
	h.pg.mu.Unlock()
}

// needs are what a deployment needs, with how each goes down and comes back.
var needs = map[string]struct {
	file     string
	down, up func(*harness)
}{
	"the database server": {withDatabase,
		func(h *harness) { h.database(domain.NotReached(errors.New("connection refused"))) },
		func(h *harness) { h.database(nil) }},
	"qits-certificates behind the gateway": {withCertificate,
		func(h *harness) { h.certSrv.handle(jsonReply(http.StatusBadGateway, map[string]string{})) },
		func(h *harness) {
			h.certSrv.handle(jsonReply(http.StatusOK, map[string]any{"serial": "bb", "chain": "c", "key": "k"}))
		}},
	"the registry": {plain,
		func(h *harness) {
			h.docker.SetScript(func(args []string) (swarmRes, bool) {
				return failRes("dial tcp 10.0.0.1:443: connect: connection refused"), args[0] == "pull" || args[0] == "image"
			})
		},
		func(h *harness) { h.docker.SetScript(nil) }},
}

// heldCertificate has a live service with a certificate, without which none is needed.
func (h *harness) heldCertificate() {
	h.docker.Put("dev-other", &fakeSvc{Tasks: "Running", Labels: map[string]string{domain.LabelCertificateSerial: "aa"}})
}

func TestAWaitingReleaseOutlastsANeedThatIsDownAtTheStart(t *testing.T) {
	for name, need := range needs {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.running("", "a", "b")()
			h.heldCertificate()
			h.newProcess()
			h.completeAll()
			need.down(h)
			events := []string{h.waiting("a", "2.0.0", need.file), h.waiting("b", "2.0.1", need.file)}
			h.e.ObserveEvery = 100 * time.Millisecond
			h.works()
			h.becomes("a", "2.0.0 QUEUED")
			h.becomes("b", "2.0.1 QUEUED")
			h.staysBack("a", 0)
			need.up(h)
			h.becomes("a", "2.0.0 ACTIVE")
			h.becomes("b", "2.0.1 ACTIVE")
			for _, ev := range events {
				h.wantOutcome(ev, "DISCHARGED")
			}
			h.wantEvents("DeploymentFailed", 0)
			h.wantEvents("DeploymentStarted", 2) // however often they were tried
		})
	}
}

func TestANeedThatStaysDownIsLoggedOnceAndEndsInAFailure(t *testing.T) {
	for name, need := range needs {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.running("", "a")()
			h.heldCertificate()
			h.newProcess()
			out := h.logs()
			need.down(h)
			h.waiting("a", "2.0.0", need.file)
			h.e.OwedReleaseSweep(h.ctx)
			for range 4 {
				h.e.RetryRedeploys(h.ctx)
			}
			if h.state("a") != "2.0.0 QUEUED" || !waits(h.deployments("a")[0]) {
				t.Fatalf("%s: %s", h.state("a"), deref(h.deployments("a")[0].Detail))
			}
			if n := bytes.Count(out.Bytes(), []byte("level=WARN msg=\"a deployment waits\"")); n != 1 {
				t.Fatalf("said %d times:\n%s", n, out)
			}
			h.ages("a", 2*RedeployRetryDeadline)
			h.e.RetryRedeploys(h.ctx)
			if h.state("a") != "2.0.0 FAILED" {
				t.Fatal(h.state("a"))
			}
			h.wantEvents("DeploymentFailed", 1)
		})
	}
}

// ages has the waiting deployment of app asked for that long ago.
func (h *harness) ages(app string, by time.Duration) {
	h.t.Helper()
	if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment SET created_at = created_at - $2::interval WHERE application_name = $1 AND status = 'QUEUED'", app, by); err != nil {
		h.t.Fatal(err)
	}
}

// What was asked for long before the restart still gets its time after it.
func TestTheGraceBeginsAnewWithTheProcess(t *testing.T) {
	h := newHarness(t)
	h.running("", "a")()
	h.newProcess()
	h.spec("2.0.0", withDatabase)
	d := h.seedDeployment(depSeed{app: "a", status: "QUEUED", version: "2.0.0", created: time.Now().UTC().Add(-3 * RedeployRetryDeadline)})
	h.seedRequest(reqSeed{app: "a", version: "2.0.0", repo: "repo-a", settled: true, depID: d.ID, pkg: "qits/a"})
	h.database(domain.NotReached(errors.New("connection refused")))
	h.completeAll()
	h.e.ObserveEvery = 50 * time.Millisecond
	h.works()
	waitFor(t, func() bool { return waits(h.deployment(d.ID)) })
	h.database(nil)
	h.becomes("a", "2.0.0 ACTIVE")
}

func TestARefusalAtTheStartStillFailsTheRelease(t *testing.T) {
	for name, c := range map[string]struct {
		file   string
		refuse func(*harness)
	}{
		"of the database server": {withDatabase, func(h *harness) { h.database(errors.New("psql container exited 3: ERROR")) }},
		"of qits-certificates":   {withCertificate, func(h *harness) { h.certSrv.handle(jsonReply(http.StatusForbidden, map[string]string{})) }},
		"of the registry, by name": {plain, func(h *harness) {
			h.docker.SetScript(func(args []string) (swarmRes, bool) {
				return failRes("unauthorized"), args[0] == "pull" || args[0] == "image"
			})
		}},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.running("", "a")()
			h.heldCertificate()
			h.newProcess()
			c.refuse(h)
			ev := h.waiting("a", "2.0.0", c.file)
			h.e.OwedReleaseSweep(h.ctx)
			h.drain()
			if h.state("a") != "2.0.0 FAILED" {
				t.Fatal(h.state("a"))
			}
			h.wantOutcome(ev, "DISCHARGED")
		})
	}
}

// Two versions of one application that waited for the same need: the newer one is live in the end, also
// where nothing was live before, and where the live one was seen gone meanwhile.
func TestTheNewerOfTwoVersionsThatWaitedWins(t *testing.T) {
	for _, before := range []string{"ACTIVE", "GONE", ""} {
		t.Run("before: "+before, func(t *testing.T) {
			h := newHarness(t)
			if before != "" {
				h.running("", "a")()
			}
			h.newProcess()
			h.completeAll()
			h.spec("2.0.0", withDatabase)
			h.spec("2.0.1", withDatabase)
			h.database(domain.NotReached(errors.New("connection refused")))
			h.takeRelease("a", "2.0.0")
			h.drain()
			h.takeRelease("a", "2.0.1")
			h.drain()
			if before == "GONE" {
				if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment SET status = 'GONE' WHERE status = 'ACTIVE'"); err != nil {
					t.Fatal(err)
				}
			}
			h.database(nil)
			for range 2 {
				h.e.RetryRedeploys(h.ctx)
				h.drain()
			}
			if h.state("a") != "2.0.1 ACTIVE" {
				t.Fatalf("%v: %s", h.rowsIn(h.env, "a"), deref(h.deployments("a")[0].Detail))
			}
		})
	}
}

// interruptedRunning has version 2.0.0 of app running, and its deployment interrupted by a restart.
func (h *harness) interruptedRunning(app string) (event string, dep store.PdDeployment) {
	h.t.Helper()
	h.running("", app)()
	h.spec("2.0.0", plain)
	h.completeAll()
	dep = h.seedDeployment(depSeed{app: app, status: "STARTING", version: "2.0.0", container: "dev-" + app})
	event = h.seedOrphan(owedSeed{app: app, version: "2.0.0"})
	h.seedRequest(reqSeed{app: app, version: "2.0.0", repo: "repo-" + app, settled: true, depID: dep.ID, pkg: "qits/" + app})
	h.docker.Put("dev-"+app, &fakeSvc{Image: "x/" + app + ":2.0.0", DeploymentID: dep.ID, TaskDep: dep.ID, Tasks: "Running", Replicas: 1,
		UpdateState: "completed", StartedAt: h.docker.Stamp()})
	h.docker.ResetCalls()
	h.newProcess()
	return event, dep
}

func TestAnInterruptedDeploymentIsNotRepeatedWhileDockerDoesNotAnswer(t *testing.T) {
	for name, silent := range map[string]func(args []string) bool{
		"the list of services": func(args []string) bool { return len(args) > 1 && args[0] == "service" && args[1] == "ls" },
		"anything":             func([]string) bool { return true },
	} {
		for _, app := range []string{"a", selfApp} {
			t.Run(name+", "+app, func(t *testing.T) {
				h := newHarness(t)
				ev, dep := h.interruptedRunning(app)
				out := h.logs()
				h.docker.SetScript(func(args []string) (swarmRes, bool) {
					return failRes("Cannot connect to the Docker daemon"), silent(args)
				})
				h.e.SweepInFlight(h.ctx)
				for range 3 {
					h.e.OwedReleaseSweep(h.ctx)
				}
				h.drain()
				if name == "anything" || app != selfApp { // the deployer's own verdict may come from its tasks
					h.wantOutcome(ev, "")
				}
				if n := strings.Count(out.String(), "is not deployed again yet"); n > 1 {
					t.Fatalf("said %d times", n)
				}
				h.docker.SetScript(nil)
				h.e.OwedReleaseSweep(h.ctx) // docker answers, and the observation has not looked yet
				h.e.Observer.ObserveOnce(h.ctx)
				h.e.OwedReleaseSweep(h.ctx)
				h.drain()
				if n := h.updates(app); n != 0 {
					t.Fatalf("deployed %d times more", n)
				}
				if got := h.rowsIn(h.env, app); !slices.Equal(got, []string{"2.0.0 ACTIVE", "1.0.0 DECOMMISSIONED"}) || h.deployment(dep.ID).Status != "ACTIVE" {
					t.Fatalf("rows %v", got)
				}
				h.wantOutcome(ev, "ALREADY_REQUESTED")
			})
		}
	}
}

// The other answer: docker runs another version, so the interrupted one is deployed again.
func TestAnInterruptedDeploymentThatDockerDoesNotRunIsRepeated(t *testing.T) {
	h := newHarness(t)
	ev, dep := h.interruptedRunning("a")
	h.docker.SetScript(func([]string) (swarmRes, bool) { return failRes("Cannot connect to the Docker daemon"), true })
	h.e.SweepInFlight(h.ctx)
	h.docker.SetScript(nil)
	h.docker.Put("dev-a", &fakeSvc{Image: "x/a:1.0.0", DeploymentID: "another", TaskDep: "another", Tasks: "Running", Replicas: 1, UpdateState: "completed"})
	h.e.OwedReleaseSweep(h.ctx)
	h.drain()
	h.wantOutcome(ev, "DISCHARGED")
	if h.state("a") != "2.0.0 ACTIVE" || h.deployment(dep.ID).Status != "FAILED" || h.updates("a") != 1 {
		t.Fatalf("rows %v, %d updates", h.rowsIn(h.env, "a"), h.updates("a"))
	}
}

// during runs fn once, when the function in looks whether its context has ended.
type during struct {
	context.Context
	in   string
	once *sync.Once
	fn   func()
}

func (c during) Err() error {
	if fs := callers(); slices.ContainsFunc(fs[:min(4, len(fs))], func(f string) bool { return strings.HasSuffix(f, c.in) }) {
		c.once.Do(c.fn)
	}
	return c.Context.Err()
}

// The bus delivers an event again whose release an earlier process stored, just when the sweep has read it.
func TestAReleaseWhoseEventComesAgainDuringTheSweepIsDeployedOnce(t *testing.T) {
	h := newHarness(t)
	h.running("", "a")()
	h.newProcess()
	h.completeAll()
	h.docker.ResetCalls()
	ev := h.waiting("a", "2.0.0", plain)
	came := false
	h.e.OwedReleaseSweep(during{h.ctx, ").OwedReleaseSweep", &sync.Once{}, func() {
		came = true
		if err := h.e.HandleSoftwareRelease(h.ctx, ev, busPayload("a", "2.0.0")); err != nil {
			t.Fatal(err)
		}
	}})
	h.drain()
	h.e.OwedReleaseSweep(h.ctx)
	h.drain()
	if !came || h.state("a") != "2.0.0 ACTIVE" || h.updates("a") != 1 {
		t.Fatalf("came %t, %v, %d updates", came, h.rowsIn(h.env, "a"), h.updates("a"))
	}
	h.wantOutcome(ev, "DISCHARGED")
}
