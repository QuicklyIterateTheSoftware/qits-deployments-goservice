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
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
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
		"of the database server": {withDatabase, func(h *harness) { h.database(errors.New("creating the database: ERROR")) }},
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

// --- qits-5653 -----------------------------------------------------------------------------------

type actingPg struct {
	*fakePg
	act func()
}

func (p actingPg) EnsureDatabase(ctx context.Context, envName, dbName, roleName, password string, stored *string) (string, error) {
	p.act()
	return p.fakePg.EnsureDatabase(ctx, envName, dbName, roleName, password, stored)
}

func (h *harness) assertLeverFree(app string) {
	h.t.Helper()
	if _, err := h.e.Redeploy(h.ctx, h.appID(app)); err != nil {
		h.t.Fatalf("lever blocked for %s: %v", app, err)
	}
	h.drain()
}

func TestAHeldReleaseWhoseTagIsGoneOutlastsAnOutage(t *testing.T) {
	for _, outage := range []bool{false, true} {
		t.Run(map[bool]string{false: "without outage", true: "with outage"}[outage], func(t *testing.T) {
			h := newHarness(t)
			h.spec("1.0.0", heldSettings+"resources: postgresql:db\n")
			heldBusRelease(h, shop, "1.0.0", "shop-rr-1")
			id := h.requests(shop)[0].ID
			h.git.lose("refs/tags/1.0.0")
			if outage {
				h.database(domain.NotReached(errors.New("connection refused")))
			}
			if _, err := h.e.ApproveRequest(h.ctx, id, "alice"); err != nil {
				t.Fatal(err)
			}
			h.drain()
			if outage {
				if h.state(shop) != "1.0.0 QUEUED" {
					t.Fatalf("expected QUEUED while db is down, got %s", h.state(shop))
				}
				h.database(nil)
				h.e.RetryRedeploys(h.ctx)
				h.drain()
			}
			h.wantRealSettings()
		})
	}
}

func TestAManualReleaseWithoutDeploymentsYmlOutlastsAnOutage(t *testing.T) {
	h := newHarness(t)
	needs["the registry"].down(h)
	h.announce(rel{app: "a", version: "1.0.0"})
	if h.state("a") != "1.0.0 QUEUED" {
		t.Fatalf("expected QUEUED, got %s: %s", h.state("a"), deref(h.deployments("a")[0].Detail))
	}
	needs["the registry"].up(h)
	h.e.RetryRedeploys(h.ctx)
	h.drain()
	if d := h.deployments("a")[0]; d.Status != "ACTIVE" || deref(d.CommitSha) != "sha-1.0.0" {
		t.Fatalf("expected ACTIVE with sha-1.0.0, got %s %q: %s", d.Status, deref(d.CommitSha), deref(d.Detail))
	}
}

func TestADatabaseBlipDuringARetryDoesNotLeaveARowQueued(t *testing.T) {
	t.Run("waiting for a need", func(t *testing.T) {
		h := newHarness(t)
		h.running("", "a")()
		h.newProcess()
		h.completeAll()
		h.spec("2.0.0", withDatabase)
		h.database(domain.NotReached(errors.New("connection refused")))
		h.takeRelease("a", "2.0.0")
		h.drain()
		repair := h.breaks("pd_deployment", "UPDATE", "NEW.status = 'STARTING'", "57P01")
		h.e.RetryRedeploys(h.ctx)
		repair()
		h.database(nil)
		for range 3 {
			h.e.RetryRedeploys(h.ctx)
			h.drain()
		}
		if h.state("a") != "2.0.0 ACTIVE" {
			t.Fatalf("stuck: %s", h.state("a"))
		}
		h.assertLeverFree("a")
	})

	t.Run("waiting for the git host", func(t *testing.T) {
		h := newHarness(t)
		h.running("", "a")()
		h.newProcess()
		h.completeAll()
		h.git.atCommit("refs/tags/1.0.0", specPath, http.StatusServiceUnavailable, "")
		if _, err := h.e.Redeploy(h.ctx, h.appID("a")); err != nil {
			t.Fatal(err)
		}
		h.drain()
		h.spec("1.0.0", plain)
		repair := h.breaks("pd_deployment", "UPDATE", "NEW.status = 'STARTING'", "57P01")
		h.e.RetryRedeploys(h.ctx)
		repair()
		for range 3 {
			h.e.RetryRedeploys(h.ctx)
			h.drain()
		}
		if h.state("a") != "1.0.0 ACTIVE" {
			t.Fatalf("stuck: %s", h.state("a"))
		}
		h.assertLeverFree("a")
	})

	t.Run("approving a held release", func(t *testing.T) {
		h := newHarness(t)
		id := heldShop(h)
		h.git.lose("refs/tags/1.0.0")
		repair := h.breaks("pd_deployment", "UPDATE", "NEW.status = 'STARTING'", "57P01")
		if _, err := h.e.ApproveRequest(h.ctx, id, "alice"); err != nil {
			t.Fatal(err)
		}
		h.drain()
		repair()
		h.e.RetryRedeploys(h.ctx)
		h.drain()
		h.wantRealSettings()
		h.assertLeverFree(shop)
	})

	t.Run("superseding a held release", func(t *testing.T) {
		h := newHarness(t)
		h.running("", "a")()
		h.newProcess()
		h.completeAll()
		h.spec("2.0.0", withDatabase)
		h.spec("2.0.1", plain)
		h.database(domain.NotReached(errors.New("connection refused")))
		h.takeRelease("a", "2.0.0")
		h.drain()
		h.takeRelease("a", "2.0.1")
		h.drain()
		repair := h.breaks("pd_deployment", "UPDATE", "NEW.status = 'SUPERSEDED'", "57P01")
		h.e.RetryRedeploys(h.ctx)
		if n := len(h.e.heldRedeploys); n != 1 {
			t.Fatalf("expected waiting job to remain held after SUPERSEDED blip, got %d", n)
		}
		repair()
		h.e.RetryRedeploys(h.ctx)
		if got := h.rowsIn(h.env, "a"); !slices.Equal(got, []string{"2.0.1 ACTIVE", "2.0.0 SUPERSEDED", "1.0.0 DECOMMISSIONED"}) {
			t.Fatalf("rows %v", got)
		}
		h.assertLeverFree("a")
	})
}

func TestADatabaseBlipWhenAWaitIsStoredStillRetries(t *testing.T) {
	h := newHarness(t)
	h.running("", "a")()
	h.newProcess()
	h.completeAll()
	h.spec("2.0.0", withDatabase)
	h.database(domain.NotReached(errors.New("connection refused")))
	repair := h.breaks("pd_deployment", "UPDATE", "NEW.status = 'QUEUED'", "57P01")
	h.takeRelease("a", "2.0.0")
	h.drain()
	if h.state("a") != "2.0.0 STARTING" {
		t.Fatalf("expected STARTING while QUEUED write was blocked, got %s", h.state("a"))
	}
	repair()
	// While the dependency is still down, the retry transitions the row back to QUEUED.
	h.e.RetryRedeploys(h.ctx)
	h.drain()
	if h.state("a") != "2.0.0 QUEUED" {
		t.Fatalf("expected QUEUED after DB returned, got %s", h.state("a"))
	}
	h.database(nil)
	h.e.RetryRedeploys(h.ctx)
	h.drain()
	if h.state("a") != "2.0.0 ACTIVE" {
		t.Fatalf("expected 2.0.0 ACTIVE, got %s", h.state("a"))
	}
	h.wantEvents("DeploymentFailed", 0)
	h.assertLeverFree("a")
}

func TestADatabaseOutageMidDeploymentStillSettles(t *testing.T) {
	t.Run("while waiting for a need", func(t *testing.T) {
		h := newHarness(t)
		h.running("", "a")()
		h.newProcess()
		h.completeAll()
		h.spec("2.0.0", withDatabase)
		var repair func()
		h.database(domain.NotReached(errors.New("connecting to dev-qits-oci-postgresql-private: connection refused")))
		h.e.Resources.Pg = actingPg{h.pg, func() {
			if repair == nil {
				repair = h.hides("pd_deployment")
			}
		}}
		h.takeRelease("a", "2.0.0")
		h.drain()
		repair()
		h.database(nil)
		for range 3 {
			h.e.RetryRedeploys(h.ctx)
			h.e.RetrySpecReads(h.ctx)
			h.e.OwedReleaseSweep(h.ctx)
			h.drain()
		}
		if h.state("a") != "2.0.0 ACTIVE" {
			t.Fatalf("stuck: %s", h.state("a"))
		}
		h.wantEvents("DeploymentFailed", 0)
		h.assertLeverFree("a")
	})

	t.Run("during recordFailure", func(t *testing.T) {
		h := newHarness(t)
		h.running("", "a")()
		h.newProcess()
		h.completeAll()
		h.spec("2.0.0", withDatabase)
		var repair func()
		h.database(errors.New("creating the database: ERROR: permission denied"))
		h.e.Resources.Pg = actingPg{h.pg, func() {
			if repair == nil {
				repair = h.hides("pd_deployment")
			}
		}}
		h.events.reset()
		h.takeRelease("a", "2.0.0")
		h.drain()
		h.wantEvents("DeploymentFailed", 0)
		repair()
		h.database(nil)
		h.e.RetryRedeploys(h.ctx)
		h.drain()
		if h.state("a") != "2.0.0 FAILED" {
			t.Fatalf("expected 2.0.0 FAILED, got %s", h.state("a"))
		}
		h.wantEvents("DeploymentFailed", 1)
		h.assertLeverFree("a")
	})

	t.Run("during cutOver", func(t *testing.T) {
		h := newHarness(t)
		h.running("", "a")()
		h.newProcess()
		h.completeAll()
		h.spec("2.0.0", plain)
		repair := h.breaks("pd_deployment", "UPDATE", "NEW.status = 'ACTIVE'", "57P01")
		h.events.reset()
		h.takeRelease("a", "2.0.0")
		h.drain()
		if h.state("a") != "2.0.0 STARTING" {
			t.Fatalf("expected 2.0.0 STARTING while cutOver was blocked, got %s", h.state("a"))
		}
		h.wantEvents("DeploymentActive", 0)
		repair()
		h.e.RetryRedeploys(h.ctx)
		h.drain()
		if got := h.rowsIn(h.env, "a"); !slices.Equal(got, []string{"2.0.0 ACTIVE", "1.0.0 DECOMMISSIONED"}) {
			t.Fatalf("rows %v", got)
		}
		h.wantEvents("DeploymentActive", 1)
		h.assertLeverFree("a")
	})
}

func TestDeferredSettlementsDoNotClobberNewerOrSettledState(t *testing.T) {
	t.Run("deferred cutOver does not replace a newer ACTIVE deployment", func(t *testing.T) {
		h := newHarness(t)
		h.running("", "a")()
		h.newProcess()
		h.completeAll()
		h.spec("2.0.0", plain)
		h.spec("2.0.1", plain)

		// Block only 2.0.0's cutOver to ACTIVE so 2.0.0 stays deferred even while 2.0.1 deploys and goes live.
		repair := h.breaks("pd_deployment", "UPDATE", "NEW.status = 'ACTIVE' AND NEW.version = '2.0.0'", "57P01")
		h.takeRelease("a", "2.0.0")
		h.drain()
		if h.state("a") != "2.0.0 STARTING" {
			t.Fatalf("expected 2.0.0 STARTING while cutOver was blocked, got %s", h.state("a"))
		}

		h.takeRelease("a", "2.0.1")
		h.drain()
		if got := h.rowsIn(h.env, "a"); !slices.Equal(got, []string{"2.0.1 ACTIVE", "2.0.0 STARTING", "1.0.0 DECOMMISSIONED"}) {
			t.Fatalf("rows before flush: %v", got)
		}

		repair()
		h.events.reset()
		h.e.RetryRedeploys(h.ctx)
		h.drain()
		if got := h.rowsIn(h.env, "a"); !slices.Equal(got, []string{"2.0.1 ACTIVE", "2.0.0 SUPERSEDED", "1.0.0 DECOMMISSIONED"}) {
			t.Fatalf("rows after flush: %v", got)
		}
		h.wantEvents("DeploymentActive", 0)
		h.assertLeverFree("a")
	})

	t.Run("new release settles a deferred cutOver before deploying", func(t *testing.T) {
		h := newHarness(t)
		h.running("", "a")()
		h.newProcess()
		h.completeAll()
		h.spec("2.0.0", plain)
		h.spec("2.0.1", plain)

		repair := h.breaks("pd_deployment", "UPDATE", "NEW.status = 'ACTIVE'", "57P01")
		h.takeRelease("a", "2.0.0")
		h.drain()
		if h.state("a") != "2.0.0 STARTING" {
			t.Fatalf("expected 2.0.0 STARTING while cutOver was blocked, got %s", h.state("a"))
		}

		// Postgres returns and 2.0.1 arrives before RetryRedeploys.
		repair()
		h.takeRelease("a", "2.0.1")
		h.drain()
		h.e.RetryRedeploys(h.ctx)
		h.drain()
		if got := h.rowsIn(h.env, "a"); !slices.Equal(got, []string{"2.0.1 ACTIVE", "2.0.0 DECOMMISSIONED", "1.0.0 DECOMMISSIONED"}) {
			t.Fatalf("rows %v", got)
		}
		h.assertLeverFree("a")
	})

	t.Run("scale to 0 settles a deferred cutOver before scaling", func(t *testing.T) {
		h := newHarness(t)
		h.running("", "a")()
		h.newProcess()
		h.completeAll()
		h.spec("2.0.0", plain)

		repair := h.breaks("pd_deployment", "UPDATE", "NEW.status = 'ACTIVE'", "57P01")
		h.takeRelease("a", "2.0.0")
		h.drain()
		if h.state("a") != "2.0.0 STARTING" {
			t.Fatalf("expected 2.0.0 STARTING while cutOver was blocked, got %s", h.state("a"))
		}

		repair()
		zero := 0
		if _, err := h.e.Scale(h.ctx, h.env.ID+":a", &zero, "op"); err != nil {
			t.Fatalf("Scale(0): %v", err)
		}
		h.drain()
		h.e.RetryRedeploys(h.ctx)
		h.drain()
		if got := h.rowsIn(h.env, "a"); !slices.Equal(got, []string{"2.0.0 SCALED_TO_ZERO", "1.0.0 DECOMMISSIONED"}) {
			t.Fatalf("rows %v", got)
		}
	})

	t.Run("deferred recordFailure does not overwrite an already-settled row", func(t *testing.T) {
		h := newHarness(t)
		h.running("", "a")()
		h.newProcess()
		h.completeAll()
		h.spec("2.0.0", withDatabase)
		var repair func()
		h.database(errors.New("creating the database: ERROR: permission denied"))
		h.e.Resources.Pg = actingPg{h.pg, func() {
			if repair == nil {
				repair = h.hides("pd_deployment")
			}
		}}
		h.takeRelease("a", "2.0.0")
		h.drain()
		repair()
		h.database(nil)

		// Another path already settled 2.0.0 before the deferred failure flushes.
		depA := h.deployments("a")[0]
		now := time.Now().UTC()
		if err := store.New(h.pool).UpdateDeploymentStatus(h.ctx, store.UpdateDeploymentStatusParams{
			ID: depA.ID, Status: "DECOMMISSIONED", FinishedAt: &now,
		}); err != nil {
			t.Fatal(err)
		}

		h.events.reset()
		h.e.RetryRedeploys(h.ctx)
		h.drain()
		if got := h.deployment(depA.ID).Status; got != "DECOMMISSIONED" {
			t.Fatalf("expected DECOMMISSIONED, got %s", got)
		}
		h.wantEvents("DeploymentFailed", 0)
	})

	t.Run("deferred supersede does not overwrite an already-settled row", func(t *testing.T) {
		h := newHarness(t)
		h.running("", "a")()
		h.newProcess()
		depA := h.seedDeployment(depSeed{app: "a", status: "STARTING", version: "2.0.0", container: "dev-a"})

		repair := h.breaks("pd_deployment", "UPDATE", "NEW.status = 'SUPERSEDED'", "57P01")
		h.e.supersede(h.ctx, depA, "[superseded]")
		if got := h.deployment(depA.ID).Status; got != "STARTING" {
			t.Fatalf("expected STARTING while supersede was blocked, got %s", got)
		}
		repair()

		now := time.Now().UTC()
		if err := store.New(h.pool).UpdateDeploymentStatus(h.ctx, store.UpdateDeploymentStatusParams{
			ID: depA.ID, Status: "DECOMMISSIONED", FinishedAt: &now,
		}); err != nil {
			t.Fatal(err)
		}

		h.e.RetryRedeploys(h.ctx)
		h.drain()
		if got := h.deployment(depA.ID).Status; got != "DECOMMISSIONED" {
			t.Fatalf("expected DECOMMISSIONED, got %s", got)
		}
	})

	t.Run("deferred settleAdopted does not replace a newer ACTIVE deployment", func(t *testing.T) {
		h := newHarness(t)
		h.running("", "a")()
		h.newProcess()
		h.completeAll()
		h.spec("2.0.1", plain)

		depA := h.seedDeployment(depSeed{app: "a", status: "STARTING", version: "2.0.0", container: "dev-a"})
		h.docker.Put("dev-a", &fakeSvc{
			Image: "x/a:2.0.0", DeploymentID: depA.ID, TaskDep: depA.ID, Tasks: "Running", Replicas: 1,
			UpdateState: "completed", StartedAt: h.docker.Stamp(),
		})
		a := h.e.rowSpec(h.ctx, depA)

		repair := h.breaks("pd_deployment", "UPDATE", "NEW.status = 'ACTIVE' AND NEW.version = '2.0.0'", "57P01")
		h.e.settleAdopted(h.ctx, a, swarm.ConvergeResult{Status: swarm.ConvergeHealthy})
		if got := h.deployment(depA.ID).Status; got != "STARTING" {
			t.Fatalf("expected STARTING while settleAdopted was blocked, got %s", got)
		}

		h.takeRelease("a", "2.0.1")
		h.drain()
		if got := h.rowsIn(h.env, "a"); !slices.Equal(got, []string{"2.0.1 ACTIVE", "2.0.0 STARTING", "1.0.0 DECOMMISSIONED"}) {
			t.Fatalf("rows before flush: %v", got)
		}

		repair()
		h.events.reset()
		h.e.RetryRedeploys(h.ctx)
		h.drain()
		if got := h.rowsIn(h.env, "a"); !slices.Equal(got, []string{"2.0.1 ACTIVE", "2.0.0 SUPERSEDED", "1.0.0 DECOMMISSIONED"}) {
			t.Fatalf("rows after flush: %v", got)
		}
		h.wantEvents("DeploymentActive", 0)
		h.assertLeverFree("a")
	})
}

func TestANewerVersionWinsWhileAnOlderWaits(t *testing.T) {
	down := domain.NotReached(errors.New("connection refused"))
	for _, newerNeeds := range []bool{false, true} {
		t.Run(map[bool]string{false: "newer goes live without the need", true: "newer waits for the same need"}[newerNeeds], func(t *testing.T) {
			h := newHarness(t)
			h.running("", "a")()
			h.newProcess()
			h.completeAll()
			h.docker.ResetCalls()
			h.spec("2.0.0", withDatabase)
			h.spec("2.0.1", map[bool]string{true: withDatabase, false: plain}[newerNeeds])
			h.database(down)
			h.takeRelease("a", "2.0.0")
			h.drain()
			h.takeRelease("a", "2.0.1")
			h.drain()
			for range 3 {
				h.e.RetryRedeploys(h.ctx)
				h.drain()
			}
			h.database(nil)
			for range 3 {
				h.e.RetryRedeploys(h.ctx)
				h.drain()
			}
			if h.state("a") != "2.0.1 ACTIVE" {
				t.Fatalf("got %s, rows %v", h.state("a"), h.rowsIn(h.env, "a"))
			}
			if !newerNeeds {
				if got := h.rowsIn(h.env, "a"); !slices.Equal(got, []string{"2.0.1 ACTIVE", "2.0.0 SUPERSEDED", "1.0.0 DECOMMISSIONED"}) {
					t.Fatalf("rows %v", got)
				}
			}
			h.assertLeverFree("a")
		})
	}

	t.Run("newer fails while older waits", func(t *testing.T) {
		h := newHarness(t)
		h.running("", "a")()
		h.newProcess()
		h.completeAll()
		h.spec("2.0.0", withDatabase)
		h.spec("2.0.1", plain)
		h.database(down)
		h.takeRelease("a", "2.0.0")
		h.drain()
		h.docker.Mu.Lock()
		h.docker.Outcome = func(string) (string, string) { return "rollback_completed", "sick" }
		h.docker.Mu.Unlock()
		h.takeRelease("a", "2.0.1")
		h.drain()
		h.completeAll()
		h.database(nil)
		h.e.RetryRedeploys(h.ctx)
		h.drain()
		if got := h.rowsIn(h.env, "a"); !slices.Equal(got, []string{"2.0.1 ROLLED_BACK", "2.0.0 ACTIVE", "1.0.0 DECOMMISSIONED"}) {
			t.Fatalf("rows %v", got)
		}
		h.assertLeverFree("a")
	})

	t.Run("levers are free after the deadline", func(t *testing.T) {
		h := newHarness(t)
		h.running("", "a")()
		h.newProcess()
		h.completeAll()
		h.spec("2.0.0", withDatabase)
		h.spec("2.0.1", withDatabase)
		h.database(down)
		h.takeRelease("a", "2.0.0")
		h.drain()
		h.takeRelease("a", "2.0.1")
		h.drain()
		h.ages("a", 2*RedeployRetryDeadline)
		h.e.RetryRedeploys(h.ctx)
		h.drain()
		if n := len(h.e.heldRedeploys); n != 0 {
			t.Fatalf("%d still held", n)
		}
		h.wantEvents("DeploymentFailed", 2)
		h.database(nil)
		h.assertLeverFree("a")
	})
}

func TestAWaitingRetryPullsOnlyOnce(t *testing.T) {
	h := newHarness(t)
	h.running("", "a")()
	h.newProcess()
	h.completeAll()
	h.e.PullRetryDelays = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}
	needs["the registry"].down(h)
	h.spec("2.0.0", plain)
	h.docker.ResetCalls()
	h.takeRelease("a", "2.0.0")
	h.drain()
	if n := len(h.docker.CallsLike("pull")); n != 4 {
		t.Fatalf("first attempt pulled %d times, want 4", n)
	}
	if h.state("a") != "2.0.0 QUEUED" {
		t.Fatalf("expected QUEUED, got %s", h.state("a"))
	}
	h.docker.ResetCalls()
	h.e.RetryRedeploys(h.ctx)
	h.drain()
	if n := len(h.docker.CallsLike("pull")); n != 1 {
		t.Fatalf("waiting retry pulled %d times, want 1", n)
	}
	needs["the registry"].up(h)
	h.e.RetryRedeploys(h.ctx)
	h.drain()
	if h.state("a") != "2.0.0 ACTIVE" {
		t.Fatalf("expected ACTIVE, got %s", h.state("a"))
	}
}

func TestAnInterruptedDeploymentStillUpdatingIsNotRepeated(t *testing.T) {
	h := newHarness(t)
	ev, dep := h.interruptedRunning("a")
	h.docker.Put("dev-a", &fakeSvc{
		Image: "x/a:2.0.0", DeploymentID: dep.ID, TaskDep: "old-dep", Tasks: "Running", Replicas: 1,
		UpdateState: "updating", StartedAt: h.docker.Stamp(),
	})
	h.docker.SetScript(func([]string) (swarmRes, bool) {
		return failRes("Cannot connect to the Docker daemon"), true
	})
	h.e.SweepInFlight(h.ctx)
	h.docker.SetScript(nil)

	// While swarm is still updating with the old task running (ServesDeployment == false), do not redeploy.
	h.e.OwedReleaseSweep(h.ctx)
	h.drain()
	if n := h.updates("a"); n != 0 {
		t.Fatalf("redeployed %d times while still updating", n)
	}
	h.wantOutcome(ev, "")

	// Once the update finishes, observation recovers the interrupted deployment.
	h.docker.Put("dev-a", &fakeSvc{
		Image: "x/a:2.0.0", DeploymentID: dep.ID, TaskDep: dep.ID, Tasks: "Running", Replicas: 1,
		UpdateState: "completed", StartedAt: h.docker.Stamp(),
	})
	h.e.Observer.ObserveOnce(h.ctx)
	h.e.OwedReleaseSweep(h.ctx)
	h.drain()
	if n := h.updates("a"); n != 0 {
		t.Fatalf("deployed %d times after completion", n)
	}
	if h.deployment(dep.ID).Status != "ACTIVE" {
		t.Fatalf("expected recovered ACTIVE, got %s", h.deployment(dep.ID).Status)
	}
	h.wantOutcome(ev, "ALREADY_REQUESTED")
}
