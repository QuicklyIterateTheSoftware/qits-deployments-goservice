package deploy

// qits-5570: the next deployment starts while docker still watches the last one.

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

const plain = "routes: /x\n"

// running has each of apps live at version 1.0.0, from now on docker without a verdict on any update, and
// the worker at work. The new tasks of every image are healthy, but those that sick names.
func (h *harness) running(sick string, apps ...string) (stop func()) {
	h.t.Helper()
	for _, app := range apps {
		live := h.served(app, "1.0.0")
		if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment SET browser_host = $2 WHERE id = $1", live.ID, strings.TrimPrefix(app, "qits-")); err != nil {
			h.t.Fatal(err)
		}
		h.docker.Put("dev-"+app, &fakeSvc{Image: "x/" + app + ":1.0.0", DeploymentID: live.ID, Tasks: "Running", Replicas: 1,
			UpdateState: "completed", Order: "start-first", StartedAt: "2026-01-01 00:00:00 +0000 UTC"})
	}
	h.docker.Mu.Lock()
	h.docker.Outcome = func(string) (string, string) { return "updating", "" }
	h.docker.Healthy = func(image string) bool { return sick == "" || !strings.Contains(image, sick) }
	h.docker.Mu.Unlock()
	return h.works()
}

// works runs the engine's worker.
func (h *harness) works() (stop func()) {
	h.driver.Cfg.HealthTimeout = time.Minute
	ctx, cancel := context.WithCancel(h.ctx)
	e := h.e
	e.Run(ctx)
	stop = func() { cancel(); e.WaitStopped(5 * time.Second) }
	h.t.Cleanup(stop)
	return stop
}

// sends asks for a release, whose version no other application of the test has.
func (h *harness) sends(app, version, file string) {
	h.t.Helper()
	h.spec(version, file)
	h.ask(h.input(rel{app: app, version: version}))
}

func (h *harness) updates(app string) int { return len(h.applied("dev-" + app)) }

func (h *harness) state(app string) string {
	if rows := h.deployments(app); len(rows) > 0 {
		return deref(rows[0].Version) + " " + rows[0].Status
	}
	return ""
}

func (h *harness) becomes(app, want string) {
	h.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for h.state(app) != want {
		if time.Now().After(deadline) {
			h.t.Fatalf("%s is %q, want %q: %s", app, h.state(app), want, deref(h.deployments(app)[0].Detail))
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (h *harness) begins(app string, updates int) {
	h.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for h.updates(app) != updates {
		if time.Now().After(deadline) {
			h.t.Fatalf("%s was applied %d times, want %d; it is %q: %s", app, h.updates(app), updates, h.state(app), deref(h.deployments(app)[0].Detail))
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// staysBack wants that nothing of app is applied, though the worker had the time for it.
func (h *harness) staysBack(app string, updates int) {
	h.t.Helper()
	time.Sleep(300 * time.Millisecond)
	if got := h.updates(app); got != updates {
		h.t.Fatalf("%s was applied %d times, want %d", app, got, updates)
	}
}

func TestTheNextDeploymentStartsWhileTheLastOneIsWatched(t *testing.T) {
	h := newHarness(t)
	h.running("", "a", "b")
	h.sends("a", "2.0.0", plain)
	h.sends("b", "2.0.1", plain)
	h.begins("a", 1)
	h.begins("b", 1)
	h.wantEvents("DeploymentActive", 0)
	if h.state("a") != "2.0.0 STARTING" || h.deployments("a")[1].Status != "ACTIVE" {
		t.Fatalf("a is %s", h.state("a"))
	}
	// The older version stays what it is, though the service does not run it.
	h.docker.Mu.Lock()
	h.docker.Services["dev-a"].Tasks = ""
	h.docker.Mu.Unlock()
	observed := make(chan struct{})
	h.e.Enqueue(func(ctx context.Context) {
		for range strikesToDemote + 1 {
			h.e.Observer.ObserveOnce(ctx)
		}
		close(observed)
	})
	<-observed
	if h.deployments("a")[1].Status != "ACTIVE" {
		t.Fatalf("the older version is %s", h.deployments("a")[1].Status)
	}
	h.docker.Mu.Lock()
	h.docker.Services["dev-a"].Tasks = "Running"
	h.docker.Mu.Unlock()

	h.docker.End("dev-b", "completed", "")
	h.becomes("b", "2.0.1 ACTIVE")
	h.docker.End("dev-a", "completed", "")
	h.becomes("a", "2.0.0 ACTIVE")
	waitFor(t, func() bool { return len(h.events.named("DeploymentActive")) == 2 })
	h.wantEvents("DeploymentFailed", 0)
	if h.deployments("a")[1].Status != "DECOMMISSIONED" {
		t.Fatalf("the older version is %s", h.deployments("a")[1].Status)
	}
}

func TestTheWatchedOneIsRolledBackWhileTheNextOneStarts(t *testing.T) {
	h := newHarness(t)
	h.running("/b:", "a", "b")
	h.sends("a", "2.0.0", plain)
	h.sends("b", "2.0.1", plain)
	h.begins("b", 1)
	h.docker.End("dev-a", "rollback_completed", "task ended with exit code 2")
	h.becomes("a", "2.0.0 ROLLED_BACK") // although b is not healthy yet
	mustContain(t, deref(h.deployments("a")[0].Detail), "task ended with exit code 2")
	if h.state("b") != "2.0.1 STARTING" || h.deployments("a")[1].Status != "ACTIVE" || !strings.HasSuffix(h.docker.Service("dev-a").Image, ":1.0.0") {
		t.Fatalf("a %s, b %s", h.deployments("a")[1].Status, h.state("b"))
	}
	h.docker.End("dev-b", "completed", "")
	h.becomes("b", "2.0.1 ACTIVE")
	waitFor(t, func() bool { return len(h.events.named("DeploymentActive")) == 1 })
	h.wantEvents("DeploymentFailed", 1)
}

func TestTheNextOneWaitsForWhatItNeeds(t *testing.T) {
	for name, c := range map[string]struct{ app, file string }{
		"qits-idp, by its host":     {"qits-idp-goservice", "routes: /idp\nhost: idp\n"},
		"the registry, by its host": {"qits-artifacts", "routes: /v2\nhost: registry\n"},
		"qits-gateway, by its port": {"qits-gateway", "update_order: stop-first\npublishes: 47812:47812/udp\n"},
		"the database, by its name": {resources.PrivatePostgresApp, "update_order: stop-first\n"},
		"qits-dns":                  {"qits-dns", plain},
		"one that changes its host": {"a", "routes: /x\nhost: other\n"},
		"the same application":      {"b", plain},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.seedProject("p-qits", domain.PlatformProject, false)
			apps := []string{c.app}
			if c.app != "b" {
				apps = append(apps, "b")
			}
			h.running("", apps...)
			if host := browserHostOf(c.app, mustParse(t, c.file)); name != "one that changes its host" {
				if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment SET browser_host = $2 WHERE application_name = $1", c.app, strPtrOrNil(host)); err != nil {
					t.Fatal(err)
				}
			}
			before := 0
			if c.app == "b" {
				before = 1
			}
			h.sends(c.app, "2.0.0", c.file)
			h.begins(c.app, 1)
			h.sends("b", "2.0.1", plain)
			h.staysBack("b", before)
			if got := h.state("b"); got == "2.0.1 STARTING" {
				t.Fatal("b waits as if it had begun")
			}
			h.docker.End("dev-"+c.app, "completed", "")
			h.begins("b", before+1)
			if rows := h.deployments(c.app); rows[len(rows)-2].Status != "ACTIVE" {
				t.Fatalf("%s is %s", c.app, rows[len(rows)-2].Status)
			}
		})
	}
}

func mustParse(t *testing.T, file string) spec.Spec {
	t.Helper()
	s, err := spec.Parse(file, "test")
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestWhatOthersNeedIsReadFromItsFileAndFromWhatThisDeployerCalls(t *testing.T) {
	h := newHarness(t)
	h.e.GitHost.BaseURL = "https://githost.qits.wohlben.eu"
	h.e.Projects.BaseURL = "https://projects.qits.wohlben.eu/projects/api"
	h.e.Certs.Client.PublicCertURL = "https://certificates.qits.wohlben.eu/certificates/api/public-certificate"
	platform, other := domain.Project{Slug: domain.PlatformProject}, domain.Project{Slug: "shop"}
	for _, c := range []struct {
		app     string
		project domain.Project
		s       spec.Spec
		needed  bool
	}{
		{"x", platform, spec.Spec{Host: "idp"}, true},
		{"x", platform, spec.Spec{Host: "registry"}, true},
		{"x", platform, spec.Spec{Host: "githost"}, true},
		{"x", platform, spec.Spec{Host: "projects"}, true},
		{"x", platform, spec.Spec{Host: "certificates"}, true},
		{"x", platform, spec.Spec{Host: "maintenance"}, false},
		{"x", other, spec.Spec{Host: "idp"}, false},
		{"x", platform, spec.Spec{PublicIngress: true}, true},
		{"x", platform, spec.Spec{DNSResolver: true}, true},
		{"qits-dns", platform, spec.Spec{}, true},
		{"x", platform, spec.Spec{Publishes: []spec.PublishSpec{{Published: "1", Target: 1}}}, true},
		{resources.PrivatePostgresApp, platform, spec.Spec{}, true},
		{"x", platform, spec.Spec{}, false},
	} {
		if got := h.e.neededFor(c.app, h.env, c.project, c.s); (got != "") != c.needed {
			t.Errorf("%s of %s %+v: %q", c.app, c.project.Slug, c.s, got)
		}
	}
}

func TestOnlySoManyAreWatchedAndTheQueueKeepsItsOrder(t *testing.T) {
	h := newHarness(t)
	apps := []string{"a", "b", "c", "d"}
	h.running("", apps...)
	for i, app := range apps {
		h.sends(app, "2.0."+string(rune('0'+i)), plain)
	}
	h.begins("c", 1) // two are watched, and it is healthy too
	h.staysBack("d", 0)
	h.docker.End("dev-b", "completed", "")
	h.begins("d", 1)
	h.becomes("b", "2.0.1 ACTIVE")
	var order []string
	for _, call := range h.docker.CallsLike("service", "update") {
		order = append(order, call[len(call)-1])
	}
	if !slices.Equal(order, []string{"dev-a", "dev-b", "dev-c", "dev-d"}) {
		t.Fatalf("%v", order)
	}
}

func TestADeploymentThatRunsAloneWaitsForTheWatchedOnes(t *testing.T) {
	for name, c := range map[string]struct{ app, file string }{
		"the deployer":             {selfApp, plain},
		"qits-dns":                 {"qits-dns", plain},
		"the database stops first": {resources.PrivatePostgresApp, "update_order: stop-first\n"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.running("", "a", c.app)
			h.sends("a", "2.0.0", plain)
			h.begins("a", 1)
			h.sends(c.app, "2.0.1", c.file)
			h.staysBack(c.app, 0)
			h.docker.End("dev-a", "completed", "")
			h.begins(c.app, 1)
			if h.state("a") != "2.0.0 ACTIVE" {
				t.Fatalf("a is %s", h.state("a"))
			}
		})
	}
}

func TestARestartInTheMiddleOfTwoWatchesSettlesBoth(t *testing.T) {
	h := newHarness(t)
	stop := h.running("", "a", "b", "c")
	h.sends("a", "2.0.0", plain)
	h.sends("b", "2.0.1", plain)
	h.begins("b", 1)
	waitFor(t, func() bool { return h.state("a") == "2.0.0 STARTING" && h.state("b") == "2.0.1 STARTING" })
	stop()
	h.wantEvents("DeploymentActive", 0)
	h.wantEvents("DeploymentFailed", 0)
	if h.state("a") != "2.0.0 STARTING" || h.state("b") != "2.0.1 STARTING" {
		t.Fatalf("a %s, b %s", h.state("a"), h.state("b"))
	}

	h.docker.End("dev-b", "rollback_completed", "task ended") // while no deployer runs
	h.newProcess()
	h.works()
	h.sends("c", "2.0.2", plain)
	h.docker.End("dev-a", "completed", "") // one after the other is waited for
	h.becomes("a", "2.0.0 ACTIVE")
	h.becomes("b", "2.0.1 ROLLED_BACK")
	h.begins("c", 1)
	if h.updates("a") != 1 || h.updates("b") != 1 || len(h.deployments("a")) != 2 || len(h.deployments("b")) != 2 {
		t.Fatalf("a was applied %d times, b %d times", h.updates("a"), h.updates("b"))
	}
	h.wantEvents("DeploymentFailed", 1)
}

func TestALeverWaitsForTheWatchedDeploymentOfItsApplication(t *testing.T) {
	h := newHarness(t)
	h.running("", "a", "b")
	h.sends("a", "2.0.0", plain)
	h.begins("a", 1)
	for _, app := range []string{"a", "b"} {
		if _, err := h.e.Restart(h.ctx, h.appID(app), "alice"); err != nil {
			t.Fatal(err)
		}
	}
	alone := make(chan struct{})
	h.e.EnqueueAlone(func(context.Context) { close(alone) })
	h.staysBack("a", 1)
	h.docker.End("dev-a", "completed", "")
	h.begins("a", 2)
	h.becomes("a", "2.0.0 ACTIVE")
	h.begins("b", 1)
	<-alone
}

func TestTheStatementOfAWatchedDeploymentStays(t *testing.T) {
	h := newStatedHarness(t)
	h.one("1.0.0", "  - https: /old\n")
	h.wants("one", "/old open")
	h.docker.Mu.Lock()
	h.docker.Outcome = func(string) (string, string) { return "updating", "" }
	h.docker.Healthy = func(string) bool { return true }
	h.docker.Mu.Unlock()
	h.driver.Cfg.HealthTimeout = time.Minute
	h.spec("1.0.1", "routes: /one\n"+idpOnly)
	h.git.file("1.0.1", endpointsPath, "version: 1\nendpoints:\n  - https: /new\n", "sha-1.0.1")
	h.ask(h.input(rel{app: "one", version: "1.0.1", project: "proj-1"}))
	(<-h.e.workCh)(h.ctx)
	h.status("one", "STARTING")
	if !h.e.watched(h.env.ID, "one") {
		t.Fatal("it is not watched")
	}
	h.observes()
	h.wants("one", "/new open; /old open")
	h.docker.End("dev-one", "rollback_completed", "task ended")
	h.drain()
	h.status("one", "ROLLED_BACK")
	h.wants("one", "/old open")
}

func TestTwoWithPublicEndpointsAreSettledOneAfterTheOther(t *testing.T) {
	h := newHarness(t)
	h.running("", "a", "b")
	h.git.file("2.0.0", endpointsPath, "version: 1\nendpoints:\n  - https: /join\n", "sha-2.0.0")
	h.git.file("2.0.1", endpointsPath, "version: 1\nendpoints:\n  - https: /join\n", "sha-2.0.1")
	h.sends("a", "2.0.0", plain)
	h.begins("a", 1)
	h.sends("b", "2.0.1", plain)
	h.staysBack("b", 0)
	h.docker.End("dev-a", "completed", "")
	h.begins("b", 1)
}

// qits-release answers FINALIZED only after DeploymentActive.
func TestWhatWaitsForAWatchedDeploymentStartsOnlyWhenItIsActive(t *testing.T) {
	h := newHarness(t)
	w := newReleaseWorld(h)
	w.is("a-rr-1", "RELEASED")
	h.running("", "a")
	waiting := h.held("b", "b-rr-1")
	h.set(waiting.ID, forRequest("a-rr-1"))
	h.sends("a", "2.0.0", plain)
	h.begins("a", 1)
	h.event("a-rr-1")
	h.looks()
	h.staysBack("app-b", 0)
	h.wantEvents("DeploymentActive", 0)
	h.docker.End("dev-a", "completed", "")
	waitFor(t, func() bool { return len(h.events.named("DeploymentActive")) == 1 })
	w.is("a-rr-1", "FINALIZED")
	h.event("a-rr-1")
	h.looks()
	h.begins("app-b", 1)
}

// The settling of a watched deployment states again while another one that changes its project starts.
func TestAServiceThatChangesItsProjectKeepsTheNewOneWhileItStarts(t *testing.T) {
	h := newStatedHarness(t)
	h.one("1.0.0", "")
	h.repos["qits"]["repo-one"] = "one-service"
	during := ""
	h.docker.SetScript(func(args []string) (swarmRes, bool) {
		if len(args) > 1 && args[0] == "service" && args[1] == "update" && args[len(args)-1] == "dev-one" {
			h.e.settleStatements(h.ctx)
			h.idp.set(func(f *statedIdp) { during = f.projects["dev-one"] })
		}
		return swarmRes{}, false
	})
	h.docker.Mu.Lock()
	h.docker.Outcome = func(string) (string, string) { return "updating", "" }
	h.docker.Healthy = func(string) bool { return true }
	h.docker.Mu.Unlock()
	h.ships("one", "1.0.1", "qits", idpOnly, "")
	if during != "qits" {
		t.Fatalf("it started with the project %q", during)
	}
	h.status("one", "QUEUED") // there is no verdict yet
	h.docker.End("dev-one", "rollback_completed", "task failed")
	h.goOn()
	h.status("one", "ROLLED_BACK")
	h.wantsProject("one", "proj-1")
	// With the project its name changes, though the label of its host does not.
	id := h.deployments("one")[0].ID
	for project, want := range map[string]bool{"proj-1": true, "qits": false} {
		if got := h.e.keepsHost(h.ctx, "one", h.env.ID, id, "one", domain.Project{Slug: project}); got != want {
			t.Errorf("as a service of %s it keeps its host: %v", project, got)
		}
	}
}

// The observation's tick tries a held redeploy of 1.0.0 while 2.0.0 is healthy and being watched.
func TestAHeldRedeployNeverUndoesAReleaseThatIsStillWatched(t *testing.T) {
	h := newHarness(t)
	h.running("", "qits-x")
	h.git.answer("1.0.0", specPath, http.StatusServiceUnavailable, "")
	res, err := h.e.Redeploy(h.ctx, h.appID("qits-x"))
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { h.e.retryMu.Lock(); defer h.e.retryMu.Unlock(); return len(h.e.heldRedeploys) == 1 })
	h.sends("qits-x", "2.0.0", plain)
	h.begins("qits-x", 1)
	h.spec("1.0.0", plain) // the git host answers again
	time.Sleep(100 * time.Millisecond)
	h.e.Enqueue(func(ctx context.Context) { h.e.RetryRedeploys(ctx) })
	time.Sleep(200 * time.Millisecond)
	h.docker.End("dev-qits-x", "completed", "")
	h.becomes("qits-x", "2.0.0 ACTIVE")
	waitFor(t, func() bool { h.e.retryMu.Lock(); defer h.e.retryMu.Unlock(); return len(h.e.heldRedeploys) == 0 })
	time.Sleep(200 * time.Millisecond)
	if row := h.deployment(res.DeploymentID); row.Status != "SUPERSEDED" {
		t.Fatalf("the held redeploy of 1.0.0 is %s", row.Status)
	}
	if n := h.updates("qits-x"); n != 1 {
		t.Fatalf("applied %d times", n)
	}
}

func TestMakeWayFlushesPendingSettlementsWhenNoWatchesRemain(t *testing.T) {
	h := newHarness(t)
	if len(h.e.watches) != 0 {
		t.Fatalf("expected no watches, got %d", len(h.e.watches))
	}
	flushedA, flushedB := 0, 0
	h.e.deferSettlement("dep-a", h.env.ID, "a", func(context.Context) bool {
		flushedA++
		return true
	})
	h.e.deferSettlement("dep-b", h.env.ID, "b", func(context.Context) bool {
		flushedB++
		return true
	})
	if !h.e.hasPendingSettlements() {
		t.Fatal("expected pending settlements")
	}

	h.e.makeWay(h.ctx, "a", h.env, "", "2.0.0", spec.Spec{})
	if flushedA != 1 || flushedB != 0 {
		t.Fatalf("flushed a=%d b=%d, want a=1 b=0", flushedA, flushedB)
	}
	if !h.e.hasPendingSettlements() {
		t.Fatal("unrelated settlement for b should still be pending")
	}

	h.e.makeWay(h.ctx, "b", h.env, "", "2.0.0", spec.Spec{})
	if flushedB != 1 || h.e.hasPendingSettlements() {
		t.Fatalf("flushed b=%d, hasPending=%v, want b=1 hasPending=false", flushedB, h.e.hasPendingSettlements())
	}
}
