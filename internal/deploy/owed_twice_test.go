package deploy

// qits-5107: what is tried again is never deployed twice, and never for ever.

import (
	"context"
	"fmt"
	"net/http"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/bus"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// rowsIn are the "version status" of an application's deployments in an environment, newest first.
func (h *harness) rowsIn(env store.PdEnvironment, app string) []string {
	h.t.Helper()
	rows, err := h.q.ListDeploymentsForPlaceDesc(h.ctx, store.ListDeploymentsForPlaceDescParams{ApplicationName: app, EnvironmentID: &env.ID})
	if err != nil {
		h.t.Fatal(err)
	}
	var out []string
	for _, d := range rows {
		out = append(out, deref(d.Version)+" "+d.Status)
	}
	return out
}

func (h *harness) wantIn(env store.PdEnvironment, app string, want ...string) {
	h.t.Helper()
	if got := h.rowsIn(env, app); !slices.Equal(got, want) {
		h.t.Fatalf("%s in %s: %q, want %q", app, env.Name, got, want)
	}
}

// restart goes on as a new process does, until it has taken up what is owed.
func (h *harness) restart() {
	h.newProcess()
	h.e.SweepInFlight(h.ctx)
	h.e.SweepHeldSpecReads(h.ctx)
	h.e.OwedReleaseSweep(h.ctx)
	h.drain()
}

func TestAReleaseStoredInOneOfTwoEnvironmentsIsDeployedInTheOtherOnly(t *testing.T) {
	for _, table := range []string{"pd_deployment", "pd_deployment_request"} {
		for _, restarts := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, restart %t", table, restarts), func(t *testing.T) {
				h := newHarness(t)
				h.spec("1.0.0", "routes: /x\nvariants: blue\n")
				h.git.file("1.0.0", bluePath, "routes: /blue\n", "sha")
				prod := h.seedEnv("prod", true) // comes first, being newer
				repair := h.breaks(table, "INSERT", "NEW.environment_id = '"+h.env.ID+"'", "57014")
				ev := h.takeRelease("qits-x", "1.0.0")
				h.drain()
				h.wantIn(prod, "qits-x", "1.0.0 ACTIVE")
				h.wantIn(h.env, "qits-x")
				h.wantOutcome(ev, "")
				h.e.RetrySpecReads(h.ctx)
				repair()
				if restarts {
					h.restart()
				} else {
					h.e.RetrySpecReads(h.ctx)
				}
				for _, env := range []store.PdEnvironment{h.env, prod} {
					h.wantIn(env, "qits-x", "1.0.0 ACTIVE")
					h.wantIn(env, "qits-x-blue", "1.0.0 ACTIVE")
				}
				h.wantOutcome(ev, "DISCHARGED")
				h.wantEvents("DeploymentQueued", 4)
				h.wantEvents("DeploymentActive", 4)
				h.restart()
				h.wantEvents("DeploymentActive", 4)
			})
		}
	}
}

func TestARestartBetweenTwoEnvironmentsDeploysEachOnce(t *testing.T) {
	for _, body := range []string{"routes: /x\n", "routes: /x\nvariants: blue\n"} {
		for _, stopIn := range []string{"dev", "prod"} {
			t.Run(stopIn+" "+body, func(t *testing.T) {
				h := newHarness(t)
				h.spec("1.0.0", body)
				h.git.file("1.0.0", bluePath, "routes: /blue\n", "sha")
				h.newProcess()
				prod := h.seedEnv("prod", true) // comes first
				ev := h.takeRelease("qits-x", "1.0.0")
				ctx, cancel := contextWithCancel(h)
				h.docker.SetScript(func(args []string) (swarmRes, bool) {
					if args[0] == "service" && args[1] == "create" && slices.Contains(args, stopIn+"-qits-x") {
						cancel()
						return failRes("stopped"), true
					}
					return swarmRes{}, false
				})
				(<-h.e.workCh)(ctx)
				if ctx.Err() == nil {
					t.Fatal("not stopped")
				}
				h.docker.SetScript(nil)
				h.docker.ResetCalls()
				h.wantOutcome(ev, "")
				if n := owedAttempts(h, ev); n != 0 {
					t.Fatalf("the restart used up %d attempts", n)
				}
				h.restart()
				h.restart()
				if owedOutcome(h, ev) == "" {
					t.Fatal("not settled")
				}
				for _, env := range []store.PdEnvironment{h.env, prod} {
					if got := h.rowsIn(env, "qits-x"); got[0] != "1.0.0 ACTIVE" || strings.Contains(strings.Join(got[1:], ""), "DECOMMISSIONED") {
						t.Fatalf("%s: %q", env.Name, got)
					}
				}
				for _, app := range []string{"dev-qits-x", "prod-qits-x"} {
					want := 1
					if stopIn == "dev" && app == "prod-qits-x" {
						want = 0 // it was live before the restart
					}
					if n := len(slices.DeleteFunc(h.docker.CallsLike("service", "create"), func(a []string) bool { return !slices.Contains(a, app) })); n != want {
						t.Fatalf("%s was created %d times after the restart", app, n)
					}
				}
				h.wantEvents("DeploymentFailed", 0)
			})
		}
	}
}

// postgres stored the request and the answer was lost.
func TestARequestStoredWithoutAnAnswerIsFoundAgain(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	in := h.input(rel{app: "qits-x", version: "1.0.0"})
	in.state = &releaseState{}
	put := func(refused string) (string, bool) {
		dep, queued, err := h.e.queueForTier(h.ctx, in, "qits-x", h.env, spec.Defaults(), "sha", "", refused)
		if err != nil {
			t.Fatal(err)
		}
		return dep, queued
	}
	first, _ := put("")
	in.state.open[place{"", h.env.ID}].stored = false
	h.e.processRelease(h.ctx, in)
	h.wantRows("qits-x", "1.0.0 ACTIVE")
	if h.deployments("qits-x")[0].ID != first || len(h.requests("qits-x")) != 1 {
		t.Fatal("stored twice")
	}

	// One stored for a deployment that is refused by now does not stay QUEUED.
	in.state = &releaseState{}
	put("")
	in.state.open[place{"", h.env.ID}].stored = false
	if dep, queued := put("[refused]"); !queued || h.deployment(dep).Status != "FAILED" {
		t.Fatalf("%v %+v", queued, h.deployment(dep))
	}
}

func TestADeploymentThatCouldNotBeginGoesOnWithItsOwnRow(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	repair := h.breaks("pd_deployment", "UPDATE", "NEW.status = 'STARTING'", "57014")
	ev := h.takeRelease("qits-x", "1.0.0")
	h.drain()
	h.wantRows("qits-x", "1.0.0 QUEUED")
	h.wantOutcome(ev, "")
	repair()
	h.e.RetrySpecReads(h.ctx)
	h.wantRows("qits-x", "1.0.0 ACTIVE")
	h.wantOutcome(ev, "DISCHARGED")
	h.wantEvents("DeploymentQueued", 1)
	if n := len(h.requests("qits-x")); n != 1 {
		t.Fatalf("%d requests", n)
	}
}

func TestARefusalThatCannotBeStoredIsStoredLaterAndNeverQueued(t *testing.T) {
	for name, tc := range map[string]struct {
		file  string
		event int
	}{
		"no file":                         {"", 0},
		"unusable file":                   {"nonsense line\n", 1},
		"a refused port":                  {"publishes: 1:1/xyz\n", 1},
		"a volume of another application": {"volumes: qits-mirror-cache:/x\n", 1},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			if tc.file != "" {
				h.spec("1.0.0", tc.file)
			}
			repair := h.breaks("pd_deployment_request", "INSERT", "true", "53100")
			ev := h.takeRelease("qits-x", "1.0.0")
			h.drain()
			h.wantOutcome(ev, "")
			h.wantRows("qits-x")
			h.wantEvents("DeploymentFailed", 0)
			repair()
			h.e.RetrySpecReads(h.ctx)
			h.e.RetrySpecReads(h.ctx)
			h.wantOutcome(ev, "DISCHARGED")
			if r := h.requests("qits-x"); len(r) != 1 {
				t.Fatalf("requests %+v", r)
			}
			h.wantEvents("DeploymentFailed", tc.event)
		})
	}
}

// A volume or repository refusal has a deployment row. It is written as failed at once: a QUEUED one
// would be deployed by the next start.
func TestARefusedDeploymentIsNeverStoredAsQueued(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	h.spec("1.0.1", "routes: /x\n")
	h.announce(rel{app: "qits-x", version: "1.0.0", repo: "repo-a", repoName: "a"})
	h.breaks("pd_deployment", "UPDATE", "true", "53100")
	h.announce(rel{app: "qits-x", version: "1.0.1", repo: "repo-b", repoName: "b"})
	h.wantRows("qits-x", "1.0.1 FAILED", "1.0.0 ACTIVE")
	mustContain(t, deref(h.deployments("qits-x")[0].Detail), "belongs to")
}

func TestAReleaseThatPostgresRefusesToStoreIsGivenUp(t *testing.T) {
	h := newHarness(t)
	out := h.logs()
	h.spec("1.0.0", "routes: /x\n")
	h.breaks("pd_deployment", "INSERT", "NEW.status = 'QUEUED'", "22001")
	ev := h.takeRelease("qits-x", "1.0.0")
	h.drain()
	for range MaxOwedAttempts - 1 {
		h.e.RetrySpecReads(h.ctx)
	}
	h.wantOutcome(ev, "")
	h.e.RetrySpecReads(h.ctx)
	h.wantOutcome(ev, "EXHAUSTED")
	h.wantRows("qits-x", "1.0.0 FAILED")
	mustContain(t, deref(h.deployments("qits-x")[0].Detail), "SQLSTATE 22001")
	mustContain(t, out.String(), `level=ERROR msg="a release is given up and not deployed" application=qits-x version=1.0.0`)
	h.e.RetrySpecReads(h.ctx)
	h.wantEvents("DeploymentFailed", 1)
	if len(h.holdsOf("qits-x")) != 0 {
		t.Fatal("still held")
	}
}

// The process dies in the middle: nothing of it runs after begin.
func TestAReleaseThatEndsTheProcessEachTimeIsGivenUp(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	h.spec("2.0.0", "routes: /y\n")
	h.git.answer("2.0.0", specPath, http.StatusServiceUnavailable, "")
	ev, other := h.takeRelease("qits-x", "1.0.0"), h.takeRelease("qits-y", "2.0.0")
	crash := func(work func(context.Context)) {
		defer func() { _ = recover() }()
		work(crashing{h.ctx})
	}
	crash(<-h.e.workCh)
	for i := range MaxOwedAttempts - 1 {
		if n := owedAttempts(h, ev); n != int32(i+1) {
			t.Fatalf("%d attempts after %d crashes", n, i+1)
		}
		h.newProcess()
		crash(h.e.OwedReleaseSweep)
	}
	h.wantOutcome(ev, "")
	// Giving up may fail too, and is then what is tried again.
	h.newProcess()
	repair := h.breaks("pd_deployment", "INSERT", "true", "53100")
	h.e.OwedReleaseSweep(h.ctx)
	h.drain()
	h.wantOutcome(ev, "")
	repair()
	h.e.RetrySpecReads(h.ctx)
	h.wantOutcome(ev, "EXHAUSTED")
	h.wantRows("qits-x", "1.0.0 FAILED")
	mustContain(t, deref(h.deployments("qits-x")[0].Detail), "the deployer ended 5 times while it deployed this release")
	h.wantOutcome(other, "") // it only waited
	if n := owedAttempts(h, other); n != 0 {
		t.Fatalf("%d attempts of a release that waited", n)
	}
}

// crashing is a worker's context that ends the process once a file is read under it.
type crashing struct{ context.Context }

func (c crashing) Value(key any) any {
	for _, f := range callers() {
		if strings.HasSuffix(f, ").ReadBlob") {
			panic("the process ends")
		}
	}
	return c.Context.Value(key)
}

func callers() []string {
	pcs := make([]uintptr, 40)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs)])
	var out []string
	for more := true; more; {
		var f runtime.Frame
		f, more = frames.Next()
		out = append(out, f.Function)
	}
	return out
}

func TestANewerReleaseWinsOverAnOlderOwedOne(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	h.spec("1.0.1", "routes: /x\n")
	repair := h.breaks("pd_deployment_request", "INSERT", "true", "53100")
	older := h.takeRelease("qits-x", "1.0.0")
	h.drain()
	newer := h.takeRelease("qits-x", "1.0.1")
	repair()
	h.e.RetrySpecReads(h.ctx) // the newer one is accepted, and waits for the worker
	h.wantRows("qits-x")
	h.wantOutcome(older, "SUPERSEDED")
	h.drain()
	h.wantRows("qits-x", "1.0.1 ACTIVE")
	h.wantOutcome(newer, "DISCHARGED")

	// Both left by an earlier process.
	h.spec("1.0.2", "routes: /x\n")
	h.spec("1.0.3", "routes: /x\n")
	older, newer = h.seedOrphan(owedSeed{app: "qits-x", version: "1.0.2"}), h.seedOrphan(owedSeed{app: "qits-x", version: "1.0.3"})
	h.restart()
	h.wantOutcome(older, "SUPERSEDED")
	h.wantOutcome(newer, "DISCHARGED")
	h.wantRows("qits-x", "1.0.3 ACTIVE", "1.0.1 DECOMMISSIONED")
}

// An application whose file gives it another name than its package's.
func TestARenamedApplicationIsNeitherDeployedTwiceNorPutBack(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "application: qits-other\nroutes: /x\n")
	h.spec("1.0.1", "application: qits-other\nroutes: /x\n")
	h.takeRelease("qits-x", "1.0.1")
	h.drain()
	h.wantRows("qits-other", "1.0.1 ACTIVE")
	if _, err := h.pool.Exec(h.ctx, "UPDATE pd_owed_release SET settled_at = NULL, outcome = NULL"); err != nil {
		t.Fatal(err)
	}
	h.restart()
	h.wantRows("qits-other", "1.0.1 ACTIVE")
	older := h.seedOrphan(owedSeed{app: "qits-x", version: "1.0.0"})
	h.restart()
	h.wantRows("qits-other", "1.0.1 ACTIVE")
	h.wantOutcome(older, "SUPERSEDED")
}

func TestADeclinedReleaseIsNotAskedForInTheOtherEnvironment(t *testing.T) {
	for _, restarts := range []bool{false, true} {
		h := newHarness(t)
		h.spec("1.0.0", "routes: /x\n")
		prod := h.seedEnv("prod", true)
		repair := h.breaks("pd_deployment_request", "INSERT", "NEW.environment_id = '"+h.env.ID+"'", "53100")
		ev, hold := ids.New().String(), true
		h.busRelease(ev, bus.SoftwareReleasePayload{RepoID: "repo-x", Version: "1.0.0", PackageName: "qits/qits-x", DeployHold: &hold, ReleaseRequestQualifiedID: sp("qits-rr-1")})
		held, err := h.e.ListRequests(h.ctx, prod.ID, "qits-x", "", "", "", false, false)
		if err != nil || len(held) != 1 {
			t.Fatalf("%+v %v", held, err)
		}
		if _, err := h.e.DeclineRequest(h.ctx, held[0].ID, "no", "alice"); err != nil {
			t.Fatal(err)
		}
		repair()
		if restarts {
			h.restart()
		} else {
			h.e.RetrySpecReads(h.ctx)
		}
		var n int
		_ = h.pool.QueryRow(h.ctx, "SELECT count(*) FROM pd_deployment_request").Scan(&n)
		if n != 1 || owedOutcome(h, ev) == "" || len(h.docker.CallsLike("pull")) != 0 {
			t.Fatalf("restart %t: %d requests, outcome %q", restarts, n, owedOutcome(h, ev))
		}
	}
}

func TestAVariantWhoseRequestCannotBeStoredWaitsAlone(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\nvariants: blue,green\n")
	h.git.file("1.0.0", bluePath, "routes: /blue\n", "sha")
	h.git.file("1.0.0", ".config/qits/deployments.green.yml", "nonsense line\n", "sha")
	repair := h.breaks("pd_deployment_request", "INSERT", "NEW.variant IS NOT NULL", "53100")
	ev := h.takeRelease("qits-x", "1.0.0")
	h.drain()
	h.wantRows("qits-x", "1.0.0 ACTIVE")
	h.wantOutcome(ev, "")
	repair()
	h.e.RetrySpecReads(h.ctx)
	h.wantRows("qits-x", "1.0.0 ACTIVE")
	h.wantRows("qits-x-blue", "1.0.0 ACTIVE")
	h.wantRows("qits-x-green", "1.0.0 FAILED")
	h.wantOutcome(ev, "DISCHARGED")
}

// The event comes again when what it is owed could not be recorded, and is then not taken for old.
func TestAnEventWhoseReleaseCouldNotBeRecordedCanComeAgain(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	repair := h.breaks("pd_owed_release", "INSERT", "true", "53100")
	if err := h.e.HandleSoftwareRelease(h.ctx, "ev-1", busPayload("qits-x", "1.0.0")); err == nil {
		t.Fatal("the delivery must fail")
	}
	repair()
	ev := ids.New().String()
	h.busRelease(ev, busPayload("qits-x", "1.0.0"))
	h.wantRows("qits-x", "1.0.0 ACTIVE")
}

func TestASweepThatCannotReadTheRequestsSettlesNothing(t *testing.T) {
	for _, table := range []string{"pd_deployment_request", "pd_environment"} {
		h := newHarness(t)
		h.spec("1.0.0", "routes: /x\n")
		ev := h.seedOrphan(owedSeed{app: "qits-x", version: "1.0.0"})
		repair := h.hides(table)
		h.restart()
		repair()
		h.wantOutcome(ev, "")
		h.e.OwedReleaseSweep(h.ctx)
		h.drain()
		h.wantRows("qits-x", "1.0.0 ACTIVE")
		h.wantOutcome(ev, "DISCHARGED")
	}
}

func TestAReleaseAskedForByHandWaitsForTheTablesToo(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	repair := h.hides("pd_environment")
	h.announce(rel{app: "qits-x", version: "1.0.0"})
	repair()
	h.e.RetrySpecReads(h.ctx)
	h.e.RetrySpecReads(h.ctx)
	h.wantRows("qits-x", "1.0.0 ACTIVE")
	h.announce(rel{app: "qits-x", version: "1.0.0"}) // asked for again, deployed again
	h.wantRows("qits-x", "1.0.0 ACTIVE", "1.0.0 DECOMMISSIONED")
}

// Somebody announces by hand what is owed, or an older version, while it waits. The owed release is
// settled by what they deploy; each ask of theirs deploys the version once (qits-5297).
func TestAReleaseByHandDoesNotLoseTheOwedOne(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	h.git.answer("1.0.1", specPath, http.StatusServiceUnavailable, "")
	ev := h.takeRelease("qits-x", "1.0.1")
	h.drain()
	h.announce(rel{app: "qits-x", version: "1.0.0"})
	h.announce(rel{app: "qits-x", version: "1.0.1"}) // waits beside the owed one
	h.spec("1.0.1", "routes: /x\n")
	h.announce(rel{app: "qits-x", version: "1.0.1"})
	h.e.RetrySpecReads(h.ctx)
	h.wantOutcome(ev, "DISCHARGED")
	h.wantRows("qits-x", "1.0.1 ACTIVE", "1.0.1 DECOMMISSIONED", "1.0.1 SPEC_UNREADABLE", "1.0.0 DECOMMISSIONED", "1.0.1 SPEC_UNREADABLE")
}

// The deployer releases itself while a second environment and other releases wait.
func TestTheDeployersOwnReleaseIsDeployedOnceOverItsRestart(t *testing.T) {
	h := newHarness(t)
	h.docker.Self = selfSvc
	h.docker.Put(selfSvc, &fakeSvc{Image: "registry/qits/" + selfApp + ":" + vOld, DeploymentID: "previous", Tasks: "Running", Replicas: 1})
	h.live(selfApp)
	h.git.answer("3.0.0", specPath, http.StatusServiceUnavailable, "")
	h.newProcess()
	waits := h.takeRelease("qits-y", "3.0.0")
	h.drain()
	own := h.takeRelease(selfApp, vNew)
	old := h.work()
	updates := func() int {
		return len(slices.DeleteFunc(h.docker.CallsLike("service", "update"), func(a []string) bool { return !isUpdateOf(a, selfSvc) || !slices.Contains(a, "--image") }))
	}
	waitFor(t, func() bool { return updates() > 0 })
	old.end(t)
	h.wantOutcome(own, "")
	h.completes(selfSvc)
	for range 2 {
		h.restart()
		waitFor(t, func() bool { h.drain(); return h.deployments(selfApp)[0].Status == "ACTIVE" })
	}
	h.wantOutcome(own, "ALREADY_REQUESTED")
	h.wantOutcome(waits, "")
	if n, m := owedAttempts(h, own), owedAttempts(h, waits); n != 0 || m != 0 || updates() != 1 {
		t.Fatalf("attempts %d and %d, %d updates of the deployer", n, m, updates())
	}
	h.wantRows("qits-y", "3.0.0 SPEC_UNREADABLE")
}

// The limit counts from the first row, and leaves a start some time.
func TestTheLimitOfTheMainFileOutlivesRestarts(t *testing.T) {
	h := newHarness(t)
	h.git.answer("1.0.0", specPath, http.StatusServiceUnavailable, "")
	ev := h.takeRelease("qits-x", "1.0.0")
	h.drain()
	began := func(ago time.Duration) {
		if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment SET created_at = $1", time.Now().Add(-ago)); err != nil {
			t.Fatal(err)
		}
	}
	left := func() time.Duration {
		h.e.retryMu.Lock()
		defer h.e.retryMu.Unlock()
		return SpecRetryDeadline - time.Since(h.e.specRetries["qits-x"].firstAt)
	}
	// Rows of the version before this one, which wrote one at each try.
	h.seedDeployment(depSeed{app: "qits-x", status: "SPEC_UNREADABLE", version: "1.0.0", causation: ev})
	began(20 * time.Minute)
	h.restart()
	h.wantRows("qits-x", "1.0.0 SUPERSEDED", "1.0.0 SPEC_UNREADABLE")
	if l := left(); l > 40*time.Minute || l < 39*time.Minute {
		t.Fatalf("%s left", l)
	}
	began(10 * time.Hour)
	h.restart()
	if l := left(); l > restartPatience || l < restartPatience-time.Minute {
		t.Fatalf("%s left", l)
	}
	h.expire("qits-x")
	h.e.RetrySpecReads(h.ctx)
	h.wantRows("qits-x", "1.0.0 SUPERSEDED", "1.0.0 FAILED")
	h.wantOutcome(ev, "EXHAUSTED")

	// Given up is not lost: whoever announces it again deploys it.
	h.spec("1.0.0", "routes: /x\n")
	h.announce(rel{app: "qits-x", version: "1.0.0"})
	if row := h.deployments("qits-x")[0]; row.Status != "ACTIVE" {
		t.Fatalf("row %+v", row)
	}
}

// The tables fail while the main file is waited for: the wait goes on where it was.
func TestATableErrorDoesNotStartTheLimitAnew(t *testing.T) {
	h := newHarness(t)
	h.git.answer("1.0.0", specPath, http.StatusServiceUnavailable, "")
	h.takeRelease("qits-x", "1.0.0")
	h.drain()
	h.expire("qits-x")
	for _, broken := range []func() func(){
		func() func() { return h.hides("pd_environment") },
		func() func() { return h.breaks("pd_owed_release", "UPDATE", "true", "53100") },
	} {
		repair := broken()
		h.e.RetrySpecReads(h.ctx)
		repair()
		if len(h.requests("qits-x")) == 0 {
			h.wantRows("qits-x", "1.0.0 SPEC_UNREADABLE")
		}
	}
	h.e.RetrySpecReads(h.ctx)
	h.wantRows("qits-x", "1.0.0 FAILED")
}

func TestAReleaseByHandIsGivenUpOnceAtTheLimit(t *testing.T) {
	h := newHarness(t)
	h.git.answer("1.0.0", specPath, http.StatusServiceUnavailable, "")
	h.announce(rel{app: "qits-x", version: "1.0.0"})
	h.expire("qits-x")
	repair := h.breaks("pd_deployment_request", "INSERT", "true", "53100")
	h.e.RetrySpecReads(h.ctx)
	h.wantRows("qits-x", "1.0.0 SPEC_UNREADABLE")
	repair()
	h.e.RetrySpecReads(h.ctx)
	h.e.RetrySpecReads(h.ctx)
	h.wantRows("qits-x", "1.0.0 FAILED")
	h.wantEvents("DeploymentFailed", 1)
}

// Only its settling failed: nothing is read or deployed again for it.
func TestAReleaseThatCouldNotBeSettledIsSettledLater(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	repair := h.breaks("pd_owed_release", "UPDATE", "NEW.settled_at IS NOT NULL", "53100")
	ev := h.takeRelease("qits-x", "1.0.0")
	h.drain()
	h.wantOutcome(ev, "")
	h.git.answer("1.0.0", specPath, http.StatusServiceUnavailable, "")
	repair()
	h.e.RetrySpecReads(h.ctx)
	h.wantOutcome(ev, "DISCHARGED")
	h.wantRows("qits-x", "1.0.0 ACTIVE")
	h.wantEvents("DeploymentActive", 1)
}

func TestADeploymentThatNeverBeganEndsWithItsRelease(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	h.spec("1.0.1", "routes: /x\n")
	repair := h.breaks("pd_deployment", "UPDATE", "NEW.status = 'STARTING'", "57014")
	h.takeRelease("qits-x", "1.0.0")
	h.drain()
	repair()
	h.takeRelease("qits-x", "1.0.1")
	h.drain()
	h.wantRows("qits-x", "1.0.1 ACTIVE", "1.0.0 SUPERSEDED")
}
