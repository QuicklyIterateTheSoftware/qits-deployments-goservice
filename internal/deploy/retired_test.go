package deploy

// qits-5137: an automatic dependency bump never starts a retired application again.

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/reads"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

const platform = "the-platform"

// releaseRequests makes qits-release answer for every release request: its participants, who added each
// of its sources, and whether it carries a dependency bump.
func (h *harness) releaseRequests(participants, sourcesAddedBy []string, bump bool) {
	h.release.handle(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/dependency-changes") {
			deps := []any{}
			if bump {
				deps = append(deps, map[string]string{"name": "lib", "to": "2"})
			}
			jsonReply(200, map[string]any{"dependencies": deps})(w, r)
			return
		}
		sources := []any{}
		for _, by := range sourcesAddedBy {
			sources = append(sources, map[string]string{"kind": "BRANCH", "addedBy": by})
		}
		jsonReply(200, map[string]any{"request": map[string]any{"participants": participants, "sources": sources}})(w, r)
	})
}

func (h *harness) onlyABump() { h.releaseRequests([]string{platform}, []string{platform}, true) }

// released takes a release off the bus, of the release request x-rr-<version>.
func (h *harness) released(app, version string) (eventID string) {
	h.t.Helper()
	p := busPayload(app, version)
	p.ReleaseRequestQualifiedID = sp("x-rr-" + version)
	eventID = ids.New().String()
	h.busRelease(eventID, p)
	return eventID
}

// retired ships 1.0.0 of app, retires it and forgets what that announced.
func (h *harness) retired(app, spec string) {
	h.t.Helper()
	for _, v := range []string{"1.0.0", "1.1.0", "1.2.0", "1.3.0"} {
		h.spec(v, spec)
	}
	h.announce(rel{app: app, version: "1.0.0"})
	h.retire(app)
	h.events.reset()
	h.docker.resetCalls()
}

func (h *harness) retire(app string) {
	h.t.Helper()
	if _, err := h.e.Retire(h.ctx, h.appID(app), "alice"); err != nil {
		h.t.Fatal(err)
	}
	h.drain()
	if h.deployments(app)[0].Status != "DECOMMISSIONED" {
		h.t.Fatal("not retired")
	}
}

// wantSkipped checks that version is the newest deployment of app, with the reason it did not happen.
func (h *harness) wantSkipped(app, version string) {
	h.t.Helper()
	list, err := (&reads.Service{Pool: h.pool}).ListDeployments(h.ctx, h.env.ID)
	if err != nil {
		h.t.Fatal(err)
	}
	for _, d := range list {
		if d.ApplicationName != app {
			continue
		}
		if deref(d.Version) != version || d.Status != "DECOMMISSIONED" || deref(d.Detail) != skippedBump || d.FinishedAt == nil {
			h.t.Fatalf("listed %+v", d)
		}
		if h.docker.svc("dev-"+app) != nil {
			h.t.Fatal("it runs")
		}
		return
	}
	h.t.Fatal("not in the list")
}

func TestABumpDoesNotDeployARetiredApplication(t *testing.T) {
	h := newHarness(t)
	h.retired("qits-x", "routes: /x\n")
	h.onlyABump()
	ev := h.released("qits-x", "1.1.0")
	h.wantSkipped("qits-x", "1.1.0")
	h.wantOutcome(ev, "DISCHARGED")
	if _, err := h.q.GetServiceByName(h.ctx, "qits-x"); err == nil {
		t.Fatal("it is in the catalogue again")
	}
	r := h.requests("qits-x")[0]
	if r.Version != "1.1.0" || r.QualityGate != "UNMET" || r.GateSettledAt == nil || deref(r.GateDetail) != skippedBump || r.DeployHold {
		t.Fatalf("request %+v", r)
	}
	// Its release request waits for this version, and nothing is routed to it.
	active := h.events.named("DeploymentActive")
	if len(h.events.all()) != 1 || len(active) != 1 {
		t.Fatalf("events %v", h.events.names())
	}
	if p := active[0].Payload; p["applicationName"] != "qits-x" || p["version"] != "1.1.0" || len(p["endpoints"].([]any)) != 0 {
		t.Fatalf("announced %v", p)
	}

	// It stays retired: the next bump is skipped too.
	h.released("qits-x", "1.2.0")
	h.wantSkipped("qits-x", "1.2.0")
}

// The bump was released before the retirement, and its file could not be read until after it.
func TestABumpFromBeforeTheRetirementIsNotDeployedAfterIt(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	h.onlyABump()
	h.released("qits-x", "1.0.0")
	h.wantRows("qits-x", "1.0.0 ACTIVE")
	h.git.answer("1.1.0", specPath, http.StatusServiceUnavailable, "")
	ev := h.released("qits-x", "1.1.0")
	h.wantRows("qits-x", "1.1.0 SPEC_UNREADABLE", "1.0.0 ACTIVE")
	h.retire("qits-x")
	h.spec("1.1.0", "routes: /x\n")
	h.e.RetrySpecReads(h.ctx)
	h.wantSkipped("qits-x", "1.1.0")
	h.wantOutcome(ev, "DISCHARGED")
}

func TestASkippedBumpWaitsForNothingAnyMore(t *testing.T) {
	for _, restarted := range []bool{false, true} {
		h := newHarness(t)
		h.retired("qits-x", "routes: /x\n")
		h.onlyABump()
		h.git.answer("1.1.0", specPath, http.StatusServiceUnavailable, "")
		ev := h.released("qits-x", "1.1.0")
		h.wantRows("qits-x", "1.1.0 SPEC_UNREADABLE", "1.0.0 DECOMMISSIONED")
		h.spec("1.1.0", "routes: /x\n")
		if restarted {
			h.newProcess()
			h.e.OwedReleaseSweep(h.ctx)
			h.drain()
		} else {
			h.e.RetrySpecReads(h.ctx)
		}
		h.wantSkipped("qits-x", "1.1.0")
		h.wantRows("qits-x", "1.1.0 DECOMMISSIONED", "1.1.0 DECOMMISSIONED", "1.0.0 DECOMMISSIONED")
		h.wantOutcome(ev, "DISCHARGED")
	}
}

// A file that cannot be read, or used, does not end the retirement.
func TestABumpThatFailsBeforeItIsDeployedLeavesTheApplicationRetired(t *testing.T) {
	h := newHarness(t)
	h.retired("qits-x", "routes: /x\n")
	h.onlyABump()
	h.git.answer("1.1.0", specPath, http.StatusServiceUnavailable, "")
	h.released("qits-x", "1.1.0")
	h.expire("qits-x")
	h.e.RetrySpecReads(h.ctx)
	if d := h.deployments("qits-x")[0]; d.Status != "FAILED" {
		t.Fatalf("%+v", d)
	}
	h.released("qits-x", "1.2.0")
	h.wantSkipped("qits-x", "1.2.0")
}

func TestAReleaseSomebodyAskedForDeploysARetiredApplication(t *testing.T) {
	for name, asked := range map[string]func(*harness){
		"a ticket branch":               func(h *harness) { h.releaseRequests([]string{"alice"}, []string{"alice", "alice"}, false) },
		"a ticket branch beside a bump": func(h *harness) { h.releaseRequests([]string{platform, "alice"}, []string{platform, "alice"}, true) },
		"main, with a bump":             func(h *harness) { h.releaseRequests([]string{"alice", platform}, []string{"alice"}, true) },
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.retired("qits-x", "routes: /x\n")
			asked(h)
			h.released("qits-x", "1.1.0")
			if d := h.deployments("qits-x")[0]; d.Status != "ACTIVE" || deref(d.Version) != "1.1.0" {
				t.Fatalf("%+v", d)
			}
			// It is no longer retired, so a bump deploys it as any other application.
			h.onlyABump()
			h.released("qits-x", "1.2.0")
			if d := h.deployments("qits-x")[0]; d.Status != "ACTIVE" || deref(d.Version) != "1.2.0" {
				t.Fatalf("%+v", d)
			}
		})
	}
	t.Run("by hand", func(t *testing.T) {
		h := newHarness(t)
		h.retired("qits-x", "routes: /x\n")
		h.announce(rel{app: "qits-x", version: "1.1.0"})
		if h.deployments("qits-x")[0].Status != "ACTIVE" {
			t.Fatalf("%+v", h.deployments("qits-x")[0])
		}
	})
}

func TestABumpIsTheFirstDeploymentOfANewApplication(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	h.onlyABump()
	h.released("qits-x", "1.0.0")
	h.wantRows("qits-x", "1.0.0 ACTIVE")
	if n := len(h.release.recorded()); n != 0 {
		t.Fatalf("qits-release was asked %d times about an application that is not retired", n)
	}
}

func TestARetiredApplicationHoldsUpNoOtherRelease(t *testing.T) {
	h := newHarness(t)
	h.retired("qits-x", "routes: /x\n")
	h.release.handle(jsonReply(http.StatusServiceUnavailable, nil))
	waits := h.released("qits-x", "1.1.0")
	h.wantOutcome(waits, "")
	other := h.released("qits-y", "1.0.0")
	h.wantRows("qits-y", "1.0.0 ACTIVE")
	h.wantOutcome(other, "DISCHARGED")
}

func TestAReleaseOfARetiredApplicationWaitsUntilItIsKnownWhoAskedForIt(t *testing.T) {
	for name, c := range map[string]struct {
		answer func(*harness)
		want   string
	}{
		"nobody":   {(*harness).onlyABump, "DECOMMISSIONED"},
		"somebody": {func(h *harness) { h.releaseRequests([]string{"alice"}, []string{"alice"}, false) }, "ACTIVE"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.retired("qits-x", "routes: /x\n")
			out := h.logs()
			h.release.handle(jsonReply(http.StatusServiceUnavailable, nil))
			ev := h.released("qits-x", "1.1.0")
			h.e.RetrySpecReads(h.ctx)
			h.wantOutcome(ev, "")
			if d := h.deployments("qits-x")[0]; deref(d.Version) != "1.0.0" {
				t.Fatalf("%+v", d)
			}
			mustContain(t, out.String(), "whether somebody asked for this release could not be read: qits-release answered 503")
			// A new process goes on with it.
			h.newProcess()
			h.e.OwedReleaseSweep(h.ctx)
			h.drain()
			h.wantOutcome(ev, "")
			c.answer(h)
			h.e.RetrySpecReads(h.ctx)
			if d := h.deployments("qits-x")[0]; deref(d.Version) != "1.1.0" || d.Status != c.want {
				t.Fatalf("%+v", d)
			}
			h.wantOutcome(ev, "DISCHARGED")
		})
	}
}

// No later answer will say who asked, so a person does.
func TestAReleaseOfARetiredApplicationThatNobodyKnowsIsHeldForAPerson(t *testing.T) {
	for name, release := range map[string]func(*harness) string{
		"an unknown release request": func(h *harness) string { return h.released("qits-x", "1.1.0") },
		"no release request":         func(h *harness) string { return h.takeRelease("qits-x", "1.1.0") },
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.retired("qits-x", "routes: /x\n")
			ev := release(h) // qits-release answers 404
			h.drain()
			h.wantOutcome(ev, "DISCHARGED")
			r := h.requests("qits-x")[0]
			if r.QualityGate != "UNMET" || r.GateSettledAt != nil || !r.DeployHold {
				t.Fatalf("request %+v", r)
			}
			mustContain(t, deref(r.GateDetail), "the application is retired, and ")
			if _, err := h.e.ApproveRequest(h.ctx, r.ID, "alice"); err != nil {
				t.Fatal(err)
			}
			h.drain()
			if d := h.deployments("qits-x")[0]; deref(d.Version) != "1.1.0" || d.Status != "ACTIVE" {
				t.Fatalf("%+v", d)
			}
		})
	}
}

func TestAHeldReleaseOfARetiredApplicationIsHeldAsEver(t *testing.T) {
	h := newHarness(t)
	h.retired("qits-x", "routes: /x\n")
	h.onlyABump()
	heldBusRelease(h, "qits-x", "1.1.0", "x-rr-9")
	if r := h.requests("qits-x")[0]; r.GateSettledAt != nil || deref(r.GateDetail) != "held for manual deployment on x-rr-9" {
		t.Fatalf("request %+v", r)
	}
}

func TestARetiredVariantIsSkippedAloneAndSoIsAMainApplication(t *testing.T) {
	for retired, runs := range map[string]string{"qits-x-blue": "qits-x", "qits-x": "qits-x-blue"} {
		t.Run(retired, func(t *testing.T) {
			h := newHarness(t)
			for _, v := range []string{"1.0.0", "1.1.0"} {
				h.git.file(v, bluePath, "routes: /blue\n", "sha")
			}
			h.spec("1.0.0", "routes: /x\nvariants: blue\n")
			h.spec("1.1.0", "routes: /x\nvariants: blue\n")
			h.announce(rel{app: "qits-x", version: "1.0.0"})
			h.retire(retired)
			h.onlyABump()
			ev := h.released("qits-x", "1.1.0")
			h.wantSkipped(retired, "1.1.0")
			if d := h.deployments(runs)[0]; d.Status != "ACTIVE" || deref(d.Version) != "1.1.0" {
				t.Fatalf("%+v", d)
			}
			h.wantOutcome(ev, "DISCHARGED")
		})
	}
}

func TestARetiredVariantWaitsUntilItIsKnownWhoAskedForIt(t *testing.T) {
	h := newHarness(t)
	for _, v := range []string{"1.0.0", "1.1.0"} {
		h.git.file(v, bluePath, "routes: /blue\n", "sha")
		h.spec(v, "routes: /x\nvariants: blue\n")
	}
	h.announce(rel{app: "qits-x", version: "1.0.0"})
	h.retire("qits-x-blue")
	h.release.handle(jsonReply(http.StatusServiceUnavailable, nil))
	ev := h.released("qits-x", "1.1.0")
	if d := h.deployments("qits-x")[0]; d.Status != "ACTIVE" || deref(d.Version) != "1.1.0" {
		t.Fatalf("its main application: %+v", d)
	}
	h.wantRows("qits-x-blue", "1.0.0 DECOMMISSIONED")
	h.wantOutcome(ev, "")
	h.onlyABump()
	h.e.RetrySpecReads(h.ctx)
	h.wantSkipped("qits-x-blue", "1.1.0")
	h.wantOutcome(ev, "DISCHARGED")
}

func TestASkippedVersionIsNoRollbackTarget(t *testing.T) {
	h := newHarness(t)
	h.retired("qits-x", "routes: /x\n")
	h.onlyABump()
	h.released("qits-x", "1.1.0")
	h.releaseRequests([]string{"alice"}, []string{"alice"}, false)
	h.released("qits-x", "1.2.0")
	_, err := h.e.Rollback(h.ctx, h.appID("qits-x"), &RollbackRequest{Version: "1.1.0", Reason: "r"}, "a")
	mustContain(t, err.Error(), "has never served 1.1.0")
	pins, err := (&reads.Service{Pool: h.pool}).ListPins(h.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(pins) != 1 || strings.Join(pins[0].Shas, " ") != "1.2.0 1.0.0" {
		t.Fatalf("pins %+v", pins)
	}
}

func TestASkippedReleaseIsStoredOnceWhenItsStoringFails(t *testing.T) {
	h := newHarness(t)
	h.retired("qits-x", "routes: /x\n")
	h.onlyABump()
	repair := h.breaks("pd_deployment_request", "INSERT", "true", "53100")
	ev := h.released("qits-x", "1.1.0")
	h.wantOutcome(ev, "")
	h.wantEvents("DeploymentActive", 0)
	repair()
	h.e.RetrySpecReads(h.ctx)
	h.wantRows("qits-x", "1.1.0 DECOMMISSIONED", "1.0.0 DECOMMISSIONED")
	h.wantOutcome(ev, "DISCHARGED")
	h.wantEvents("DeploymentActive", 1)
}

func TestWhatWasDeployedLastSaysWhetherAPlaceIsRetired(t *testing.T) {
	for _, c := range []struct {
		name string
		rows []depSeed // the oldest first
		want bool
	}{
		{"nothing", nil, false},
		{"only failures", []depSeed{{status: "FAILED"}}, false},
		{"a refused one over a live one", []depSeed{{status: "DECOMMISSIONED"}, {status: "ACTIVE", container: "c"}, {status: "FAILED"}}, false},
		{"a failed one that replaced the live one", []depSeed{{status: "DECOMMISSIONED"}, {status: "ROLLED_BACK", container: "c"}}, false},
		{"a stopped one", []depSeed{{status: "DECOMMISSIONED"}, {status: "SCALED_TO_ZERO", container: "c"}}, false},
		{"retired", []depSeed{{status: "FAILED", container: "c"}, {status: "DECOMMISSIONED"}}, true},
		{"a missing image over a retired one", []depSeed{{status: "DECOMMISSIONED"}, {status: "IMAGE_MISSING"}}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			for _, r := range c.rows {
				r.app, r.version, r.created = "qits-x", "1", time.Now()
				h.seedDeployment(r)
			}
			if got, err := h.e.isRetired(h.ctx, "qits-x", h.env.ID); err != nil || got != c.want {
				t.Fatalf("%v %v", got, err)
			}
		})
	}
	h := newHarness(t)
	h.e.Pool = closedPool(t)
	if _, err := h.e.isRetired(h.ctx, "qits-x", h.env.ID); err == nil {
		t.Fatal("a table that cannot be read says nothing")
	}
}
