package deploy

// Ported from PdSweepAdoptionTest, PdSweepAdoptionPublishTest, PdHeldSpecSweepTest,
// PdSpecRetryTest, PdOwedReleaseTest and PdInterruptedReleaseRedriveTest.

import (
	"net/http"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/bus"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// ---------------------------------------------------------------- SweepInFlight

func TestAStartingRowWhoseServiceRunsItsDeploymentIsAdoptedAndItsPredecessorDecommissioned(t *testing.T) {
	h := newHarness(t)
	pred := h.seedDeployment(depSeed{app: "qits-deployments", status: "ACTIVE", version: "1.0.0", container: "dev-qits-deployments"})
	row := h.seedDeployment(depSeed{app: "qits-deployments", status: "STARTING", version: "1.0.1", container: "dev-qits-deployments", routes: "/deployments", nav: "system.Deployments:2=ui"})
	h.docker.put("dev-qits-deployments", &fakeSvc{Image: "registry/x@sha256:1", DeploymentID: row.ID, Tasks: "Running",
		Labels: map[string]string{domain.LabelExposure: "private", domain.LabelIngress: "direct", domain.LabelPublicName: "true"}})

	h.e.SweepInFlight(h.ctx)

	got := h.deployment(row.ID)
	if got.Status != "ACTIVE" || deref(got.Detail) != "[adopted at startup: dev-qits-deployments is running this deployment]" {
		t.Fatalf("row %+v", got)
	}
	if h.deployment(pred.ID).Status != "DECOMMISSIONED" {
		t.Fatal("predecessor should be decommissioned")
	}
	active := h.events.named("DeploymentActive")
	if len(active) != 1 {
		t.Fatalf("events %v", h.events.names())
	}
	p := active[0].Payload
	if p["exposure"] != "private" || p["ingress"] != "direct" || p["publicName"] != true || p["environmentName"] != "dev" {
		t.Fatalf("payload %v", p)
	}
	nav := p["navigation"].([]any)
	if len(nav) != 1 || nav[0].(map[string]any)["label"] != "Deployments" || nav[0].(map[string]any)["subpath"] != "ui" {
		t.Fatalf("navigation is the application's, not a route's: %v", nav)
	}
	if eps := p["endpoints"].([]any); len(eps) != 1 || eps[0].(map[string]any)["upstreamHost"] != "dev-qits-deployments" {
		t.Fatalf("endpoints %v", eps)
	}
}

func TestSweepInFlightSettlements(t *testing.T) {
	cases := []struct {
		name       string
		version    string
		image      string
		present    bool
		status     string
		container  string
		wantStatus string
		interrupt  bool
	}{
		{"a row deployed by a release is adopted on its version", "1.0.1", "registry/qits-x:1.0.1", true, "STARTING", "dev-qits-x", "ACTIVE", false},
		{"a service running a newer version supersedes the row", "1.0.1", "registry/qits-x:1.0.2", true, "STARTING", "dev-qits-x", "SUPERSEDED", false},
		{"a service still running an older version interrupts the row", "1.0.1", "registry/qits-x:1.0.0", true, "STARTING", "dev-qits-x", "FAILED", true},
		{"a sha row whose service runs another image cannot be ordered", "", "registry/qits-x", true, "STARTING", "dev-qits-x", "FAILED", true},
		{"a starting row with no service still fails", "1.0.1", "", false, "STARTING", "dev-qits-x", "FAILED", true},
		{"a starting row with no name fails", "1.0.1", "", false, "STARTING", "", "FAILED", true},
		{"a queued row is failed without asking the runtime", "1.0.1", "", true, "QUEUED", "dev-qits-x", "FAILED", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			row := h.seedDeployment(depSeed{app: "qits-x", status: c.status, version: c.version, container: c.container})
			if c.present {
				h.docker.put("dev-qits-x", &fakeSvc{Image: c.image, Tasks: "Running"})
			}
			h.e.SweepInFlight(h.ctx)
			got := h.deployment(row.ID)
			if got.Status != c.wantStatus || got.Interrupted != c.interrupt || got.FinishedAt == nil {
				t.Fatalf("row %+v", got)
			}
			if c.status == "QUEUED" && len(h.docker.calls) != 0 {
				t.Fatalf("the runtime was asked: %v", h.docker.calls)
			}
			if c.wantStatus == "SUPERSEDED" {
				mustContain(t, deref(got.Detail), "is already running 1.0.2")
				if len(h.events.all()) != 0 {
					t.Fatal("a superseded row announces nothing")
				}
			}
		})
	}
}

func TestSweepInFlightWithoutADriverFailsEverything(t *testing.T) {
	h := newHarness(t)
	h.e.Driver = nil
	row := h.seedDeployment(depSeed{app: "qits-x", status: "STARTING", version: "1", container: "dev-qits-x"})
	h.e.SweepInFlight(h.ctx)
	if got := h.deployment(row.ID); got.Status != "FAILED" || !got.Interrupted {
		t.Fatalf("row %+v", got)
	}
}

func TestAnnounceAdopted(t *testing.T) {
	t.Run("an application that declares no routes announces its empty snapshot", func(t *testing.T) {
		h := newHarness(t)
		row := h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: "1", container: "qits_dev-qits-x"})
		h.docker.put("qits_dev-qits-x", &fakeSvc{Labels: map[string]string{domain.LabelExposure: "isolated"}})
		h.e.AnnounceAdopted(h.ctx, row, time.Now())
		p := h.events.named("DeploymentActive")[0].Payload
		if len(p["endpoints"].([]any)) != 0 || len(p["navigation"].([]any)) != 0 || p["exposure"] != "isolated" {
			t.Fatalf("payload %v", p)
		}
	})
	t.Run("a row without its routing snapshot announces nothing", func(t *testing.T) {
		h := newHarness(t)
		row := h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: "1", container: "dev-qits-x", noPort: true})
		h.e.AnnounceAdopted(h.ctx, row, time.Now())
		if len(h.events.all()) != 0 {
			t.Fatal("nothing rather than an empty snapshot")
		}
	})
	t.Run("unreadable labels fall back to public and no environment name for an unknown tier", func(t *testing.T) {
		h := newHarness(t)
		row := h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: "1", container: "dev-qits-x", routes: "/x, ,/y"})
		row.EnvironmentID = sp("unknown-tier")
		h.docker.setScript(func(args []string) (r swarmRes, ok bool) {
			if len(args) > 1 && args[0] == "service" && args[1] == "ls" {
				return failRes("daemon down"), true
			}
			return r, false
		})
		h.e.AnnounceAdopted(h.ctx, row, time.Now())
		p := h.events.named("DeploymentActive")[0].Payload
		if p["exposure"] != "public" || p["environmentName"] != nil || len(p["endpoints"].([]any)) != 2 {
			t.Fatalf("payload %v", p)
		}
	})
	t.Run("without an announcer nothing is said", func(t *testing.T) {
		h := newHarness(t)
		h.e.Announcer = nil
		row := h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: "1", container: "dev-qits-x"})
		h.e.AnnounceAdopted(h.ctx, row, time.Now())
		if len(h.events.all()) != 0 {
			t.Fatal()
		}
	})
	t.Run("live access without a driver or container is public", func(t *testing.T) {
		h := newHarness(t)
		if exp, ig, pub := h.e.liveServiceAccess(h.ctx, " "); exp != "public" || ig != nil || pub != nil {
			t.Fatal()
		}
	})
}

// ---------------------------------------------------------------- SweepHeldSpecReads

func TestSweepHeldSpecReads(t *testing.T) {
	t.Run("a held row whose application now serves a later deployment is superseded", func(t *testing.T) {
		h := newHarness(t)
		held := h.seedDeployment(depSeed{app: "qits-x", status: "SPEC_UNREADABLE", version: "1.0.1", detail: "[deployment spec unreadable: 403]"})
		h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: "1.0.0"})
		h.e.SweepHeldSpecReads(h.ctx)
		got := h.deployment(held.ID)
		if got.Status != "SUPERSEDED" || deref(got.Detail) != "[deployment spec unreadable: 403]" {
			t.Fatalf("row %+v", got)
		}
	})
	t.Run("an earlier row serving the very version it was held on supersedes it", func(t *testing.T) {
		h := newHarness(t)
		h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: "1.0.1"})
		held := h.seedDeployment(depSeed{app: "qits-x", status: "SPEC_UNREADABLE", version: "1.0.1"})
		h.seedDeployment(depSeed{app: "qits-x", status: "FAILED", version: "1.0.2"})
		h.e.SweepHeldSpecReads(h.ctx)
		if got := h.deployment(held.ID); got.Status != "SUPERSEDED" {
			t.Fatalf("row %+v", got)
		}
	})
	t.Run("a held row with nothing serving is failed", func(t *testing.T) {
		h := newHarness(t)
		h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: "0.9.0"})
		held := h.seedDeployment(depSeed{app: "qits-x", status: "SPEC_UNREADABLE", version: "1.0.1"})
		h.e.SweepHeldSpecReads(h.ctx)
		if got := h.deployment(held.ID); got.Status != "FAILED" {
			t.Fatalf("row %+v", got)
		}
	})
	t.Run("a row this process is still holding is left alone", func(t *testing.T) {
		h := newHarness(t)
		h.git.answer("1.0.1", specPath, http.StatusServiceUnavailable, "")
		h.announce(rel{app: "qits-x", version: "1.0.1"})
		held := h.deployments("qits-x")[0]
		if held.Status != "SPEC_UNREADABLE" {
			t.Fatalf("row %+v", held)
		}
		h.e.SweepHeldSpecReads(h.ctx)
		if got := h.deployment(held.ID); got.Status != "SPEC_UNREADABLE" {
			t.Fatalf("row %+v", got)
		}
	})
}

// ---------------------------------------------------------------- spec retry

func TestARefusedSpecReadIsHeldAndDeploysForRealOnceTheGitHostAnswers(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /held\n")
	h.announce(rel{app: "qits-held", version: "1.0.0"})
	h.docker.resetCalls()

	h.git.answer("1.0.1", specPath, http.StatusForbidden, "")
	h.announce(rel{app: "qits-held", version: "1.0.1"})
	rows := h.deployments("qits-held")
	if rows[0].Status != "SPEC_UNREADABLE" || deref(rows[0].Version) != "1.0.1" || rows[1].Status != "ACTIVE" {
		t.Fatalf("rows %+v", rows)
	}
	mustContain(t, deref(rows[0].Detail), "githost answered 403")
	if len(h.docker.callsLike("pull")) != 0 {
		t.Fatal("a held release never guesses a topology")
	}

	h.spec("1.0.1", "routes: /held\n")
	h.e.RetrySpecReads(h.ctx)
	rows = h.deployments("qits-held")
	if len(rows) != 3 || rows[0].Status != "ACTIVE" || rows[1].Status != "SPEC_UNREADABLE" || rows[2].Status != "DECOMMISSIONED" {
		t.Fatalf("rows %+v", rows)
	}
	if h.e.isHeldOnSpec("qits-held") {
		t.Fatal("no longer held")
	}
}

func TestAHeldReleaseIsReadAgainEveryTickUntilItAnswersAndFailsAtTheDeadline(t *testing.T) {
	h := newHarness(t)
	h.git.answer("1.0.0", specPath, http.StatusTooManyRequests, "")
	h.announce(rel{app: "qits-held", version: "1.0.0"})
	h.e.RetrySpecReads(h.ctx)
	h.e.RetrySpecReads(h.ctx)
	if n := h.git.hitCount("1.0.0", specPath); n != 3 {
		t.Fatalf("expected three reads, got %d", n)
	}
	// Past the deadline the held rows are failed and the release is dropped.
	h.e.retryMu.Lock()
	h.e.specRetries["qits-held"].firstAt = time.Now().Add(-2 * SpecRetryDeadline)
	h.e.retryMu.Unlock()
	h.e.RetrySpecReads(h.ctx)
	rows := h.deployments("qits-held")
	if rows[0].Status != "FAILED" || h.e.isHeldOnSpec("qits-held") {
		t.Fatalf("rows %+v", rows)
	}
}

func TestAHeldReleaseWhoseSpecTurnsOutToBeAbsentIsSettledRatherThanDeployed(t *testing.T) {
	h := newHarness(t)
	eventID := ids.New().String()
	h.git.answer("1.0.0", specPath, http.StatusServiceUnavailable, "")
	h.busRelease(eventID, bus.SoftwareReleasePayload{RepoID: "repo-x", Version: "1.0.0", PackageName: "qits/qits-held"})
	if h.deployments("qits-held")[0].Status != "SPEC_UNREADABLE" {
		t.Fatal("held expected")
	}
	// The owed release is not discharged while its release is held.
	if out := owedOutcome(h, eventID); out != "" {
		t.Fatalf("owed outcome %q", out)
	}
	h.git.forget("1.0.0", specPath)
	h.e.RetrySpecReads(h.ctx)
	row := h.deployments("qits-held")[0]
	if row.Status != "FAILED" || deref(row.Detail) != "repository declares no .config/qits/deployments.yml" {
		t.Fatalf("row %+v", row)
	}
	if len(h.docker.callsLike("pull")) != 0 {
		t.Fatal("an absent file deploys nothing")
	}
}

func TestANewerVersionSupersedesAHeldReleaseRatherThanRacingIt(t *testing.T) {
	h := newHarness(t)
	h.git.answer("1.0.1", specPath, http.StatusForbidden, "")
	h.announce(rel{app: "qits-held", version: "1.0.1"})
	h.spec("1.0.2", "routes: /held\n")
	h.announce(rel{app: "qits-held", version: "1.0.2"})
	if h.e.isHeldOnSpec("qits-held") {
		t.Fatal("the held entry went with the newer release")
	}
	h.e.RetrySpecReads(h.ctx)
	rows := h.deployments("qits-held")
	if len(rows) != 2 || deref(rows[0].Version) != "1.0.2" || rows[0].Status != "ACTIVE" || rows[1].Status != "SPEC_UNREADABLE" {
		t.Fatalf("rows %+v", rows)
	}
}

// ---------------------------------------------------------------- owed releases

func owedOutcome(h *harness, eventID string) string {
	h.t.Helper()
	var out *string
	if err := h.pool.QueryRow(h.ctx, "SELECT outcome FROM pd_owed_release WHERE event_id = $1", eventID).Scan(&out); err != nil {
		h.t.Fatalf("owed release %s: %v", eventID, err)
	}
	return deref(out)
}

func owedAttempts(h *harness, eventID string) int32 {
	var n int32
	if err := h.pool.QueryRow(h.ctx, "SELECT attempts FROM pd_owed_release WHERE event_id = $1", eventID).Scan(&n); err != nil {
		h.t.Fatal(err)
	}
	return n
}

type owedSeed struct {
	app, version string
	attempts     int
	hold         bool
	priority     *string
	qid          *string
}

// seedOrphan records an owed release accepted by a process that no longer exists.
func (h *harness) seedOrphan(s owedSeed) string {
	h.t.Helper()
	eventID := ids.New().String()
	pkg := "qits/" + s.app
	for i := 0; i < max(1, s.attempts); i++ {
		if _, err := h.q.UpsertOwedRelease(h.ctx, store.UpsertOwedReleaseParams{
			ID: ids.New().String(), EventID: eventID, ApplicationName: s.app, Version: s.version, PackageName: &pkg,
			RepoID: sp("repo-" + s.app), RepoName: sp(s.app), AcceptedBy: sp("dead-instance"), AcceptedAt: time.Now().UTC(),
			Priority: s.priority, DeployHold: s.hold, ReleaseRequestQualifiedID: s.qid, CausationID: &eventID,
		}); err != nil {
			h.t.Fatal(err)
		}
	}
	return eventID
}

func TestAReleaseTakenOffTheBusIsRecordedAsOwedAndSettledWhenItHasDeployed(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	eventID := ids.New().String()
	if err := h.e.HandleSoftwareRelease(h.ctx, eventID, bus.SoftwareReleasePayload{RepoID: "repo-x", Version: "1.0.0", PackageName: "qits/qits-x", Priority: sp("LOW")}); err != nil {
		t.Fatal(err)
	}
	if out := owedOutcome(h, eventID); out != "" {
		t.Fatalf("owed before the worker ran: %q", out)
	}
	// An obligation this process is holding is never re-driven by its own sweep.
	h.e.OwedReleaseSweep(h.ctx)
	h.drain()
	if out := owedOutcome(h, eventID); out != "DISCHARGED" {
		t.Fatalf("outcome %q", out)
	}
	if len(h.deployments("qits-x")) != 1 {
		t.Fatal("deployed once")
	}
	if r := h.requests("qits-x")[0]; deref(r.Priority) != "LOW" {
		t.Fatalf("priority %v", r.Priority)
	}
}

func TestOwedReleaseSweep(t *testing.T) {
	t.Run("a release accepted by a dead process is re-driven and mints its request", func(t *testing.T) {
		h := newHarness(t)
		h.spec("1.0.0", "routes: /x\n")
		ev := h.seedOrphan(owedSeed{app: "qits-x", version: "1.0.0", priority: sp("HIGH")})
		h.e.OwedReleaseSweep(h.ctx)
		h.drain()
		if out := owedOutcome(h, ev); out != "DISCHARGED" || owedAttempts(h, ev) != 2 {
			t.Fatalf("outcome %q attempts %d", out, owedAttempts(h, ev))
		}
		reqs := h.requests("qits-x")
		if len(reqs) != 1 || deref(reqs[0].Priority) != "HIGH" || deref(reqs[0].PackageName) != "qits/qits-x" {
			t.Fatalf("requests %+v", reqs)
		}
		if d := h.deployments("qits-x"); len(d) != 1 || d[0].Status != "ACTIVE" || deref(d[0].CausationID) != ev {
			t.Fatalf("rows %+v", d)
		}
		// A second sweep over a settled obligation does nothing.
		h.e.OwedReleaseSweep(h.ctx)
		h.drain()
		if len(h.requests("qits-x")) != 1 {
			t.Fatal("no second request")
		}
	})
	t.Run("the re-drive goes through the release event door and refuses an undeclared repository", func(t *testing.T) {
		h := newHarness(t)
		ev := h.seedOrphan(owedSeed{app: "qits-x", version: "1.0.0"})
		h.e.OwedReleaseSweep(h.ctx)
		h.drain()
		if len(h.deployments("qits-x")) != 0 {
			t.Fatal("refused, not deployed")
		}
		mustContain(t, deref(h.requests("qits-x")[0].GateDetail), "declares no .config/qits/deployments.yml")
		if owedOutcome(h, ev) != "DISCHARGED" {
			t.Fatal()
		}
	})
	t.Run("a re-driven obligation keeps its hold", func(t *testing.T) {
		h := newHarness(t)
		h.spec("1.0.0", "routes: /x\n")
		h.seedOrphan(owedSeed{app: "qits-x", version: "1.0.0", hold: true, qid: sp("qits-rr-3")})
		h.e.OwedReleaseSweep(h.ctx)
		h.drain()
		r := h.requests("qits-x")
		if len(r) != 1 || !r[0].DeployHold || r[0].QualityGate != "UNMET" || len(h.deployments("qits-x")) != 0 {
			t.Fatalf("requests %+v", r)
		}
	})
	t.Run("a version that was already requested and decided mints no second request", func(t *testing.T) {
		h := newHarness(t)
		h.seedRequest(reqSeed{app: "qits-x", version: "1.0.0", repo: "r", settled: true})
		ev := h.seedOrphan(owedSeed{app: "qits-x", version: "1.0.0"})
		h.e.OwedReleaseSweep(h.ctx)
		h.drain()
		if owedOutcome(h, ev) != "ALREADY_REQUESTED" || len(h.requests("qits-x")) != 1 {
			t.Fatal()
		}
	})
	t.Run("a held request counts as already requested", func(t *testing.T) {
		h := newHarness(t)
		h.seedRequest(reqSeed{app: "qits-x", version: "1.0.0", repo: "r", gate: "UNMET", hold: true})
		ev := h.seedOrphan(owedSeed{app: "qits-x", version: "1.0.0", hold: true})
		h.e.OwedReleaseSweep(h.ctx)
		if owedOutcome(h, ev) != "ALREADY_REQUESTED" {
			t.Fatal()
		}
	})
	t.Run("a re-drive of a stale release is superseded rather than rolled back", func(t *testing.T) {
		h := newHarness(t)
		h.seedRequest(reqSeed{app: "qits-x", version: "1.0.5", repo: "r", settled: true})
		ev := h.seedOrphan(owedSeed{app: "qits-x", version: "1.0.0"})
		h.e.OwedReleaseSweep(h.ctx)
		h.drain()
		if owedOutcome(h, ev) != "SUPERSEDED" || len(h.requests("qits-x")) != 1 {
			t.Fatal()
		}
	})
	t.Run("an obligation taken up too often is exhausted", func(t *testing.T) {
		h := newHarness(t)
		ev := h.seedOrphan(owedSeed{app: "qits-x", version: "1.0.0", attempts: MaxOwedAttempts})
		h.e.OwedReleaseSweep(h.ctx)
		h.drain()
		if owedOutcome(h, ev) != "EXHAUSTED" || len(h.requests("qits-x")) != 0 {
			t.Fatal()
		}
	})
}

func TestInterruptedReleaseRedrive(t *testing.T) {
	t.Run("a release left interrupted by a self update is deployed by the successor", func(t *testing.T) {
		h := newHarness(t)
		h.spec("1.0.0", "routes: /x\n")
		dep := h.seedDeployment(depSeed{app: "qits-x", status: "QUEUED", version: "1.0.0"})
		h.seedRequest(reqSeed{app: "qits-x", version: "1.0.0", repo: "repo-qits-x", settled: true, depID: dep.ID})
		ev := h.seedOrphan(owedSeed{app: "qits-x", version: "1.0.0"})
		h.e.SweepInFlight(h.ctx) // the successor's startup sweep fails it as interrupted
		h.e.OwedReleaseSweep(h.ctx)
		h.drain()
		if owedOutcome(h, ev) != "DISCHARGED" {
			t.Fatalf("outcome %q", owedOutcome(h, ev))
		}
		rows := h.deployments("qits-x")
		if len(rows) != 2 || rows[0].Status != "ACTIVE" || rows[1].Status != "FAILED" || !rows[1].Interrupted {
			t.Fatalf("rows %+v", rows)
		}
	})
	t.Run("a newer requested version still blocks the re-drive", func(t *testing.T) {
		h := newHarness(t)
		dep := h.seedDeployment(depSeed{app: "qits-x", status: "FAILED", version: "1.0.0", interrupted: true})
		h.seedRequest(reqSeed{app: "qits-x", version: "1.0.0", repo: "r", settled: true, depID: dep.ID})
		h.seedRequest(reqSeed{app: "qits-x", version: "1.0.1", repo: "r", settled: true})
		ev := h.seedOrphan(owedSeed{app: "qits-x", version: "1.0.0"})
		h.e.OwedReleaseSweep(h.ctx)
		if owedOutcome(h, ev) != "SUPERSEDED" {
			t.Fatal()
		}
	})
	t.Run("a request that really failed is still already requested", func(t *testing.T) {
		h := newHarness(t)
		dep := h.seedDeployment(depSeed{app: "qits-x", status: "FAILED", version: "1.0.0"})
		h.seedRequest(reqSeed{app: "qits-x", version: "1.0.0", repo: "r", settled: true, depID: dep.ID})
		ev := h.seedOrphan(owedSeed{app: "qits-x", version: "1.0.0"})
		h.e.OwedReleaseSweep(h.ctx)
		if owedOutcome(h, ev) != "ALREADY_REQUESTED" {
			t.Fatal()
		}
	})
	t.Run("one decided place is enough to meet the request", func(t *testing.T) {
		h := newHarness(t)
		other := h.seedEnv("prod", true)
		dep := h.seedDeployment(depSeed{app: "qits-x", status: "FAILED", version: "1.0.0", interrupted: true})
		h.seedRequest(reqSeed{app: "qits-x", version: "1.0.0", repo: "r", settled: true, depID: dep.ID})
		h.seedRequest(reqSeed{app: "qits-x", version: "1.0.0", repo: "r", settled: true, env: &other.ID})
		ev := h.seedOrphan(owedSeed{app: "qits-x", version: "1.0.0"})
		h.e.OwedReleaseSweep(h.ctx)
		if owedOutcome(h, ev) != "ALREADY_REQUESTED" {
			t.Fatal()
		}
	})
}

func TestHandleSoftwareReleaseIgnoresIncompleteAndStaleReleases(t *testing.T) {
	h := newHarness(t)
	for _, p := range []bus.SoftwareReleasePayload{
		{RepoID: " ", Version: "1", PackageName: "qits/qits-x"},
		{RepoID: "r", Version: "", PackageName: "qits/qits-x"},
		{RepoID: "r", Version: "1", PackageName: "  "},
	} {
		if err := h.e.HandleSoftwareRelease(h.ctx, ids.New().String(), p); err != nil {
			t.Fatal(err)
		}
	}
	h.seedRequest(reqSeed{app: "qits-x", version: "2.0.0", repo: "r", settled: true})
	ev := ids.New().String()
	if err := h.e.HandleSoftwareRelease(h.ctx, ev, bus.SoftwareReleasePayload{RepoID: "r", Version: "1.0.0", PackageName: "qits/qits-x:tag"}); err != nil {
		t.Fatal(err)
	}
	var n int
	_ = h.pool.QueryRow(h.ctx, "SELECT count(*) FROM pd_owed_release").Scan(&n)
	if n != 0 || len(h.e.workCh) != 0 {
		t.Fatalf("nothing owed or queued, got %d owed", n)
	}
}
