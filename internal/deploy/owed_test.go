package deploy

// qits-5107: a release is settled only once something is recorded for it everywhere it belongs.

import (
	"bytes"
	"log/slog"
	"net/http"
	"testing"
	"time"
)

// breaks makes postgres refuse the statements of a table with an SQLSTATE, until the returned
// function is called. when is a condition on NEW, "true" for every row.
func (h *harness) breaks(table, event, when, state string) (repair func()) {
	h.t.Helper()
	exec := func(sql string) {
		if _, err := h.pool.Exec(h.ctx, sql); err != nil {
			h.t.Fatal(err)
		}
	}
	exec(`CREATE OR REPLACE FUNCTION broken() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'broken by the test' USING ERRCODE = TG_ARGV[0]; END $$`)
	exec(`CREATE TRIGGER broken BEFORE ` + event + ` ON ` + table + ` FOR EACH ROW WHEN (` + when + `) EXECUTE FUNCTION broken('` + state + `')`)
	repair = func() { exec(`DROP TRIGGER IF EXISTS broken ON ` + table) }
	h.t.Cleanup(repair)
	return repair
}

// hides makes every read of a table fail until the returned function is called.
func (h *harness) hides(table string) (repair func()) {
	h.t.Helper()
	if _, err := h.pool.Exec(h.ctx, `ALTER TABLE `+table+` RENAME TO hidden_`+table); err != nil {
		h.t.Fatal(err)
	}
	repair = func() {
		if _, err := h.pool.Exec(h.ctx, `ALTER TABLE IF EXISTS hidden_`+table+` RENAME TO `+table); err != nil {
			h.t.Fatal(err)
		}
	}
	h.t.Cleanup(repair)
	return repair
}

func (h *harness) wantOutcome(eventID, want string) {
	h.t.Helper()
	if out := owedOutcome(h, eventID); out != want {
		h.t.Fatalf("outcome %q, want %q", out, want)
	}
}

func (h *harness) logs() *bytes.Buffer {
	var b bytes.Buffer
	h.e.Log = slog.New(slog.NewTextHandler(&b, nil))
	return &b
}

func TestAReleaseWaitsWhileTheEnvironmentsCannotBeRead(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	repair := h.hides("pd_environment")
	ev := h.takeRelease("qits-x", "1.0.0")
	h.drain()
	h.wantOutcome(ev, "")
	repair()
	h.e.RetrySpecReads(h.ctx)
	h.wantRows("qits-x", "1.0.0 ACTIVE")
	h.wantOutcome(ev, "DISCHARGED")
}

func TestAReleaseWaitsUntilAnEnvironmentIsDesignated(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	designate := func(on bool) {
		if _, err := h.pool.Exec(h.ctx, "UPDATE pd_environment SET designated = $1", on); err != nil {
			t.Fatal(err)
		}
	}
	designate(false)
	ev := h.takeRelease("qits-x", "1.0.0")
	h.drain()
	h.wantOutcome(ev, "")
	designate(true)
	h.e.RetrySpecReads(h.ctx)
	h.wantRows("qits-x", "1.0.0 ACTIVE")
	h.wantOutcome(ev, "DISCHARGED")
}

func TestAReleaseWaitsWhileItsRequestCannotBeStored(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	repair := h.breaks("pd_deployment_request", "INSERT", "true", "53100")
	ev := h.takeRelease("qits-x", "1.0.0")
	h.drain()
	h.wantOutcome(ev, "")
	h.wantRows("qits-x")
	repair()
	h.e.RetrySpecReads(h.ctx)
	h.wantRows("qits-x", "1.0.0 ACTIVE")
	h.wantOutcome(ev, "DISCHARGED")
	h.wantEvents("DeploymentQueued", 1)
}

func TestGivingUpAReleaseIsLoggedAndRecorded(t *testing.T) {
	h := newHarness(t)
	out := h.logs()
	ev := h.seedOrphan(owedSeed{app: "qits-x", version: "1.0.0", attempts: MaxOwedAttempts})
	h.e.OwedReleaseSweep(h.ctx)
	h.drain()
	h.wantOutcome(ev, "EXHAUSTED")
	for _, want := range []string{"level=ERROR", "application=qits-x", "version=1.0.0"} {
		mustContain(t, out.String(), want)
	}
	h.wantRows("qits-x", "1.0.0 FAILED")
	h.wantEvents("DeploymentFailed", 1)
}

func TestRestartsDoNotUseUpTheAttemptsOfAReleaseThatWaits(t *testing.T) {
	h := newHarness(t)
	h.git.answer("1.0.0", specPath, http.StatusServiceUnavailable, "")
	ev := h.takeRelease("qits-x", "1.0.0")
	h.drain()
	for range 2 * MaxOwedAttempts {
		h.newProcess()
		h.e.SweepInFlight(h.ctx)
		h.e.SweepHeldSpecReads(h.ctx)
		h.e.OwedReleaseSweep(h.ctx)
		h.drain()
		h.e.RetrySpecReads(h.ctx)
	}
	h.wantOutcome(ev, "")
	h.wantRows("qits-x", "1.0.0 SPEC_UNREADABLE") // one row over all of them
	h.spec("1.0.0", "routes: /x\n")
	h.e.RetrySpecReads(h.ctx)
	h.wantRows("qits-x", "1.0.0 ACTIVE", "1.0.0 SPEC_UNREADABLE")
	h.wantOutcome(ev, "DISCHARGED")
}

func TestAMainFileThatStaysUnreadableIsOneRowAndEndsAtTheDeadline(t *testing.T) {
	h := newHarness(t)
	out := h.logs()
	h.git.answer("1.0.0", specPath, http.StatusServiceUnavailable, "")
	ev := h.takeRelease("qits-x", "1.0.0")
	h.drain()
	h.e.retryMu.Lock()
	since := h.e.specRetries["qits-x"].firstAt
	h.e.retryMu.Unlock()
	time.Sleep(2 * time.Millisecond)
	for range 3 {
		h.e.RetrySpecReads(h.ctx)
	}
	h.wantRows("qits-x", "1.0.0 SPEC_UNREADABLE")
	h.e.retryMu.Lock()
	again := h.e.specRetries["qits-x"].firstAt
	h.e.retryMu.Unlock()
	if !again.Equal(since) {
		t.Fatalf("the wait began at %s and now at %s", since, again)
	}
	h.expire("qits-x")
	h.e.RetrySpecReads(h.ctx)
	h.wantRows("qits-x", "1.0.0 FAILED")
	h.wantOutcome(ev, "EXHAUSTED")
	mustContain(t, deref(h.deployments("qits-x")[0].Detail), "githost answered 503")
	mustContain(t, out.String(), "level=ERROR")
	h.wantEvents("DeploymentFailed", 1)
	if r := h.requests("qits-x"); len(r) != 1 || deref(r[0].DeploymentStatus) != "FAILED" {
		t.Fatalf("requests %+v", r)
	}
}
