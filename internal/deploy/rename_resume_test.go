package deploy

// qits-5972: a start-first rename (or a rename of a SCALED_TO_ZERO predecessor, where stopOld is
// false and no pd_rename_swap row is written) taken up after a deployer restart must still emit
// the predecessor replaced event, record replaces access, and retire the predecessor.

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

func (h *renameHarness) beginStartFirstRename(body string) store.PdDeployment {
	h.t.Helper()
	pred := h.deployPredecessor(idpOnly)
	h.put(oldApp, "GREETING", "hello", false)
	h.docker.ResetCalls()
	h.events.reset()
	h.spec(newVer, "application: "+newApp+"\nrenamed_from: "+oldApp+"\n"+idpOnly+body)
	h.e.queueRelease(h.input(rel{app: newApp, version: newVer}))
	return pred
}

func (h *renameHarness) stopStartFirstAt(match func([]string) bool) store.PdDeployment {
	h.t.Helper()
	ctx, stop := context.WithCancel(h.ctx)
	defer stop()
	h.docker.SetScript(func(a []string) (swarmRes, bool) {
		if match(a) {
			stop()
		}
		return swarmRes{}, false
	})
	h.runUntil(ctx)
	h.nodes.Set(func() {})
	h.docker.SetScript(nil)
	d := h.deployments(newApp)[0]
	if ctx.Err() == nil || d.Status != "STARTING" || len(h.openSwaps()) != 0 {
		h.t.Fatalf("set up wrongly: status=%s swaps=%+v", d.Status, h.openSwaps())
	}
	return d
}

func (h *renameHarness) replacesOf(depID string) string {
	h.t.Helper()
	var out string
	if err := h.pool.QueryRow(h.ctx, "SELECT COALESCE(replaces, '') FROM pd_deployment_access WHERE deployment_id = $1", depID).Scan(&out); err != nil {
		h.t.Fatalf("read pd_deployment_access for %s: %v", depID, err)
	}
	return out
}

func (h *renameHarness) wantStartFirstRetired(d store.PdDeployment, expectServiceRemoved bool) {
	h.t.Helper()
	now := h.deployment(d.ID)
	if now.Status != "ACTIVE" {
		h.t.Fatalf("successor status=%s detail=%s", now.Status, deref(now.Detail))
	}
	if h.docker.Service(newSvc) == nil {
		h.t.Errorf("successor service %s is not running", newSvc)
	}
	if expectServiceRemoved && h.docker.Service(oldSvc) != nil {
		h.t.Errorf("predecessor service %s is still running", oldSvc)
	}
	pred := h.deployments(oldApp)[0]
	if pred.Status != "DECOMMISSIONED" || !strings.HasPrefix(deref(pred.Detail), "[decommissioned by rename to "+newApp) {
		h.t.Errorf("predecessor row not decommissioned: status=%s detail=%s", pred.Status, deref(pred.Detail))
	}
	if h.inCatalog(oldApp) {
		h.t.Errorf("predecessor %s still in catalogue", oldApp)
	}
	if s := h.settingsOf(oldApp); len(s) != 0 {
		h.t.Errorf("predecessor settings not retired: %+v", s)
	}
	if !slices.Contains(h.idp.deletes(), oldSvc) {
		h.t.Errorf("predecessor IdP client not retired: deletes=%v", h.idp.deletes())
	}
	if got := h.replacesOf(d.ID); got != oldApp {
		h.t.Errorf("pd_deployment_access.replaces = %q, want %q", got, oldApp)
	}
	var said []string
	for _, ev := range h.told("DeploymentActive") {
		said = append(said, ev.Payload["applicationName"].(string))
	}
	if !slices.Equal(said, []string{oldApp, newApp}) {
		h.t.Errorf("DeploymentActive events = %q, want [%s %s]", said, oldApp, newApp)
	}
	if len(h.told("DeploymentFailed")) != 0 {
		h.t.Errorf("unexpected DeploymentFailed events: %d", len(h.told("DeploymentFailed")))
	}
}

func (h *renameHarness) wantPredecessorUntouched() {
	h.t.Helper()
	pred := h.deployments(oldApp)[0]
	if pred.Status != "ACTIVE" {
		h.t.Errorf("predecessor status = %s, want ACTIVE", pred.Status)
	}
	if h.docker.Service(oldSvc) == nil {
		h.t.Errorf("predecessor service %s is not running", oldSvc)
	}
	if !h.inCatalog(oldApp) {
		h.t.Errorf("predecessor %s missing from catalogue", oldApp)
	}
	if s := h.settingsOf(oldApp); len(s) == 0 {
		h.t.Errorf("predecessor settings were deleted")
	}
	if slices.Contains(h.idp.deletes(), oldSvc) {
		h.t.Errorf("predecessor IdP client was deleted")
	}
}

// queryFaultTracer fails queries whose SQL contains substr, up to remaining times.
type queryFaultTracer struct {
	mu        sync.Mutex
	substr    string
	remaining int
	hits      int
}

func (q *queryFaultTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.substr != "" && strings.Contains(data.SQL, q.substr) && q.remaining > 0 {
		q.remaining--
		q.hits++
		cctx, cancel := context.WithCancelCause(ctx)
		cancel(errors.New("injected DB error on " + q.substr))
		return cctx
	}
	return ctx
}

func (q *queryFaultTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (h *renameHarness) withQueryFault(tracer *queryFaultTracer) {
	h.t.Helper()
	cfg, err := pgxpool.ParseConfig(pgtest.DSN(h.t))
	if err != nil {
		h.t.Fatal(err)
	}
	cfg.ConnConfig.Tracer = tracer
	cfg.MaxConns = 4
	pool, err := db.Open(h.ctx, cfg)
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(pool.Close)
	h.e.Pool, h.e.Resources.Pool = pool, pool
}

func TestStartFirstRenameAfterRestart(t *testing.T) {
	t.Run("not requested at nodes-control deploys again and retires predecessor", func(t *testing.T) {
		h := newRenameHarness(t)
		h.beginStartFirstRename("")
		d := h.stopStartFirstAt(isCall("pull"))
		h.restarted()
		h.goOn()
		h.wantStartFirstRetired(d, true)
	})

	t.Run("requested, pending then healthy adopts and retires predecessor", func(t *testing.T) {
		h := newRenameHarness(t)
		h.beginStartFirstRename("")
		d := h.stopStartFirstAt(createOf(newSvc))
		id := h.nodes.ID(newSvc)
		h.nodes.Set(func() { h.nodes.Services[id].Results[0].Outcome = nodescontrol.OutcomePending })
		done := make(chan struct{})
		go func() {
			defer close(done)
			h.newProcess()
			h.driver.Cfg.HealthTimeout = 5 * time.Second
			h.driver.FinishMoves(h.ctx)
			h.e.SweepInFlight(h.ctx)
			h.drain()
		}()
		time.Sleep(150 * time.Millisecond)
		if now := h.deployment(d.ID); now.Status != "STARTING" {
			t.Errorf("status while pending = %s, want STARTING", now.Status)
		}
		h.nodes.Finish(id, nodescontrol.OutcomeHealthy)
		<-done
		h.goOn()
		now := h.deployment(d.ID)
		if !strings.Contains(deref(now.Detail), "[adopted at startup: "+newSvc+" is running this deployment]") {
			t.Errorf("detail = %q", deref(now.Detail))
		}
		h.wantStartFirstRetired(d, true)
	})

	t.Run("requested, already healthy adopts and retires predecessor", func(t *testing.T) {
		h := newRenameHarness(t)
		h.beginStartFirstRename("")
		d := h.stopStartFirstAt(createOf(newSvc))
		h.restarted()
		h.goOn()
		now := h.deployment(d.ID)
		if !strings.Contains(deref(now.Detail), "[adopted at startup: "+newSvc+" is running this deployment]") {
			t.Errorf("detail = %q", deref(now.Detail))
		}
		h.wantStartFirstRetired(d, true)
	})

	t.Run("requested, failed leaves predecessor running and ACTIVE", func(t *testing.T) {
		h := newRenameHarness(t)
		h.beginStartFirstRename("")
		d := h.stopStartFirstAt(createOf(newSvc))
		h.nodes.Finish(h.nodes.ID(newSvc), nodescontrol.OutcomeFailed)
		h.restarted()
		h.goOn()
		if now := h.deployment(d.ID); now.Status != "FAILED" {
			t.Fatalf("status = %s, want FAILED: %s", now.Status, deref(now.Detail))
		}
		h.wantPredecessorUntouched()
	})

	t.Run("requested, rolled back leaves predecessor running and ACTIVE", func(t *testing.T) {
		h := newRenameHarness(t)
		h.beginStartFirstRename("")
		d := h.stopStartFirstAt(createOf(newSvc))
		h.nodes.Finish(h.nodes.ID(newSvc), nodescontrol.OutcomeRolledBack)
		h.restarted()
		h.goOn()
		if now := h.deployment(d.ID); now.Status != "ROLLED_BACK" {
			t.Fatalf("status = %s, want ROLLED_BACK: %s", now.Status, deref(now.Detail))
		}
		h.wantPredecessorUntouched()
	})

	t.Run("requested, superseded by newer settled deployment leaves predecessor untouched", func(t *testing.T) {
		h := newRenameHarness(t)
		h.beginStartFirstRename("")
		d := h.stopStartFirstAt(createOf(newSvc))
		h.served(newApp, "3.0.0")
		h.restarted()
		h.goOn()
		if now := h.deployment(d.ID); now.Status != "SUPERSEDED" {
			t.Fatalf("status = %s, want SUPERSEDED: %s", now.Status, deref(now.Detail))
		}
		h.wantPredecessorUntouched()
	})
}

func TestStartFirstRenameAfterRestart_ScaledToZeroPredecessor(t *testing.T) {
	h := newRenameHarness(t)
	h.deployPredecessor(idpOnly)
	h.put(oldApp, "GREETING", "hello", false)
	h.scaledToZero(oldApp)
	h.docker.ResetCalls()
	h.events.reset()
	// Even with stop-first, a SCALED_TO_ZERO predecessor has stopOld == false and no pd_rename_swap.
	h.spec(newVer, "application: "+newApp+"\nrenamed_from: "+oldApp+"\n"+swapFirst)
	h.e.queueRelease(h.input(rel{app: newApp, version: newVer}))
	d := h.stopStartFirstAt(createOf(newSvc))

	h.restarted()
	h.goOn()
	now := h.deployment(d.ID)
	if !strings.Contains(deref(now.Detail), "[adopted at startup: "+newSvc+" is running this deployment]") {
		t.Errorf("detail = %q", deref(now.Detail))
	}
	h.wantStartFirstRetired(d, true)
}

func TestStartFirstRenameAfterRestart_UnavailableAccessRetriesInsteadOfHandingOff(t *testing.T) {
	h := newRenameHarness(t)
	h.beginStartFirstRename("")
	d := h.stopStartFirstAt(createOf(newSvc))

	// Make AwaitLive / liveServiceAccess fail while nodes-control still reports OutcomeHealthy.
	h.nodes.Set(func() { h.nodes.Stale = true })
	h.restarted()

	// Must stay STARTING (not FAILED / handed off to observer.go) while predecessor retirement is owed.
	if now := h.deployment(d.ID); now.Status != "STARTING" {
		t.Fatalf("status = %s, want STARTING while access is unreadable: %s", now.Status, deref(now.Detail))
	}
	if pred := h.deployments(oldApp)[0]; pred.Status != "ACTIVE" {
		t.Fatalf("predecessor status = %s, want ACTIVE before access recovers", pred.Status)
	}

	// Once access is readable again, deferred settlement completes and retires the predecessor.
	h.nodes.Set(func() { h.nodes.Stale = false })
	h.goOn()
	h.wantStartFirstRetired(d, true)
}

func TestStartFirstRenameAfterRestart_DBErrorRetriesInsteadOfSkippingRetirement(t *testing.T) {
	for name, tc := range map[string]struct {
		substr string
		hits   int
	}{
		// rowSpec calls GetPreparedSpec once (swallows error), then settleAdopted's first try calls it and defers.
		"GetPreparedSpec error": {substr: "name: GetPreparedSpec", hits: 2},
		// renameOf calls ListDeploymentsForPlaceDesc on the predecessor; fail it once so settleAdopted defers.
		"renameOf error": {substr: "name: ListDeploymentsForPlaceDesc", hits: 1},
	} {
		t.Run(name, func(t *testing.T) {
			h := newRenameHarness(t)
			h.beginStartFirstRename("")
			d := h.stopStartFirstAt(createOf(newSvc))

			h.newProcess()
			h.driver.Cfg.HealthTimeout = 1
			tracer := &queryFaultTracer{substr: tc.substr, remaining: tc.hits}
			h.withQueryFault(tracer)
			h.e.SweepInFlight(h.ctx)
			h.drain()

			if tracer.hits == 0 {
				t.Fatalf("expected DB fault on %q to trigger", tc.substr)
			}
			if now := h.deployment(d.ID); now.Status != "STARTING" {
				t.Fatalf("status = %s, want STARTING after transient DB error: %s", now.Status, deref(now.Detail))
			}

			// Next retry succeeds and retires the predecessor.
			h.goOn()
			h.wantStartFirstRetired(d, true)
		})
	}
}

func TestStartFirstRenameAfterRestart_AlreadyRetiredPredecessor(t *testing.T) {
	t.Run("fully retired predecessor is not removed again", func(t *testing.T) {
		h := newRenameHarness(t)
		h.deployPredecessor(idpOnly)
		d1 := h.deploySuccessor(newVer, idpOnly)
		if d1.Status != "ACTIVE" || h.deployments(oldApp)[0].Status != "DECOMMISSIONED" {
			t.Fatalf("initial rename failed: succ=%s pred=%s", d1.Status, h.deployments(oldApp)[0].Status)
		}
		h.docker.ResetCalls()
		h.events.reset()

		// A later release still carries renamed_from: qits-old.
		h.spec("2.1.0", "application: "+newApp+"\nrenamed_from: "+oldApp+"\n"+idpOnly)
		h.e.queueRelease(h.input(rel{app: newApp, version: "2.1.0"}))
		d2 := h.stopStartFirstAt(updateOf(newSvc))

		h.restarted()
		h.goOn()
		if now := h.deployment(d2.ID); now.Status != "ACTIVE" {
			t.Fatalf("status = %s, want ACTIVE: %s", now.Status, deref(now.Detail))
		}
		if n := h.count(isCall("service", "rm", oldSvc)); n != 0 {
			t.Errorf("RemoveService called %d times on already-retired predecessor %s", n, oldSvc)
		}
		if got := h.replacesOf(d2.ID); got != oldApp {
			t.Errorf("pd_deployment_access.replaces = %q, want %q", got, oldApp)
		}
	})

	t.Run("decommissioned predecessor with leftover settings is cleaned up via retirementOwed", func(t *testing.T) {
		h := newRenameHarness(t)
		h.deployPredecessor(idpOnly)
		d1 := h.deploySuccessor(newVer, idpOnly)
		if d1.Status != "ACTIVE" || h.deployments(oldApp)[0].Status != "DECOMMISSIONED" {
			t.Fatalf("initial rename failed: succ=%s pred=%s", d1.Status, h.deployments(oldApp)[0].Status)
		}
		// Simulate leftover setting on the already-decommissioned predecessor.
		h.put(oldApp, "LEFTOVER", "value", false)
		h.docker.ResetCalls()
		h.events.reset()

		h.spec("2.1.0", "application: "+newApp+"\nrenamed_from: "+oldApp+"\n"+idpOnly)
		h.e.queueRelease(h.input(rel{app: newApp, version: "2.1.0"}))
		d2 := h.stopStartFirstAt(updateOf(newSvc))

		h.restarted()
		h.goOn()
		if now := h.deployment(d2.ID); now.Status != "ACTIVE" {
			t.Fatalf("status = %s, want ACTIVE: %s", now.Status, deref(now.Detail))
		}
		if s := h.settingsOf(oldApp); len(s) != 0 {
			t.Errorf("leftover predecessor settings were not cleaned up: %+v", s)
		}
	})
}

func TestStartFirstRenameAfterRestart_BetweenActiveCommitAndRetirement(t *testing.T) {
	h := newRenameHarness(t)
	h.beginStartFirstRename("")
	d := h.stopStartFirstAt(createOf(newSvc))

	// Fail event delivery on the first restart so ACTIVE + pd_pending_verdict commit,
	// but settleVerdicts stops before cleanUpAfter / retireAfterCutover runs.
	h.events.mu.Lock()
	h.events.down = true
	h.events.mu.Unlock()
	h.restarted()

	if now := h.deployment(d.ID); now.Status != "ACTIVE" {
		t.Fatalf("status = %s, want ACTIVE after commit", now.Status)
	}
	if pred := h.deployments(oldApp)[0]; pred.Status != "ACTIVE" || h.docker.Service(oldSvc) == nil {
		t.Fatalf("predecessor should not be retired yet: status=%s running=%v", pred.Status, h.docker.Service(oldSvc) != nil)
	}

	// Next restart with event bus healthy replays pd_pending_verdict and retires the predecessor.
	h.events.mu.Lock()
	h.events.down = false
	h.events.mu.Unlock()
	h.restarted()
	h.goOn()
	h.wantStartFirstRetired(d, true)
}
