package deploy

// qits-5865: defer own-service updates behind queued work with an anti-starvation cap, drain
// already-accepted unpersisted levers, and refuse late levers with 503.

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// setupSelfLive seeds the deployer itself and the named apps as live in dev.
func (h *harness) setupSelfLive(apps ...string) {
	h.t.Helper()
	h.runsAs(selfSvc)
	liveSelf := h.served(selfApp, vOld)
	h.docker.Put(selfSvc, &fakeSvc{
		Image: "x/" + selfApp + ":" + vOld, DeploymentID: liveSelf.ID, Tasks: "Running", Replicas: 1,
		UpdateState: "completed", StartedAt: "2026-01-01 00:00:00 +0000 UTC",
	})
	h.spec(vNew, "routes: /deployments\nupdate_order: stop-first\n")
	for _, app := range apps {
		live := h.served(app, "1.0.0")
		if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment SET browser_host = $2 WHERE id = $1", live.ID, strings.TrimPrefix(app, "qits-")); err != nil {
			h.t.Fatal(err)
		}
		h.docker.Put("dev-"+app, &fakeSvc{
			Image: "x/" + app + ":1.0.0", DeploymentID: live.ID, Tasks: "Running", Replicas: 1,
			UpdateState: "completed", StartedAt: "2026-01-01 00:00:00 +0000 UTC",
		})
	}
	h.spec("1.0.0", plain)
}

// seedResourceForRetire inserts a Postgres resource row for app so Retire's markDatabases would
// write a pd_resource_drop row if Retire were allowed past the drain gate.
func (h *harness) seedResourceForRetire(app string) string {
	h.t.Helper()
	resID := ids.New().String()
	_, err := h.pool.Exec(h.ctx, `
		INSERT INTO pd_resource (id, application_name, environment_name, resource_name, resource_type, database_name, role_name, password, created_at, server)
		VALUES ($1, $2, 'dev', 'db', 'postgresql', $3, $3, 'pw', $4, 'private')
	`, resID, app, strings.ReplaceAll(app, "-", "_"), time.Now().UTC())
	if err != nil {
		h.t.Fatal(err)
	}
	return resID
}

func (h *harness) dropCount(resID string) int {
	h.t.Helper()
	var n int
	if err := h.pool.QueryRow(h.ctx, `SELECT count(*) FROM pd_resource_drop WHERE resource_id = $1`, resID).Scan(&n); err != nil {
		h.t.Fatal(err)
	}
	return n
}

// assertAllSixLeversRefused503 calls every unpersisted lever (plus EnqueueLeverAlone) and asserts
// HTTP 503 with zero DB drop-date or rollback-event side effects.
func (h *harness) assertAllSixLeversRefused503(retireApp, retireResID, rollbackApp, otherApp string) {
	h.t.Helper()
	beforeEvents := len(h.events.named("ApplicationRollbackRequested"))
	beforeDrops := h.dropCount(retireResID)

	calls := map[string]func() error{
		"scale": func() error {
			_, err := h.e.Scale(h.ctx, h.appID(otherApp), ip(0), "alice")
			return err
		},
		"restart": func() error {
			_, err := h.e.Restart(h.ctx, h.appID(otherApp), "alice")
			return err
		},
		"redeploy": func() error {
			_, err := h.e.Redeploy(h.ctx, h.appID(otherApp))
			return err
		},
		"rollback": func() error {
			_, err := h.e.Rollback(h.ctx, h.appID(rollbackApp), &RollbackRequest{Version: "0.9.0", Reason: "bad release"}, "alice")
			return err
		},
		"retire": func() error {
			_, err := h.e.Retire(h.ctx, h.appID(retireApp), bp(false), "alice")
			return err
		},
		"moveHome": func() error {
			_, err := h.e.MoveHome(h.ctx, h.appID(otherApp), homes.Nodes, "alice")
			return err
		},
		"enqueueLeverAlone": func() error {
			return h.e.EnqueueLeverAlone(func(context.Context) {})
		},
	}
	for name, fn := range calls {
		err := fn()
		if got := statusOf(h.t, err); got != http.StatusServiceUnavailable {
			h.t.Fatalf("%s: status %d, want 503 (%v)", name, got, err)
		}
		mustContain(h.t, err.Error(), "restarting for its own update")
	}
	if got := h.dropCount(retireResID); got != beforeDrops {
		h.t.Fatalf("refused Retire wrote %d pd_resource_drop row(s), want %d", got, beforeDrops)
	}
	if got := len(h.events.named("ApplicationRollbackRequested")); got != beforeEvents {
		h.t.Fatalf("refused Rollback emitted %d ApplicationRollbackRequested event(s), want %d", got, beforeEvents)
	}
}

func TestOwnUpdateDefersBehindQueuedLeversAndDeployments(t *testing.T) {
	h := newHarness(t)
	h.setupSelfLive("qits-a", "qits-b", "qits-c", "qits-d")
	h.spec("2.0.0", plain)

	// Keep the deployer's own update in updating state so awaitReplacement holds the worker once
	// selfApp begins, while every other service completes immediately.
	h.docker.Mu.Lock()
	h.docker.Outcome = func(image string) (string, string) {
		if strings.Contains(image, selfApp) {
			return "updating", ""
		}
		return "completed", ""
	}
	h.docker.Mu.Unlock()

	busy := make(chan struct{})
	h.e.Enqueue(func(context.Context) { <-busy })
	stop := h.works()

	// Enqueue own-service update FIRST, then unpersisted levers and another deployment behind it.
	h.takeRelease(selfApp, vNew)
	if _, err := h.e.Restart(h.ctx, h.appID("qits-a"), "alice"); err != nil {
		t.Fatalf("Restart: %v", err)
	}
	if _, err := h.e.Scale(h.ctx, h.appID("qits-b"), ip(0), "alice"); err != nil {
		t.Fatalf("Scale: %v", err)
	}
	redeployRes, err := h.e.Redeploy(h.ctx, h.appID("qits-c"))
	if err != nil {
		t.Fatalf("Redeploy: %v", err)
	}
	h.takeRelease("qits-d", "2.0.0")
	close(busy)

	// Wait for selfApp to begin; by that point every queued lever and deployment must have finished.
	h.begins(selfApp, 1)
	stop()

	if d := h.deployments("qits-a")[0]; !strings.Contains(deref(d.Detail), "[restarted by alice") {
		t.Fatalf("qits-a was not restarted before self-update: %+v", d)
	}
	if d := h.deployments("qits-b")[0]; d.Status != "SCALED_TO_ZERO" {
		t.Fatalf("qits-b was not scaled to 0 before self-update: %+v", d)
	}
	if d := h.deployment(redeployRes.DeploymentID); d.Status != "ACTIVE" {
		t.Fatalf("qits-c redeploy did not complete before self-update: %+v", d)
	}
	if d := h.deployments("qits-d")[0]; d.Status != "ACTIVE" || deref(d.Version) != "2.0.0" {
		t.Fatalf("qits-d deployment did not complete before self-update: %+v", d)
	}

	// Verify docker update order: selfSvc must come AFTER qits-a, qits-b, qits-c, qits-d.
	var touched []string
	for _, call := range h.docker.CallsLike("service") {
		if call[1] == "update" || call[1] == "scale" {
			name, _, _ := strings.Cut(call[len(call)-1], "=")
			touched = append(touched, name)
		}
	}
	selfIdx := slices.Index(touched, selfSvc)
	if selfIdx < 0 {
		t.Fatalf("selfSvc never updated: %v", touched)
	}
	for _, svc := range []string{"dev-qits-a", "dev-qits-b", "dev-qits-c", "dev-qits-d"} {
		idx := slices.Index(touched, svc)
		if idx < 0 || idx > selfIdx {
			t.Fatalf("%s updated at %d, selfSvc at %d (order: %v)", svc, idx, selfIdx, touched)
		}
	}
}

func TestOwnUpdateAntiStarvationDrainsAcceptedLeversAndRefusesLateOnes(t *testing.T) {
	h := newHarness(t)
	var logs lockedBuffer
	h.e.Log = slog.New(slog.NewTextHandler(&logs, nil))
	h.e.OwnUpdateMaxDefer = 80 * time.Millisecond
	h.e.ObserveEvery = 5 * time.Millisecond // rapid ticker must never starve own-service update

	h.setupSelfLive("qits-stream", "qits-lever", "qits-retire", "qits-rb", "qits-other")
	retireResID := h.seedResourceForRetire("qits-retire")
	// Seed rollback history for qits-rb (served 0.9.0 previously, currently serving 1.0.0).
	h.seedDeployment(depSeed{app: "qits-rb", status: "DECOMMISSIONED", version: "0.9.0", container: "dev-qits-rb"})
	h.spec("0.9.0", plain)

	// Slow down non-self updates slightly so the continuous stream keeps the worker busy past 80ms.
	h.docker.Mu.Lock()
	h.docker.Outcome = func(image string) (string, string) {
		if strings.Contains(image, selfApp) {
			return "updating", ""
		}
		return "completed", ""
	}
	h.docker.Mu.Unlock()
	h.docker.SetScript(func(args []string) (swarmRes, bool) {
		if len(args) > 1 && args[0] == "service" && args[1] == "update" && args[len(args)-1] != selfSvc {
			time.Sleep(15 * time.Millisecond)
		}
		return swarmRes{}, false
	})

	// Seed a held request to approve once draining starts.
	h.spec("5.0.0", plain)
	h.e.processRelease(h.ctx, h.input(rel{app: "qits-held", version: "5.0.0", hold: true}))
	heldReq := h.requests("qits-held")[0]

	stop := h.works()
	h.takeRelease(selfApp, vNew)

	// Continuously feed both persisted releases and unpersisted Restart levers until selfApp starts.
	var (
		acceptedRestarts atomic.Int32
		refusedRestarts  atomic.Int32
		stopFeed         = make(chan struct{})
		feedDone         sync.WaitGroup
	)
	feedDone.Add(1)
	go func() {
		defer feedDone.Done()
		for i := 1; ; i++ {
			select {
			case <-stopFeed:
				return
			default:
			}
			ver := fmt.Sprintf("2.0.%d", i)
			h.spec(ver, plain)
			_ = h.e.Ask(h.ctx, h.input(rel{app: "qits-stream", version: ver}))
			if _, err := h.e.Restart(h.ctx, h.appID("qits-lever"), "bob"); err == nil {
				acceptedRestarts.Add(1)
			} else if statusOf(t, err) == http.StatusServiceUnavailable {
				refusedRestarts.Add(1)
			}
			time.Sleep(8 * time.Millisecond)
		}
	}()

	// Despite the continuous stream and 5ms ObserveEvery ticker, OwnUpdateMaxDefer must cap deferral
	// and selfApp must start promptly.
	h.begins(selfApp, 1)
	close(stopFeed)
	feedDone.Wait()

	// Verify the INFO log explaining that deferral stopped was emitted.
	mustContain(t, logs.String(), "no longer letting new work ahead of its own update")

	// While selfApp is running / in awaitReplacement, all 6 unpersisted levers must get 503 with zero side effects.
	h.assertAllSixLeversRefused503("qits-retire", retireResID, "qits-rb", "qits-other")

	// Persisted SoftwareReleased and ApproveRequest MUST still succeed and persist safely in DB,
	// without running ahead of selfApp!
	h.spec("9.0.0", plain)
	if err := h.e.Ask(h.ctx, h.input(rel{app: "qits-late", version: "9.0.0"})); err != nil {
		t.Fatalf("persisted Ask during drain failed: %v", err)
	}
	approved, err := h.e.ApproveRequest(h.ctx, heldReq.ID, "alice")
	if err != nil {
		t.Fatalf("persisted ApproveRequest during drain failed: %v", err)
	}
	if approved.Deployment == nil || approved.Deployment.Status != "QUEUED" {
		t.Fatalf("approved deployment during drain: %+v", approved.Deployment)
	}
	h.staysBack("qits-late", 0)
	h.staysBack("qits-held", 0)

	// Verify the late Ask is safely persisted in pd_owed_release as unsettled.
	var owedCount int
	if err := h.pool.QueryRow(h.ctx, `SELECT count(*) FROM pd_owed_release WHERE application_name = 'qits-late' AND version = '9.0.0' AND settled_at IS NULL`).Scan(&owedCount); err != nil || owedCount != 1 {
		t.Fatalf("persisted late Ask in pd_owed_release = %d, err %v", owedCount, err)
	}
	// Verify EVERY accepted Restart lever executed on the worker (zero lost levers!).
	restartsExecuted := 0
	for _, call := range h.docker.CallsLike("service", "update") {
		if call[len(call)-1] == "dev-qits-lever" {
			restartsExecuted++
		}
	}
	if got, want := restartsExecuted, int(acceptedRestarts.Load()); got != want {
		t.Fatalf("accepted Restart levers executed = %d, accepted = %d (lost %d)", got, want, want-got)
	}
	if refusedRestarts.Load() == 0 {
		// Feed stopped right after selfApp began; assertAllSixLeversRefused503 already verified 503s.
		t.Logf("accepted restarts before drain: %d", acceptedRestarts.Load())
	}

	stop()
}

func TestOwnUpdateRollbackClearsDrainAndResumesLeversAndPostOwnWork(t *testing.T) {
	h := newHarness(t)
	h.setupSelfLive("qits-a", "qits-retire", "qits-rb", "qits-after")
	retireResID := h.seedResourceForRetire("qits-retire")
	h.seedDeployment(depSeed{app: "qits-rb", status: "DECOMMISSIONED", version: "0.9.0", container: "dev-qits-rb"})
	h.spec("0.9.0", plain)
	h.spec("2.0.0", plain)

	h.docker.Mu.Lock()
	h.docker.Outcome = func(image string) (string, string) {
		if strings.Contains(image, selfApp) {
			return "updating", ""
		}
		return "completed", ""
	}
	h.docker.Mu.Unlock()

	stop := h.works()
	h.takeRelease(selfApp, vNew)
	h.begins(selfApp, 1)

	// While waiting in awaitReplacement, all 6 levers are refused with 503.
	h.assertAllSixLeversRefused503("qits-retire", retireResID, "qits-rb", "qits-a")

	// Queue a persisted deployment while draining; it must wait until selfApp resolves.
	h.takeRelease("qits-after", "2.0.0")
	h.staysBack("qits-after", 0)

	// Now swarm rolls back the new deployer; this process stays alive.
	h.docker.End(selfSvc, "rollback_completed", "new deployer never went healthy")
	h.becomes(selfApp, vNew+" ROLLED_BACK")

	// The persisted release queued during drain now deploys to ACTIVE.
	h.becomes("qits-after", "2.0.0 ACTIVE")

	// And unpersisted levers are accepted again!
	if _, err := h.e.Restart(h.ctx, h.appID("qits-a"), "alice"); err != nil {
		t.Fatalf("Restart after rollback failed: %v", err)
	}
	waitFor(t, func() bool {
		return strings.Contains(deref(h.deployments("qits-a")[0].Detail), "[restarted by alice")
	})
	stop()
}

func TestAllSixLeversRefusedWith503DuringMakeWayAwaitReplacementAndAfterStop(t *testing.T) {
	t.Run("during makeWay after OwnUpdateMaxDefer expires", func(t *testing.T) {
		h := newHarness(t)
		h.e.OwnUpdateMaxDefer = 50 * time.Millisecond
		h.setupSelfLive("qits-watched", "qits-retire", "qits-rb", "qits-other")
		retireResID := h.seedResourceForRetire("qits-retire")
		h.seedDeployment(depSeed{app: "qits-rb", status: "DECOMMISSIONED", version: "0.9.0", container: "dev-qits-rb"})
		h.spec("0.9.0", plain)
		h.spec("2.0.0", plain)

		// Leave every update in "updating" so qits-watched stays in e.watches while makeWay waits.
		h.docker.Mu.Lock()
		h.docker.Outcome = func(string) (string, string) { return "updating", "" }
		h.docker.Healthy = func(string) bool { return true }
		h.docker.Mu.Unlock()

		stop := h.works()
		h.takeRelease("qits-watched", "2.0.0")
		h.begins("qits-watched", 1)

		// Send selfApp; it defers behind the active watch until OwnUpdateMaxDefer (50ms) expires,
		// then enters ownDraining and blocks in makeWay waiting for qits-watched.
		h.takeRelease(selfApp, vNew)
		waitFor(t, func() bool {
			h.e.ownMu.Lock()
			draining := h.e.ownDraining
			h.e.ownMu.Unlock()
			return draining
		})
		// selfApp has NOT touched docker yet (still blocked in makeWay waiting for qits-watched).
		if got := h.updates(selfApp); got != 0 {
			t.Fatalf("selfApp applied %d times while watched deployment still open", got)
		}
		h.assertAllSixLeversRefused503("qits-retire", retireResID, "qits-rb", "qits-other")

		// Release the watched deployment; selfApp now proceeds to Driver.Apply and awaitReplacement.
		h.docker.End("dev-qits-watched", "completed", "")
		h.begins(selfApp, 1)
		h.assertAllSixLeversRefused503("qits-retire", retireResID, "qits-rb", "qits-other")
		stop()
	})

	t.Run("after Engine.Run context cancels on SIGTERM", func(t *testing.T) {
		h := newHarness(t)
		h.setupSelfLive("qits-retire", "qits-rb", "qits-other")
		retireResID := h.seedResourceForRetire("qits-retire")
		h.seedDeployment(depSeed{app: "qits-rb", status: "DECOMMISSIONED", version: "0.9.0", container: "dev-qits-rb"})
		h.spec("0.9.0", plain)

		stop := h.works()
		// Wait until startup sweep finishes, then simulate SIGTERM.
		ready := make(chan struct{})
		h.e.Enqueue(func(context.Context) { close(ready) })
		<-ready
		stop()

		// Every single unpersisted lever must get 503 (never 202/200) and enqueue nothing.
		beforeQueued := len(h.e.workCh)
		h.assertAllSixLeversRefused503("qits-retire", retireResID, "qits-rb", "qits-other")
		if got := len(h.e.workCh); got != beforeQueued {
			t.Fatalf("stopped engine queued %d item(s)", got-beforeQueued)
		}
	})
}
