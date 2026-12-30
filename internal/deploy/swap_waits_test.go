package deploy

// qits-5967: what a rename that is being undone may wait for, and what it does not wait for without end.

import (
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

// hasFailed records a failure for the deployment in charge.
func (h *renameHarness) hasFailed(d store.PdDeployment) {
	h.t.Helper()
	status := "FAILED"
	if err := h.q.FailRenameSwap(h.ctx, store.FailRenameSwapParams{DeploymentID: d.ID, FailedStatus: &status, FailedDetail: recorded, FailedEvent: recorded}); err != nil {
		h.t.Fatal(err)
	}
}

var aCertificate = jsonReply(http.StatusOK, map[string]any{"serial": "0A:0B", "names": []string{"*.qits.wohlben.eu"}, "chain": "CERT", "key": "KEY"})

// The service that is renamed is the one that hands out the certificates, so nobody is left to ask once it is stopped.
func TestARenameOfTheCertificatesServiceIsUndone(t *testing.T) {
	for name, c := range map[string]struct {
		known   string // the name that the deployer knows it by
		restart bool
	}{
		"by its new name, after a restart":     {newApp, true},
		"by its new name, with a second try":   {newApp, false},
		"by its old name still, and a restart": {oldApp, true},
		"by its old name still, a second try":  {oldApp, false},
	} {
		t.Run(name, func(t *testing.T) {
			h := newRenameHarness(t)
			h.e.Certs.CertificatesApp = c.known
			h.certSrv.handle(func(w http.ResponseWriter, r *http.Request) {
				if h.docker.Service(oldSvc) == nil {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				aCertificate(w, r)
			})
			h.docker.Put("dev-other", &fakeSvc{Tasks: "Running", Labels: map[string]string{domain.LabelCertificateSerial: "01"}}) // so there is one to lose
			pred := h.deployPredecessor(idpOnly)
			h.docker.ResetCalls()
			h.events.reset()
			h.failConvergence(newSvc, nil)
			h.spec(newVer, "application: "+newApp+"\nrenamed_from: "+oldApp+"\ntls: wildcard\n"+swapFirst)
			h.e.queueRelease(h.input(rel{app: newApp, version: newVer}))
			if c.restart {
				h.stopAt(createOf(newSvc))
				h.restarted()
			} else {
				h.docker.SetScript(func(a []string) (swarmRes, bool) {
					if isCall("service", "rm", oldSvc)(a) {
						go h.nodes.Set(func() { h.nodes.Down = true })
						time.Sleep(20 * time.Millisecond)
					}
					return swarmRes{}, false
				})
				h.drain()
				h.docker.SetScript(nil)
				h.isNow(newApp, newVer+" QUEUED")
				h.nodes.Set(func() { h.nodes.Down = false })
				h.driver.NodesAnswer(h.ctx)
			}
			h.goOn()
			h.wantUndone(pred)
		})
	}
}

// A certificate that is refused is asked for again for a while, and not for ever.
func TestARefusedCertificateEndsARestore(t *testing.T) {
	h := newRenameHarness(t)
	h.certSrv.handle(aCertificate)
	h.docker.Put("dev-other", &fakeSvc{Tasks: "Running", Labels: map[string]string{domain.LabelCertificateSerial: "01"}})
	h.deployPredecessor(idpOnly)
	h.docker.ResetCalls()
	h.events.reset()
	h.failConvergence(newSvc, nil)
	h.spec(newVer, "application: "+newApp+"\nrenamed_from: "+oldApp+"\ntls: wildcard\n"+swapFirst)
	h.e.queueRelease(h.input(rel{app: newApp, version: newVer}))
	d := h.stopAt(createOf(newSvc))
	h.certSrv.handle(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) })
	h.restarted()
	h.goOn()
	h.isNow(newApp, newVer+" STARTING")

	// One that says nothing refuses nothing, however long, and resets the refusal clock.
	h.e.certRefusedAt.Store(d.ID, time.Now().Add(-(RedeployRetryDeadline + time.Minute)))
	h.certSrv.handle(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusBadGateway) })
	h.goOn()
	h.isNow(newApp, newVer+" STARTING")

	// A fresh refusal starts a new deadline; once it passes, the restore ends.
	h.certSrv.handle(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) })
	h.goOn()
	h.isNow(newApp, newVer+" STARTING")

	h.e.certRefusedAt.Store(d.ID, time.Now().Add(-(RedeployRetryDeadline + time.Minute)))
	h.goOn()
	h.isNow(newApp, newVer+" FAILED")
	detail := deref(h.deployment(d.ID).Detail)
	mustContain(t, detail, oldApp+" is NOT serving: ")
	mustContain(t, detail, "answered 403")
	mustContain(t, detail, "the task never went healthy")
	if h.count(createOf(oldSvc)) != 0 || len(h.openSwaps()) != 0 || len(h.told("DeploymentFailed")) != 1 {
		t.Errorf("made %d times, open %+v", h.count(createOf(oldSvc)), h.openSwaps())
	}
}

// Every other deployment waits behind the worker, so a result that does not come is waited for once.
func TestARestoreWithoutAResultHoldsTheWorkerOnce(t *testing.T) {
	h := newRenameHarness(t)
	pred := h.beginSwap(true)
	d := h.stopAt(isCall("service", "rm", oldSvc))
	h.hasFailed(d)
	h.oldAt(pred.ID, "updating")
	h.newProcess()
	h.driver.Cfg.HealthTimeout = time.Second
	begun := time.Now()
	h.e.SweepInFlight(h.ctx)
	if whole := time.Since(begun); whole < 2*time.Second {
		t.Fatalf("the first wait took %s", whole)
	}
	begun = time.Now()
	for range 4 {
		h.e.RetryRedeploys(h.ctx)
	}
	if held := time.Since(begun); held > 2*time.Second {
		t.Errorf("four passes held the worker for %s", held)
	}
	h.isNow(newApp, newVer+" STARTING")
	h.nodes.Finish(h.nodes.ID(oldSvc), nodescontrol.OutcomeHealthy)
	h.e.RetryRedeploys(h.ctx)
	h.isNow(newApp, newVer+" FAILED")
	mustContain(t, deref(h.deployment(d.ID).Detail), oldApp+" was put back already, from its last ACTIVE deployment")
}

func TestASuccessorWithoutAResultHoldsTheWorkerOnce(t *testing.T) {
	h := newRenameHarness(t)
	h.beginSwap(true)
	d := h.stopAt(createOf(newSvc))
	h.nodes.Finish(h.nodes.ID(newSvc), nodescontrol.OutcomePending)
	h.newProcess()
	h.sql("UPDATE pd_deployment_request SET deployment_id = NULL, application_name = 'x' WHERE deployment_id = $1", d.ID) // so it is not held QUEUED
	d.ContainerName = new(newSvc)
	a := h.e.rowSpec(h.ctx, d)
	begun := time.Now()
	h.e.settleAdopted(h.ctx, a, swarm.ConvergeResult{Status: swarm.ConvergeUnknown}) // after the first wait
	h.e.flushSettlements(h.ctx)
	if held := time.Since(begun); held > 10*time.Second {
		t.Errorf("the worker was held for %s", held)
	}
	h.isNow(newApp, newVer+" STARTING")
	h.nodes.Finish(h.nodes.ID(newSvc), nodescontrol.OutcomeHealthy)
	h.goOn()
	h.wantSwapped()
}

// nodes-control had it healthy, and its service stays gone past the grace window before the next process looks.
func TestASuccessorThatWasHealthyAndIsGoneIsUndone(t *testing.T) {
	h := newRenameHarness(t)
	pred := h.beginSwap(true)
	d := h.stopAt(createOf(newSvc))
	h.docker.Mu.Lock()
	delete(h.docker.Services, newSvc)
	h.docker.Mu.Unlock()
	h.newProcess()
	h.e.AdoptedGoneGrace = 10 * time.Millisecond
	h.driver.Cfg.HealthTimeout = time.Millisecond
	h.driver.FinishMoves(h.ctx)
	h.e.SweepInFlight(h.ctx)
	h.drain()
	// First observation starts the grace window without undoing immediately.
	h.isNow(newApp, newVer+" STARTING")
	if h.count(createOf(oldSvc)) != 0 {
		t.Fatalf("predecessor restored too early")
	}
	time.Sleep(15 * time.Millisecond)
	h.goOn()
	h.wantUndone(pred)
	mustContain(t, deref(h.deployment(d.ID).Detail), "["+newSvc+" was healthy, and is gone since]")
}

// A single transient "gone" observation does not undo a healthy adopted successor.
func TestATransientGoneBlipDoesNotUndoAHealthySuccessor(t *testing.T) {
	h := newRenameHarness(t)
	h.beginSwap(true)
	h.stopAt(createOf(newSvc))
	h.docker.Mu.Lock()
	svc := h.docker.Services[newSvc]
	h.docker.SaidAt = time.Now().Add(-2 * time.Minute)
	h.docker.Mu.Unlock()
	h.restarted()
	h.e.RetryRedeploys(h.ctx)
	h.isNow(newApp, newVer+" STARTING")

	// Gone for one look within the grace window: must stay STARTING and not restore predecessor.
	h.docker.Mu.Lock()
	h.docker.SaidAt = time.Time{}
	delete(h.docker.Services, newSvc)
	h.docker.Mu.Unlock()
	h.e.RetryRedeploys(h.ctx)
	h.isNow(newApp, newVer+" STARTING")
	if h.count(createOf(oldSvc)) != 0 || len(h.openSwaps()) != 1 {
		t.Fatalf("undone on a single blip: old creates=%d swaps=%d", h.count(createOf(oldSvc)), len(h.openSwaps()))
	}

	// Service returns (recreated by nodes-control): settles ACTIVE and completes the rename.
	h.docker.Mu.Lock()
	h.docker.Services[newSvc] = svc
	h.docker.Mu.Unlock()
	h.goOn()
	h.wantSwapped()
}

// Swarm or nodes-control silence is never treated as "gone", even past the grace window.
func TestSilenceIsNotGoneForAnAdoptedSuccessor(t *testing.T) {
	h := newRenameHarness(t)
	h.beginSwap(true)
	h.stopAt(createOf(newSvc))
	h.docker.Mu.Lock()
	h.docker.SaidAt = time.Now().Add(-2 * time.Minute)
	h.docker.Mu.Unlock()
	h.newProcess()
	h.e.AdoptedGoneGrace = 10 * time.Millisecond
	h.driver.Cfg.HealthTimeout = time.Millisecond
	h.driver.FinishMoves(h.ctx)
	h.e.SweepInFlight(h.ctx)
	h.drain()
	for range 3 {
		time.Sleep(10 * time.Millisecond)
		h.goOn()
	}
	h.isNow(newApp, newVer+" STARTING")

	h.docker.Mu.Lock()
	h.docker.SaidAt = time.Time{}
	h.docker.Mu.Unlock()
	h.nodes.Set(func() { h.nodes.Down = true })
	for range 3 {
		time.Sleep(10 * time.Millisecond)
		h.goOn()
	}
	h.isNow(newApp, newVer+" STARTING")

	h.nodes.Set(func() { h.nodes.Down = false })
	h.driver.NodesAnswer(h.ctx)
	h.goOn()
	h.wantSwapped()
}

// What it runs is something else: nothing is undone, and somebody is told.
func TestASuccessorThatWasHealthyAndRunsSomethingElseIsToldOf(t *testing.T) {
	h := newRenameHarness(t)
	h.beginSwap(true)
	h.stopAt(createOf(newSvc))
	label := func(id string) {
		h.docker.Mu.Lock()
		defer h.docker.Mu.Unlock()
		h.docker.Services[newSvc].DeploymentID = id
	}
	d := h.deployments(newApp)[0]
	label("another")
	h.restarted()
	h.goOn()
	h.isNow(newApp, newVer+" STARTING")
	if h.nodesWaits() != 1 || h.count(createOf(oldSvc)) != 0 || h.docker.Service(newSvc) == nil {
		t.Errorf("%d waits, the predecessor made %d times", h.nodesWaits(), h.count(createOf(oldSvc)))
	}
	label(d.ID)
	h.goOn()
	h.wantSwapped()
}

// The memory of the successor may still count in the moment that it is gone.
func TestARestoreWaitsForRoom(t *testing.T) {
	h := newRenameHarness(t)
	pred := h.beginSwap(false)
	h.docker.SetScript(func(a []string) (swarmRes, bool) {
		if isCall("service", "rm", newSvc)(a) {
			h.nodes.Full = true // while the call is served
		}
		return swarmRes{}, false
	})
	h.drain()
	h.goOn()
	h.isNow(newApp, newVer+" STARTING")
	if h.nodesWaits() != 1 {
		t.Errorf("nobody will be told")
	}
	h.restarted()
	h.isNow(newApp, newVer+" STARTING")
	h.nodes.Set(func() { h.nodes.Full = false })
	h.goOn()
	h.wantUndone(pred)
}

func TestARestoreRunsTheImageOfThePredecessor(t *testing.T) {
	for name, c := range map[string]struct {
		old, new string
		unstored bool // the predecessor was deployed before definitions were stored
		want     string
	}{
		"both name it":                        {"image: other\n", "image: other\n", false, "other"},
		"the successor has another one":       {"image: other\n", "image: next\n", false, "other"},
		"only the successor names one":        {"", "image: next\n", false, oldApp},
		"what the predecessor had is unknown": {"image: other\n", "image: other\n", true, "other"},
		"unknown, and nobody names one":       {"", "", true, oldApp},
	} {
		t.Run(name, func(t *testing.T) {
			h := newRenameHarness(t)
			pred := h.deployPredecessor(c.old + idpOnly)
			was := h.docker.Service(oldSvc).Image
			h.docker.ResetCalls()
			h.docker.Outcome = func(image string) (string, string) {
				if strings.HasSuffix(image, ":"+newVer) {
					return "paused", "never healthy"
				}
				return "completed", ""
			}
			if c.unstored {
				h.sql("DELETE FROM pd_prepared_spec WHERE deployment_id = $1", pred.ID)
			}
			h.spec(newVer, "application: "+newApp+"\nrenamed_from: "+oldApp+"\n"+c.new+swapFirst)
			h.announce(rel{app: newApp, version: newVer})
			h.isNow(newApp, newVer+" FAILED")
			if now := h.docker.Service(oldSvc); now == nil || now.Image != was || !strings.Contains(was, "/"+c.want+":"+oldVer) {
				t.Errorf("ran %s, and then %+v", was, now)
			}
		})
	}
}

// The observation has set the row to GONE, which ends what else is stored of a deployment.
func TestTheDefinitionOfAStoppedPredecessorIsKept(t *testing.T) {
	h := newRenameHarness(t)
	pred := h.beginSwap(true)
	d := h.stopAt(isCall("service", "rm", oldSvc))
	h.sql("UPDATE pd_deployment SET status = 'GONE' WHERE id = $1", pred.ID)
	h.e.dropOldSpecs(h.ctx)
	if h.e.storedSpec(h.ctx, pred.ID) == nil || h.e.storedSpec(h.ctx, d.ID) == nil {
		t.Error("a definition that the restore needs is gone")
	}
	if err := h.q.DropRenameSwap(h.ctx, d.ID); err != nil {
		t.Fatal(err)
	}
	h.e.dropOldSpecs(h.ctx)
	if h.e.storedSpec(h.ctx, pred.ID) != nil {
		t.Error("it is kept for ever")
	}
}

// The cutover could not be stored, and waits for a later deployment that is under way: until then it stays on record.
func TestACutoverThatWaitsKeepsTheRecord(t *testing.T) {
	h := newRenameHarness(t)
	h.beginSwap(true)
	f := &faultyTables{at: -1}
	h.breakTables(f)
	down := func(is bool) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.down = is
	}
	h.docker.SetScript(func(a []string) (swarmRes, bool) {
		if createOf(newSvc)(a) {
			down(true)
		}
		return swarmRes{}, false
	})
	h.drain()
	h.docker.SetScript(nil)
	down(false)
	first := h.deployments(newApp)[0]
	h.isNow(newApp, newVer+" STARTING")
	if !h.e.atWorkOn(first.ID) {
		t.Fatal("set up wrongly: nothing waits")
	}
	later := h.seedDeployment(depSeed{app: newApp, version: "2.0.1", status: "STARTING"})
	h.e.flushSettlements(h.ctx)
	if d := h.deployment(first.ID); d.Status != "STARTING" || len(h.openSwaps()) != 1 {
		t.Fatalf("%s, open %+v", d.Status, h.openSwaps())
	}
	h.sql("UPDATE pd_deployment SET status = 'FAILED' WHERE id = $1", later.ID)
	h.e.flushSettlements(h.ctx)
	if d := h.deployment(first.ID); d.Status != "ACTIVE" || len(h.openSwaps()) != 0 {
		t.Fatalf("%s, open %+v", d.Status, h.openSwaps())
	}
}

// The two cannot run at once, so a release of the predecessor waits until the rename is settled.
func TestAReleaseOfThePredecessorWaitsForTheRename(t *testing.T) {
	const next = "1.1.0"
	begin := func(t *testing.T, healthy bool) (h *renameHarness, d store.PdDeployment) {
		h = newRenameHarness(t)
		h.beginSwap(healthy)
		d = h.stopAt(createOf(newSvc))
		if healthy {
			h.newProcess()
		} else {
			h.docker.SetScript(func(a []string) (swarmRes, bool) { return failRes("not now"), isCall("service", "rm", newSvc)(a) })
			h.restarted()
		}
		h.spec(next, swapFirst)
		h.announce(rel{app: oldApp, version: next})
		h.isNow(oldApp, next+" QUEUED")
		mustContain(t, deref(h.deployments(oldApp)[0].Detail), "[waiting for the rename to "+newApp+" by the deployment "+d.ID)
		if h.docker.Service(oldSvc) != nil || h.docker.Service(newSvc) == nil {
			t.Fatal("both run")
		}
		return h, d
	}
	t.Run("which fails", func(t *testing.T) {
		h, d := begin(t, false)
		h.docker.SetScript(nil)
		h.goOn()
		mustContain(t, deref(h.deployment(d.ID).Detail), oldApp+" was restored from its last ACTIVE deployment")
		h.isNow(oldApp, next+" ACTIVE")
		if h.docker.Service(newSvc) != nil || len(h.openSwaps()) != 0 {
			t.Error("the successor is still there")
		}
	})
	t.Run("which goes live", func(t *testing.T) {
		h, _ := begin(t, true)
		h.e.SweepInFlight(h.ctx)
		h.observed()
		h.isNow(newApp, newVer+" ACTIVE")
		h.isNow(oldApp, next+" DECOMMISSIONED")
		if h.docker.Service(oldSvc) != nil || h.count(createOf(oldSvc)) != 0 {
			t.Error("the predecessor runs again")
		}
	})
}

// The watch of the deployer's own update holds nothing, and what is undone may take its time.
func TestTheOwnUpdateIsWatchedBeforeARenameIsUndone(t *testing.T) {
	h := newRenameHarness(t)
	h.beginSwap(true)
	d := h.stopAt(isCall("service", "rm", oldSvc))
	h.hasFailed(d)
	h.newProcess()
	h.driver.FinishMoves(h.ctx)
	own := h.seedDeployment(depSeed{app: "qits-deployments-goservice", version: "9.0.0", status: "STARTING"})
	own.ContainerName = new("dev-qits-deployments-goservice")
	a := h.e.rowSpec(h.ctx, own)
	a.own = true
	watched := -1
	h.docker.SetScript(func(a []string) (swarmRes, bool) {
		if createOf(oldSvc)(a) {
			watched = len(h.e.watches) // the worker waits for this call
		}
		return swarmRes{}, false
	})
	h.e.resume(h.ctx, leftRows{failed: []failedDeployment{{row: d}}, adopted: []adoptedRow{a}})
	if watched != 1 {
		t.Errorf("%d watches when the predecessor was put back", watched)
	}
	if !slices.ContainsFunc(h.e.watches, func(w *watch) bool { return w.app == own.ApplicationName }) {
		t.Error("the own update is not watched")
	}
}

// A single certificate 500 long after the swap was opened does not immediately end the restore.
func TestALateCertificateRefusalDoesNotImmediatelyEndARestore(t *testing.T) {
	h := newRenameHarness(t)
	h.certSrv.handle(aCertificate)
	h.docker.Put("dev-other", &fakeSvc{Tasks: "Running", Labels: map[string]string{domain.LabelCertificateSerial: "01"}})
	pred := h.deployPredecessor(idpOnly)
	h.docker.ResetCalls()
	h.events.reset()
	h.spec(newVer, "application: "+newApp+"\nrenamed_from: "+oldApp+"\ntls: wildcard\n"+swapFirst)
	h.e.queueRelease(h.input(rel{app: newApp, version: newVer}))
	d := h.stopAt(isCall("service", "rm", oldSvc))
	h.sql("UPDATE pd_rename_swap SET opened_at = opened_at - interval '30 minutes'")
	h.newProcess()
	h.e.started = time.Now().Add(-40 * time.Minute)
	h.hasFailed(d)
	n := 0
	h.certSrv.handle(func(w http.ResponseWriter, r *http.Request) {
		if n++; n == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		aCertificate(w, r)
	})
	h.driver.FinishMoves(h.ctx)
	h.e.SweepInFlight(h.ctx)
	// First refusal is within RedeployRetryDeadline from first refusal, so it stays STARTING.
	h.isNow(newApp, newVer+" STARTING")
	// Next pass succeeds and restores the predecessor with the certificate serial label.
	h.goOn()
	h.wantUndone(pred)
	if got := h.docker.Service(oldSvc).Labels[domain.LabelCertificateSerial]; got != "0A:0B" {
		t.Errorf("restored predecessor certificate serial = %q, want 0A:0B", got)
	}
}

// Retiring a predecessor whose restore is stuck on no-space succeeds even when a newer release is QUEUED behind the swap.
func TestRetirePredecessorWhileReleaseWaitsOnOpenSwap(t *testing.T) {
	h := newRenameHarness(t)
	h.beginSwap(false)
	h.docker.SetScript(func(a []string) (swarmRes, bool) {
		if isCall("service", "rm", newSvc)(a) {
			h.nodes.Full = true
		}
		return swarmRes{}, false
	})
	h.drain()
	h.docker.SetScript(nil)
	h.goOn()
	h.isNow(newApp, newVer+" STARTING")

	// Queue a newer release of the predecessor while the swap is open.
	h.spec("1.1.0", swapFirst)
	h.announce(rel{app: oldApp, version: "1.1.0"})
	h.isNow(oldApp, "1.1.0 QUEUED")

	keep := true
	d := h.deployments(oldApp)[0]
	key := domain.ApplicationKeyOf(d.EnvironmentID, oldApp)
	if _, err := h.e.Retire(h.ctx, key, &keep, "operator"); err != nil {
		t.Fatalf("Retire while release waits on swap: %v", err)
	}
	h.drain()
	h.goOn()

	if len(h.openSwaps()) != 0 {
		t.Fatalf("swap still open after Retire: %+v", h.openSwaps())
	}
	h.isNow(newApp, newVer+" FAILED")
	mustContain(t, deref(h.deployments(newApp)[0].Detail), "was retired meanwhile")
	for _, r := range h.deployments(oldApp) {
		if r.Status != "DECOMMISSIONED" {
			t.Errorf("predecessor row %s (%s) = %s, want DECOMMISSIONED", r.ID, deref(r.Version), r.Status)
		}
	}
	if h.docker.Service(oldSvc) != nil {
		t.Errorf("predecessor service should not run after Retire")
	}

	// Unrelated applications are not held up.
	h.nodes.Set(func() { h.nodes.Full = false })
	h.spec("1.0.0", idpOnly)
	h.announce(rel{app: "qits-plain", version: "1.0.0"})
	h.isNow("qits-plain", "1.0.0 ACTIVE")
}

// Leftover/orphan pd_rename_swap records settle and drop cleanly, unblocking releases of the predecessor.
func TestOrphanRenameSwapsSettleCleanly(t *testing.T) {
	const next = "1.1.0"
	for name, state := range map[string]func(h *renameHarness, d store.PdDeployment){
		"settled ACTIVE by the version before": func(h *renameHarness, d store.PdDeployment) {
			h.sql("UPDATE pd_deployment SET status='ACTIVE' WHERE id=$1", d.ID)
		},
		"settled FAILED by the version before": func(h *renameHarness, d store.PdDeployment) {
			h.sql("UPDATE pd_deployment SET status='FAILED' WHERE id=$1", d.ID)
		},
		"superseded": func(h *renameHarness, d store.PdDeployment) {
			h.sql("UPDATE pd_deployment SET status='SUPERSEDED' WHERE id=$1", d.ID)
		},
		"its row is gone": func(h *renameHarness, d store.PdDeployment) {
			h.sql("UPDATE pd_rename_swap SET deployment_id='nobody' WHERE deployment_id=$1", d.ID)
			h.sql("UPDATE pd_deployment SET status='FAILED' WHERE id=$1", d.ID)
		},
		"its row and predecessor spec are gone": func(h *renameHarness, d store.PdDeployment) {
			h.sql("UPDATE pd_rename_swap SET deployment_id='nobody' WHERE deployment_id=$1", d.ID)
			h.sql("UPDATE pd_deployment SET status='FAILED' WHERE id=$1", d.ID)
			h.sql("DELETE FROM pd_prepared_spec")
			h.sql("UPDATE pd_deployment SET version=NULL WHERE application_name=$1", oldApp)
		},
		"the predecessor is GONE": func(h *renameHarness, d store.PdDeployment) {
			h.sql("UPDATE pd_deployment SET status='GONE' WHERE application_name=$1", oldApp)
		},
	} {
		for _, healthy := range []bool{true, false} {
			sub := name + "/unhealthy"
			if healthy {
				sub = name + "/healthy"
			}
			t.Run(sub, func(t *testing.T) {
				h := newRenameHarness(t)
				h.beginSwap(healthy)
				d := h.stopAt(createOf(newSvc))
				state(h, d)
				h.newProcess()
				h.driver.Cfg.HealthTimeout = time.Millisecond
				h.driver.FinishMoves(h.ctx)
				h.spec(next, swapFirst)
				h.announce(rel{app: oldApp, version: next})
				h.e.SweepInFlight(h.ctx)
				for range 4 {
					h.goOn()
				}
				if len(h.openSwaps()) != 0 {
					t.Errorf("swap left open: %+v", h.openSwaps())
				}
				for _, r := range h.deployments(oldApp) {
					if inFlight(r) {
						t.Errorf("predecessor row %s (%s) still %s", r.ID, deref(r.Version), r.Status)
					}
				}
			})
		}
	}
}
