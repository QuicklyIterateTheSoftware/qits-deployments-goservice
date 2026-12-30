package deploy

// qits-5967: what a deployer does that was stopped in the middle of a rename that stops its predecessor first. The cases
// of the two state tests are the lines of the tables on that ticket.

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// stopAt runs the release that beginSwap has queued in a process that is stopped at the first command that matches.
func (h *renameHarness) stopAt(match func([]string) bool) store.PdDeployment {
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
	h.nodes.Set(func() {}) // the fake has ended the request that it had begun
	h.docker.SetScript(nil)
	d := h.deployments(newApp)[0]
	if ctx.Err() == nil || d.Status != "STARTING" || len(h.openSwaps()) != 1 {
		h.t.Fatalf("set up wrongly: %s, %+v", d.Status, h.openSwaps())
	}
	return d
}

// restartedUntil starts the next process, which waits for a result until then is called. Meanwhile it asks for nothing.
func (h *renameHarness) restartedUntil(d store.PdDeployment, then func()) {
	h.t.Helper()
	sent := len(h.nodes.Called())
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.restarted()
	}()
	time.Sleep(200 * time.Millisecond)
	if now := h.deployment(d.ID); now.Status != "STARTING" || len(h.nodes.Called()) != sent {
		h.t.Errorf("%s, and asked for %q", now.Status, h.nodes.Called()[sent:])
	}
	then()
	<-done
}

func updateOf(svc string) func([]string) bool {
	return func(c []string) bool { return isCall("service", "update")(c) && c[len(c)-1] == svc }
}

// beforeSwap has the successor's service there before the rename.
func (h *renameHarness) beforeSwap() {
	h.t.Helper()
	h.spec("1.5.0", "application: "+newApp+"\n"+idpOnly)
	h.announce(rel{app: newApp, version: "1.5.0"})
	if d := h.deployments(newApp)[0]; d.Status != "ACTIVE" {
		h.t.Fatalf("%+v", d)
	}
}

func (h *renameHarness) failNew() {
	h.docker.Mu.Lock()
	defer h.docker.Mu.Unlock()
	h.docker.Outcome = func(image string) (string, string) {
		if strings.HasSuffix(image, newApp+":"+newVer) {
			return "paused", "the task never went healthy"
		}
		return "completed", ""
	}
}

// A. No failure is recorded.
func TestARestartGoesOnWithARenameByWhatNodesControlHas(t *testing.T) {
	gone := isCall("service", "rm", oldSvc)
	type res struct {
		status, detail    string
		oldRuns           bool
		stops, back, made int
	}
	for name, c := range map[string]struct {
		stop  func([]string) bool
		state func(h *renameHarness, d store.PdDeployment)
		wait  bool // it is not settled before then is called
		await bool // the process waits for the result until then is called
		then  func(h *renameHarness)
		want  res
	}{
		"no record, and the predecessor runs: as ever": {gone, func(h *renameHarness, d store.PdDeployment) {
			h.stillRuns(d)
			if err := h.q.DropRenameSwap(h.ctx, d.ID); err != nil {
				h.t.Fatal(err)
			}
		}, false, false, nil, res{status: "ACTIVE", stops: 2, made: 1}},
		"requested, and pending": {createOf(newSvc), func(h *renameHarness, _ store.PdDeployment) {
			id := h.nodes.ID(newSvc)
			h.nodes.Set(func() { h.nodes.Services[id].Results[0].Outcome = nodescontrol.OutcomePending })
		}, false, true, func(h *renameHarness) { h.nodes.Finish(h.nodes.ID(newSvc), nodescontrol.OutcomeHealthy) },
			res{status: "ACTIVE", stops: 1, made: 1}},
		"requested, and healthy": {createOf(newSvc), nil, false, false, nil,
			res{status: "ACTIVE", detail: "[adopted at startup: " + newSvc + " is running this deployment]", stops: 1, made: 1}},
		"requested, and failed": {createOf(newSvc), func(h *renameHarness, _ store.PdDeployment) {
			h.nodes.Finish(h.nodes.ID(newSvc), nodescontrol.OutcomeFailed)
		}, false, false, nil, res{status: "FAILED", detail: "was restored from its last ACTIVE deployment", oldRuns: true, stops: 1, back: 1, made: 1}},
		"requested, and rolled back": {createOf(newSvc), func(h *renameHarness, _ store.PdDeployment) {
			h.nodes.Finish(h.nodes.ID(newSvc), nodescontrol.OutcomeRolledBack)
		}, false, false, nil, res{status: "FAILED", detail: "was restored from its last ACTIVE deployment", oldRuns: true, stops: 1, back: 1, made: 1}},
		"not requested, and the predecessor is gone": {gone, nil, false, false, nil, res{status: "ACTIVE", stops: 1, made: 1}},
		"not requested, and the predecessor is being removed": {gone, func(h *renameHarness, _ store.PdDeployment) {
			h.ending(oldSvc)
		}, true, false, func(h *renameHarness) { h.nodes.End(h.nodes.ID(oldSvc), true) }, res{status: "ACTIVE", stops: 1, made: 1}},
		"not requested, and the predecessor runs": {gone, func(h *renameHarness, d store.PdDeployment) {
			h.stillRuns(d)
		}, false, false, nil, res{status: "ACTIVE", stops: 2, made: 1}},
		"not requested, and the next try is refused, as it is too old": {gone, func(h *renameHarness, d store.PdDeployment) {
			h.sql("UPDATE pd_deployment SET created_at = created_at - interval '2 hours' WHERE id = $1", d.ID)
		}, false, false, nil, res{status: "FAILED", detail: "not deployed again, since it was asked for", oldRuns: true, stops: 1, back: 1}},
		"not requested, and the next try is refused, as the image is missing": {gone, func(h *renameHarness, _ store.PdDeployment) {
			h.docker.SetScript(func(a []string) (swarmRes, bool) { return failRes("no such image"), a[0] == "pull" })
		}, false, false, nil, res{status: "IMAGE_MISSING", detail: "was restored from its last ACTIVE deployment", oldRuns: true, stops: 1, back: 1}},
		"nodes-control is silent": {gone, func(h *renameHarness, _ store.PdDeployment) {
			h.nodes.Set(func() { h.nodes.Down = true })
		}, true, false, func(h *renameHarness) {
			h.nodes.Set(func() { h.nodes.Down = false })
			h.driver.NodesAnswer(h.ctx)
		}, res{status: "ACTIVE", stops: 1, made: 1}},
		"a later deployment is live": {gone, func(h *renameHarness, d store.PdDeployment) {
			h.served(newApp, "3.0.0")
		}, false, false, nil, res{status: "SUPERSEDED", stops: 1}},
	} {
		t.Run(name, func(t *testing.T) {
			h := newRenameHarness(t)
			h.beginSwap(true)
			d := h.stopAt(c.stop)
			if c.state != nil {
				c.state(h, d)
			}
			sent := len(h.nodes.Called())
			if c.await {
				h.restartedUntil(d, func() { c.then(h) })
			} else {
				h.restarted()
			}
			h.goOn()
			if c.wait {
				if now := h.deployment(d.ID); !inFlight(now) || h.count(createOf(oldSvc)) != 0 || len(h.openSwaps()) != 1 {
					t.Fatalf("%s: %s", now.Status, deref(now.Detail))
				}
				for _, call := range h.nodes.Called()[sent:] {
					if call != "DELETE" { // of what is being removed already
						t.Errorf("%s was asked for while it is not known", call)
					}
				}
				h.restarted()
			}
			if c.then != nil && !c.await {
				c.then(h)
			}
			for range 2 { // and once more, when it is over
				h.goOn()
				h.restarted()
			}
			now := h.deployment(d.ID)
			got := res{now.Status, c.want.detail, h.docker.Service(oldSvc) != nil, h.count(gone), h.count(createOf(oldSvc)), h.count(createOf(newSvc))}
			if got != c.want || !strings.Contains(deref(now.Detail), c.want.detail) {
				t.Errorf("%+v, want %+v: %s", got, c.want, deref(now.Detail))
			}
			if len(h.openSwaps()) != 0 {
				t.Errorf("left open: %+v", h.openSwaps())
			}
			if n := len(h.events.named("DeploymentFailed")); now.Status == "ACTIVE" && n != 0 || now.Status == "FAILED" && n != 1 {
				t.Errorf("DeploymentFailed was sent %d times", n)
			}
			if now.Status == "ACTIVE" && (h.deployments(oldApp)[0].Status != "DECOMMISSIONED" || h.inCatalog(oldApp)) {
				t.Errorf("the predecessor is not retired")
			}
		})
	}
}

func (h *renameHarness) sql(query string, args ...any) {
	h.t.Helper()
	if _, err := h.pool.Exec(h.ctx, query, args...); err != nil {
		h.t.Fatal(err)
	}
}

// oldAt has the predecessor's service there under a new id, with its deployment or another one.
func (h *renameHarness) oldAt(deployment, updateState string) (id string) {
	h.docker.Put(oldSvc, &fakeSvc{Image: "x/" + oldApp + ":" + oldVer, DeploymentID: deployment, Tasks: "Running", Replicas: 1, UpdateState: updateState,
		Order: "start-first", Labels: map[string]string{"qits.deployment": deployment}})
	return h.nodes.ID(oldSvc)
}

// stillRuns has the predecessor never stopped.
func (h *renameHarness) stillRuns(d store.PdDeployment) (id string) {
	id = h.oldAt(h.openSwaps()[0].PredecessorDeployment, "completed")
	h.sql("UPDATE pd_rename_swap SET predecessor_nodes_id = $2 WHERE deployment_id = $1", d.ID, id)
	return id
}

// ending has a service there that nodes-control was asked to remove.
func (h *renameHarness) ending(svc string) {
	h.t.Helper()
	id := h.nodes.ID(svc)
	if svc == oldSvc && id == "" {
		id = h.stillRuns(h.deployments(newApp)[0])
	}
	home := h.driver.Nodes.Homes.Of(svc)
	home.State, home.ID, home.Service = homes.Removing, id, svc
	if err := h.driver.Nodes.Homes.Set(h.ctx, home); err != nil {
		h.t.Fatal(err)
	}
	h.nodes.Set(func() { h.nodes.Stuck = true })
	h.nodes.End(id, false)
}

const recorded = "[why it failed]"

// B. A failure is recorded: whatever is there, the release is never deployed again.
func TestARestartUndoesARenameThatHasFailed(t *testing.T) {
	predID := func(h *renameHarness) string { return h.openSwaps()[0].PredecessorDeployment }
	restored, already := oldApp+" was restored from its last ACTIVE deployment ", oldApp+" was put back already, from its last ACTIVE deployment "
	type want struct {
		says     string
		oldRuns  bool
		newRuns  bool
		removed  int // the successor
		requests int // for the predecessor
	}
	for name, c := range map[string]struct {
		there bool // the successor, before the swap
		at    func([]string) bool
		state func(h *renameHarness, d store.PdDeployment)
		wait  bool
		await bool // the process waits for the result until then is called
		then  func(h *renameHarness)
		want  want
	}{
		// First the successor.
		"the successor was there before": {there: true, at: updateOf(newSvc), want: want{says: restored, oldRuns: true, newRuns: true, requests: 1}},
		"it was not there, and still is": {at: createOf(newSvc), want: want{says: restored, oldRuns: true, removed: 1, requests: 1}},
		"it is being removed": {at: createOf(newSvc), state: func(h *renameHarness, _ store.PdDeployment) { h.ending(newSvc) }, wait: true,
			then: func(h *renameHarness) { h.nodes.End(h.nodes.ID(newSvc), true) }, want: want{says: restored, oldRuns: true, requests: 1}},
		"it is not known": {at: createOf(newSvc), state: func(h *renameHarness, _ store.PdDeployment) { h.nodes.Set(func() { h.nodes.Down = true }) }, wait: true,
			then: func(h *renameHarness) { h.nodes.Set(func() { h.nodes.Down = false }); h.driver.NodesAnswer(h.ctx) },
			want: want{says: restored, oldRuns: true, removed: 1, requests: 1}},
		"it is gone": {want: want{says: restored, oldRuns: true, requests: 1}},
		// Then the predecessor, while the successor is gone.
		"the predecessor is still being removed": {state: func(h *renameHarness, _ store.PdDeployment) { h.ending(oldSvc) }, wait: true,
			then: func(h *renameHarness) { h.nodes.End(h.nodes.ID(oldSvc), true) }, want: want{says: restored, oldRuns: true, requests: 1}},
		"a new id, and requested: pending": {state: func(h *renameHarness, _ store.PdDeployment) { h.oldAt(predID(h), "updating") }, await: true,
			then: func(h *renameHarness) { h.nodes.Finish(h.nodes.ID(oldSvc), nodescontrol.OutcomeHealthy) }, want: want{says: already, oldRuns: true}},
		"a new id, and requested: healthy": {state: func(h *renameHarness, _ store.PdDeployment) { h.oldAt(predID(h), "completed") },
			want: want{says: already, oldRuns: true}},
		"a new id, and nothing requested": {state: func(h *renameHarness, _ store.PdDeployment) {
			if err := h.driver.Nodes.Homes.Set(h.ctx, homes.Home{Service: oldSvc, Application: h.appID(oldApp), State: homes.Nodes, ID: ids.New().String(), ChangedBy: "test"}); err != nil {
				h.t.Fatal(err)
			}
		}, want: want{says: restored, oldRuns: true, requests: 1}},
		"a new id, and the restore failed": {state: func(h *renameHarness, _ store.PdDeployment) {
			h.nodes.Finish(h.oldAt(predID(h), "completed"), nodescontrol.OutcomeFailed)
		}, want: want{says: oldApp + " was put back already, though it has not converged yet: ", oldRuns: true}},
		"the id from before the stop": {state: func(h *renameHarness, d store.PdDeployment) { h.stillRuns(d) },
			want: want{says: "its predecessor " + oldApp + " was not stopped and runs on", oldRuns: true}},
		"a later deployment at nodes-control": {state: func(h *renameHarness, _ store.PdDeployment) { h.oldAt(ids.New().String(), "completed") },
			want: want{says: oldApp + " has another deployment by now", oldRuns: true}},
		"a later deployment on record": {state: func(h *renameHarness, _ store.PdDeployment) { h.served(oldApp, "1.1.0") },
			want: want{says: oldApp + " has another deployment by now"}},
		"retired by a person": {state: func(h *renameHarness, _ store.PdDeployment) {
			h.sql("UPDATE pd_deployment SET status = 'DECOMMISSIONED' WHERE id = $1", predID(h))
		}, want: want{says: oldApp + " was retired meanwhile"}},
		"no room for it": {state: func(h *renameHarness, _ store.PdDeployment) { h.nodes.Set(func() { h.nodes.Full = true }) }, wait: true,
			then: func(h *renameHarness) { h.nodes.Set(func() { h.nodes.Full = false }) }, want: want{says: restored, oldRuns: true}},
		"the restore is refused": {state: func(h *renameHarness, _ store.PdDeployment) {
			h.docker.SetScript(func(a []string) (swarmRes, bool) { return failRes("no"), createOf(oldSvc)(a) })
		},
			want: want{says: oldApp + " is NOT serving: ", requests: 1}},
		"not known": {state: func(h *renameHarness, _ store.PdDeployment) { h.nodes.Set(func() { h.nodes.Down = true }) }, wait: true,
			then: func(h *renameHarness) { h.nodes.Set(func() { h.nodes.Down = false }); h.driver.NodesAnswer(h.ctx) },
			want: want{says: restored, oldRuns: true, requests: 1}},
		"the answer to the restore is lost": {state: func(h *renameHarness, _ store.PdDeployment) {
			h.nodes.Set(func() {
				h.nodes.Before = func(int) {
					if n := len(h.nodes.Calls); n > 0 && h.nodes.Calls[n-1] == "PUT" && h.docker.Service(oldSvc) != nil {
						h.nodes.Down = true
					}
				}
				h.nodes.Lose = true
			})
		}, wait: true, then: func(h *renameHarness) {
			h.nodes.Set(func() { h.nodes.Before, h.nodes.Down = nil, false })
			h.driver.NodesAnswer(h.ctx)
		}, want: want{says: already, oldRuns: true, requests: 1}},
	} {
		t.Run(name, func(t *testing.T) {
			h := newRenameHarness(t)
			if c.there {
				h.beforeSwap()
			}
			pred := h.beginSwap(true)
			at := c.at
			if at == nil {
				at = isCall("service", "rm", oldSvc)
			}
			d := h.stopAt(at)
			status := "FAILED"
			if err := h.q.FailRenameSwap(h.ctx, store.FailRenameSwapParams{DeploymentID: d.ID, FailedStatus: &status, FailedDetail: recorded + "\nits log", FailedEvent: recorded}); err != nil {
				t.Fatal(err)
			}
			if swap := h.openSwaps()[0]; swap.SuccessorWasThere != c.there || swap.PredecessorDeployment != pred.ID {
				t.Fatalf("%+v", swap)
			}
			h.driver.FinishMoves(h.ctx) // what the stopped process had begun
			if c.state != nil {
				c.state(h, d)
			}
			puts := func() (n int) {
				for _, call := range h.nodes.Called() {
					if call == "PUT" {
						n++
					}
				}
				return n
			}
			before := puts()
			stops := h.count(isCall("service", "rm", oldSvc))
			if c.await {
				h.restartedUntil(d, func() { c.then(h) })
			} else {
				h.restarted()
			}
			h.goOn()
			if c.wait {
				if now := h.deployment(d.ID); now.Status != "STARTING" || len(h.events.named("DeploymentFailed")) != 0 {
					t.Fatalf("%s: %s", now.Status, deref(now.Detail))
				}
				if name != "the answer to the restore is lost" && name != "no room for it" && puts() != before {
					t.Error("something was requested while it is not known")
				}
				h.restarted() // the next process waits too
				if now := h.deployment(d.ID); now.Status != "STARTING" {
					t.Fatalf("%s: %s", now.Status, deref(now.Detail))
				}
			}
			if c.then != nil && !c.await {
				c.then(h)
			}
			for range 2 { // and once more, when it is over
				h.goOn()
				h.restarted()
			}
			now := h.deployment(d.ID)
			if name == "no room for it" { // however often it was refused
				c.want.requests = puts() - before
			}
			got := want{c.want.says, h.docker.Service(oldSvc) != nil, h.docker.Service(newSvc) != nil, h.count(isCall("service", "rm", newSvc)), puts() - before}
			if got != c.want || !strings.Contains(deref(now.Detail), c.want.says) || !strings.HasSuffix(deref(now.Detail), "\n"+recorded+"\nits log") {
				t.Errorf("%+v, want %+v: %s", got, c.want, deref(now.Detail))
			}
			if now.Status != "FAILED" || h.count(isCall("service", "rm", oldSvc)) != stops || len(h.openSwaps()) != 0 {
				t.Errorf("%s, the predecessor was stopped again: %v, open: %+v", now.Status, h.count(isCall("service", "rm", oldSvc)) != stops, h.openSwaps())
			}
			failed := h.events.named("DeploymentFailed")
			if len(failed) != 1 || !strings.Contains(failed[0].Payload["detail"].(string), c.want.says) || strings.Contains(failed[0].Payload["detail"].(string), "its log") {
				t.Errorf("announced %v", failed)
			}
		})
	}
}

func TestARestartAfterThePredecessorIsBackDoesNotStopItAgain(t *testing.T) {
	h := newRenameHarness(t)
	pred := h.beginSwap(false)
	h.stopAt(createOf(oldSvc))
	if swap := h.openSwaps()[0]; deref(swap.FailedStatus) != "FAILED" {
		t.Fatalf("the failure is not stored before the restore: %+v", swap)
	}
	h.restarted()
	h.goOn()
	h.wantUndone(pred)
	mustContain(t, deref(h.deployments(newApp)[0].Detail), "the task never went healthy")
}

func TestASuccessorThatWasThereBeforeStaysWhenItFailsAfterARestart(t *testing.T) {
	h := newRenameHarness(t)
	h.beforeSwap()
	pred := h.beginSwap(true)
	h.failNew()
	h.stopAt(updateOf(newSvc))
	h.restarted()
	h.goOn()
	if s := h.docker.Service(oldSvc); s == nil || s.DeploymentID != pred.ID || h.docker.Service(newSvc) == nil || h.count(isCall("service", "rm", newSvc)) != 0 {
		t.Fatalf("the predecessor is back: %v, the successor is there: %v", s != nil, h.docker.Service(newSvc) != nil)
	}
	h.isNow(newApp, newVer+" FAILED")
}

// The observation finds the stopped predecessor gone, before the next try or the restart.
func TestAPredecessorWhoseRowIsGoneIsStillRestored(t *testing.T) {
	observed := func(h *renameHarness) {
		h.t.Helper()
		for range strikesToDemote {
			h.e.Observer.ObserveOnce(h.ctx)
		}
		if d := h.deployments(oldApp)[0]; d.Status != "GONE" {
			h.t.Fatalf("set up wrongly: %s", d.Status)
		}
	}
	comesBack := func(h *renameHarness, pred store.PdDeployment) {
		h.t.Helper()
		h.wantUndone(pred)
		h.e.Observer.ObserveOnce(h.ctx)
		if d := h.deployments(oldApp)[0]; d.Status != "ACTIVE" {
			h.t.Errorf("the predecessor's row is %s", d.Status)
		}
	}
	t.Run("with a restart", func(t *testing.T) {
		h := newRenameHarness(t)
		pred := h.beginSwap(false)
		h.stopAt(isCall("service", "rm", oldSvc))
		h.driver.FinishMoves(h.ctx)
		observed(h)
		h.restarted()
		h.goOn()
		comesBack(h, pred)
	})
	t.Run("without one", func(t *testing.T) {
		h := newRenameHarness(t)
		pred := h.beginSwap(false)
		h.docker.SetScript(func(a []string) (swarmRes, bool) {
			if createOf(newSvc)(a) {
				h.nodes.Set(func() { h.nodes.Lose, h.nodes.Down = true, true })
			}
			return swarmRes{}, false
		})
		h.drain()
		h.docker.SetScript(nil)
		h.isNow(newApp, newVer+" QUEUED")
		h.nodes.Set(func() { h.nodes.Lose, h.nodes.Down = false, false })
		h.driver.NodesAnswer(h.ctx)
		observed(h)
		h.goOn()
		comesBack(h, pred)
	})
}

// The next process does not know by itself in which swarm the predecessor ran.
func TestAPredecessorIsRestoredInItsOwnSwarmAfterARestart(t *testing.T) {
	h := &renameHarness{harness: newHarness(t)}
	other := h.docker.Elsewhere("swarm-2", "workstation")
	h.atNodes("a")
	other.Put("dev-b", h.running100("b"))
	h.neverHealthy("2.0.0")
	h.spec("2.0.0", "application: c\nrenamed_from: b\nupdate_order: stop-first\n"+plain)
	h.e.queueRelease(h.input(rel{app: "c", version: "2.0.0"}))
	ctx, stop := context.WithCancel(h.ctx)
	h.docker.SetScript(func(a []string) (swarmRes, bool) {
		if isCall("service", "rm", "dev-c")(a) {
			stop()
		}
		return swarmRes{}, false
	})
	h.runUntil(ctx)
	h.docker.SetScript(nil)
	h.isNow("c", "2.0.0 STARTING")
	h.restarted()
	h.goOn()
	h.isNow("c", "2.0.0 FAILED")
	if home := h.homeOf("b"); home.Swarm != "swarm-2" || other.Service("dev-b") == nil || h.docker.Service("dev-b") != nil {
		t.Fatalf("%+v, there %v", home, other.Service("dev-b") != nil)
	}
}

// A newer release of the same rename goes on with it, and the older one touches nothing any more.
func TestANewerReleaseTakesARenameOver(t *testing.T) {
	const next = "2.0.1"
	for name, healthy := range map[string]bool{"and goes live": true, "and fails too": false} {
		t.Run(name, func(t *testing.T) {
			h := newRenameHarness(t)
			pred := h.beginSwap(false)
			first := h.stopAt(createOf(newSvc))
			// The failed successor cannot be removed, so the older one waits.
			h.docker.SetScript(func(a []string) (swarmRes, bool) {
				return failRes("not now"), isCall("service", "rm", newSvc)(a)
			})
			h.restarted()
			swap := h.openSwaps()[0]
			if d := h.deployment(first.ID); d.Status != "STARTING" || deref(swap.FailedStatus) != "FAILED" || h.docker.Service(oldSvc) != nil {
				t.Fatalf("set up wrongly: %s %+v", d.Status, swap)
			}
			h.docker.Outcome = func(image string) (string, string) {
				if !healthy && strings.HasSuffix(image, newApp+":"+next) {
					return "paused", "the next one neither"
				}
				return "completed", ""
			}
			later := h.deploySuccessor(next, swapFirst)
			now := h.openSwaps()
			if len(now) != 1 || now[0].DeploymentID != later.ID || now[0].FailedStatus != nil || now[0].PredecessorNodesID != swap.PredecessorNodesID || now[0].SuccessorWasThere {
				t.Fatalf("%s: %+v", deref(later.Detail), now)
			}
			old := h.deployment(first.ID)
			if old.Status != "FAILED" {
				t.Fatalf("the older one is %s", old.Status)
			}
			mustContain(t, deref(old.Detail), "nothing was put back, since the later deployment "+later.ID)
			mustContain(t, deref(old.Detail), "the task never went healthy")
			if _, by, _, _ := h.e.swapAhead(h.ctx, old, h.env.ID, oldApp); by == nil || by.ID != later.ID {
				t.Errorf("the older one, asked again, does not give way: %+v", by)
			}

			h.docker.SetScript(nil)
			h.goOn()
			if n := len(h.events.named("DeploymentFailed")); healthy && n != 1 || !healthy && n != 2 {
				t.Errorf("DeploymentFailed was sent %d times", n)
			}
			if stops := h.count(isCall("service", "rm", oldSvc)); stops != 1 || len(h.openSwaps()) != 0 {
				t.Errorf("the predecessor was stopped %d times, open %+v", stops, h.openSwaps())
			}
			if healthy {
				h.isNow(newApp, next+" ACTIVE")
				if h.deployments(oldApp)[0].Status != "DECOMMISSIONED" || h.docker.Service(oldSvc) != nil {
					t.Error("the predecessor is not retired")
				}
				return
			}
			h.isNow(newApp, next+" FAILED")
			if s := h.docker.Service(oldSvc); s == nil || s.DeploymentID != pred.ID || h.count(createOf(oldSvc)) != 1 || h.docker.Service(newSvc) != nil {
				t.Errorf("the predecessor is not back: %s", deref(h.deployment(later.ID).Detail))
			}
		})
	}
}

// The older release is back already when the newer one comes: its id is read again, so that one stops and restores it anew.
func TestANewerReleaseStopsAPredecessorThatIsBackOnceMore(t *testing.T) {
	h := newRenameHarness(t)
	pred := h.beginSwap(false)
	first := h.stopAt(createOf(oldSvc))
	h.newProcess()
	back := h.homeOf(oldApp).ID
	h.nodes.Finish(back, nodescontrol.OutcomePending) // so the older one is not settled before
	if swap := h.openSwaps()[0]; swap.PredecessorNodesID == back || swap.DeploymentID != first.ID {
		t.Fatalf("%+v", swap)
	}
	h.seedRequest(reqSeed{app: newApp, version: "2.0.1", repo: "repo-" + newApp, project: "proj-1"})
	later := h.seedDeployment(depSeed{app: newApp, version: "2.0.1", status: "STARTING"})
	swap, _, _, err := h.e.swapAhead(h.ctx, later, h.env.ID, oldApp)
	if err != nil {
		t.Fatal(err)
	}
	r, err := h.e.renameOf(h.ctx, later.ID, newApp, h.env, oldApp, swap)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if unsaid, unstored := h.e.openSwap(h.ctx, later, h.env, r, newSvc); unsaid != nil || unstored != nil {
			t.Fatal(unsaid, unstored)
		}
	}
	if now := h.openSwaps()[0]; now.PredecessorNodesID != back || now.DeploymentID != later.ID || now.PredecessorDeployment != pred.ID {
		t.Errorf("%+v", now)
	}
}

// With variants the whole release runs again on new rows. The new one goes on with the rename.
func TestARenameWithVariantsIsHandedOn(t *testing.T) {
	for name, refused := range map[string]bool{"to a row that goes live": false, "and the new row is refused": true} {
		t.Run(name, func(t *testing.T) {
			h := newRenameHarness(t)
			pred := h.beginSwap(true)
			d := h.stopAt(isCall("service", "rm", oldSvc))
			h.sql("UPDATE pd_deployment_request SET declared_variants = 'web' WHERE deployment_id = $1", d.ID)
			if refused {
				h.docker.SetScript(func(a []string) (swarmRes, bool) { return failRes("no such image"), a[0] == "pull" })
			}
			h.restarted()
			h.goOn()
			if n := len(h.deployments(newApp)); n != 2 {
				t.Fatalf("%d rows", n)
			}
			if len(h.openSwaps()) != 0 {
				t.Errorf("left open: %+v", h.openSwaps())
			}
			if refused {
				if s := h.docker.Service(oldSvc); s == nil || s.DeploymentID != pred.ID || h.count(createOf(oldSvc)) != 1 {
					t.Error("the predecessor is not back")
				}
				return
			}
			h.isNow(newApp, newVer+" ACTIVE")
			if h.deployments(oldApp)[0].Status != "DECOMMISSIONED" || h.count(isCall("service", "rm", oldSvc)) != 1 {
				t.Error("the predecessor is not retired")
			}
		})
	}
}

// What the version before this one, or a person, has settled meanwhile leaves nothing open.
func TestASwapThatSomethingElseHasSettledIsNotLeftOpen(t *testing.T) {
	for status, back := range map[string]int{"ACTIVE": 0, "FAILED": 1, "DECOMMISSIONED": 1} {
		t.Run(status, func(t *testing.T) {
			h := newRenameHarness(t)
			h.beginSwap(true)
			d := h.stopAt(isCall("service", "rm", oldSvc))
			h.sql("UPDATE pd_deployment SET status = $2, detail = 'as it was' WHERE id = $1", d.ID, status)
			h.restarted()
			h.goOn()
			if n := h.count(createOf(oldSvc)); n != back || len(h.openSwaps()) != 0 {
				t.Errorf("the predecessor was put back %d times, open %+v", n, h.openSwaps())
			}
			if now := h.deployment(d.ID); now.Status != status || deref(now.Detail) != "as it was" {
				t.Errorf("%s %s", now.Status, deref(now.Detail))
			}
		})
	}
}

// The predecessor's settings and certificate are read again after a restart, and it is not made without them.
func TestARestoreAfterARestartHasWhatThePredecessorNeeds(t *testing.T) {
	h := newRenameHarness(t)
	cert := jsonReply(http.StatusOK, map[string]any{"serial": "0A:0B", "names": []string{"*.qits.wohlben.eu"}, "chain": "CERT", "key": "KEY"})
	h.certSrv.handle(cert)
	h.docker.Put("dev-other", &fakeSvc{Tasks: "Running", Labels: map[string]string{domain.LabelCertificateSerial: "01"}}) // so there is one to lose
	pred := h.deployPredecessor(idpOnly)
	h.put(oldApp, "GREETING", "hello", false)
	h.docker.ResetCalls()
	h.events.reset()
	h.failConvergence(newSvc, nil)
	h.spec(newVer, "application: "+newApp+"\nrenamed_from: "+oldApp+"\ntls: wildcard\n"+swapFirst)
	h.e.queueRelease(h.input(rel{app: newApp, version: newVer}))
	h.stopAt(createOf(newSvc))
	h.certSrv.handle(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) })
	h.restarted()
	h.goOn()
	if d := h.deployments(newApp)[0]; d.Status != "STARTING" || h.docker.Service(oldSvc) != nil {
		t.Fatalf("%s: %s", d.Status, deref(d.Detail))
	}
	h.certSrv.handle(cert)
	h.goOn()
	h.wantUndone(pred)
	made := strings.Join(h.creates(oldSvc)[0], " ")
	for _, want := range []string{"GREETING=hello", "qits-tls-", "the-client-secret"} {
		mustContain(t, made, want)
	}
	if got := h.docker.Service(oldSvc).Labels[domain.LabelCertificateSerial]; got != "0A:0B" {
		t.Errorf("restored predecessor certificate serial = %q, want 0A:0B", got)
	}
}

// Somebody is told of a predecessor that does not come back.
func TestAnUndoneRenameThatWaitsIsToldOf(t *testing.T) {
	h := newRenameHarness(t)
	h.beginSwap(false)
	h.stopAt(createOf(newSvc))
	h.nodes.Set(func() { h.nodes.Down = true })
	h.restarted()
	d := h.deployments(newApp)[0]
	status := "FAILED"
	if err := h.q.FailRenameSwap(h.ctx, store.FailRenameSwapParams{DeploymentID: d.ID, FailedStatus: &status, FailedDetail: recorded, FailedEvent: recorded}); err != nil {
		t.Fatal(err)
	}
	h.restarted()
	log := h.logged()
	h.sql("UPDATE pd_nodes_wait SET since = since - $1::interval", (nodesWaitAlarm + time.Minute).String())
	h.e.TellOfNodesWaits(h.ctx)
	mustContain(t, log.String(), "The rename of qits-old to qits-new 2.0.0 is not settled, and perhaps neither of the two serves")
	mustContain(t, log.String(), "release a newer version of qits-new")
	mustContain(t, log.String(), "qits deployments retire --application qits-old --keep-database")
	if strings.Contains(log.String(), "goes on by itself") {
		t.Errorf("it may wait for a refusal: %s", log)
	}
}

// The answer to the restore is lost once, and nodes-control answers again at once.
func TestARestoreWhoseAnswerIsLostIsNotRequestedTwice(t *testing.T) {
	h := newRenameHarness(t)
	pred := h.beginSwap(false)
	begun := len(h.nodes.Called())
	h.driver.Nodes.Pace.Patience = 5 * time.Second // so the same try asks again
	h.docker.SetScript(func(a []string) (swarmRes, bool) {
		if createOf(oldSvc)(a) { // while the call is served
			h.nodes.Lose = true // for this one answer
		}
		return swarmRes{}, false
	})
	h.drain()
	h.goOn()
	h.wantUndone(pred)
	// The successor is requested and removed, and the predecessor is removed before and requested after.
	if sent := strings.Join(h.nodes.Called()[begun:], " "); sent != "DELETE PUT DELETE PUT" {
		t.Errorf("asked for %s", sent)
	}
}

// A try fails for a reason of its own, while an earlier one has requested the successor, and nobody has heard of it.
func TestASuccessorThatIsRequestedIsNotUndoneForALaterTry(t *testing.T) {
	h := newRenameHarness(t)
	h.beginSwap(true)
	h.docker.SetScript(func(a []string) (swarmRes, bool) {
		if createOf(newSvc)(a) {
			go h.nodes.Set(func() { h.nodes.Down = true })
			h.nodes.Lose = true
		}
		return swarmRes{}, false
	})
	h.drain()
	h.nodes.Set(func() { h.nodes.Lose, h.nodes.Down = false, false })
	d := h.deployments(newApp)[0]
	if d.Status != "QUEUED" || h.docker.Service(newSvc) == nil {
		t.Fatalf("set up wrongly: %s: %s", d.Status, deref(d.Detail))
	}
	h.e.recordFailure(h.ctx, failedDeployment{row: d, tierName: h.env.Name, status: "FAILED", detail: "[x]", event: "[x]"})
	h.goOn()
	h.wantSwapped()
}

func TestAFailedRenameRestoresNothingBesideALaterDeployment(t *testing.T) {
	h := newRenameHarness(t)
	h.beginSwap(true)
	d := h.stopAt(isCall("service", "rm", oldSvc))
	status := "FAILED"
	if err := h.q.FailRenameSwap(h.ctx, store.FailRenameSwapParams{DeploymentID: d.ID, FailedStatus: &status, FailedDetail: recorded, FailedEvent: recorded}); err != nil {
		t.Fatal(err)
	}
	h.served(newApp, "3.0.0")
	for range 2 {
		h.restarted()
		h.goOn()
	}
	if now := h.deployment(d.ID); now.Status != "SUPERSEDED" || h.count(createOf(oldSvc)) != 0 || h.docker.Service(oldSvc) != nil || len(h.openSwaps()) != 0 {
		t.Errorf("%s: %s", now.Status, deref(now.Detail))
	}
}

// In-process TLS restore also preserves the certificate serial label on the restored predecessor.
func TestAnInProcessTLSRestoreSetsCertificateSerial(t *testing.T) {
	h := newRenameHarness(t)
	h.certSrv.handle(jsonReply(http.StatusOK, map[string]any{"serial": "0A:0B", "names": []string{"*.qits.wohlben.eu"}, "chain": "CERT", "key": "KEY"}))
	h.docker.Put("dev-other", &fakeSvc{Tasks: "Running", Labels: map[string]string{domain.LabelCertificateSerial: "01"}})
	pred := h.deployPredecessor(idpOnly)
	h.docker.ResetCalls()
	h.events.reset()
	h.failConvergence(newSvc, nil)
	h.spec(newVer, "application: "+newApp+"\nrenamed_from: "+oldApp+"\ntls: wildcard\n"+swapFirst)
	h.announce(rel{app: newApp, version: newVer})
	h.wantUndone(pred)
	if got := h.docker.Service(oldSvc).Labels[domain.LabelCertificateSerial]; got != "0A:0B" {
		t.Errorf("restored predecessor certificate serial = %q, want 0A:0B", got)
	}
}

// A later try fails while nodes-control is silent, after an earlier try already requested the successor:
// failSwap must not remove the healthy successor or record failure until nodes-control answers.
func TestAFailSwapWaitsWhenNodesControlIsSilent(t *testing.T) {
	h := newRenameHarness(t)
	h.beginSwap(true)
	h.docker.SetScript(func(a []string) (swarmRes, bool) {
		if createOf(newSvc)(a) {
			go h.nodes.Set(func() { h.nodes.Down = true })
			h.nodes.Lose = true
		}
		return swarmRes{}, false
	})
	h.drain()
	d := h.deployments(newApp)[0]
	if d.Status != "QUEUED" || h.docker.Service(newSvc) == nil {
		t.Fatalf("set up wrongly: %s: %s", d.Status, deref(d.Detail))
	}
	// Keep nodes-control down so RequestedAtNodes returns known == false.
	h.e.recordFailure(h.ctx, failedDeployment{row: d, tierName: h.env.Name, status: "FAILED", detail: "[x]", event: "[x]"})
	if h.docker.Service(newSvc) == nil || h.count(isCall("service", "rm", newSvc)) != 0 {
		t.Fatalf("healthy successor was removed while nodes-control was silent")
	}
	if cur := h.deployment(d.ID); cur.Status != "QUEUED" {
		t.Fatalf("status = %s, want QUEUED while nodes-control is silent", cur.Status)
	}
	if swaps := h.openSwaps(); len(swaps) != 1 || swaps[0].FailedStatus != nil {
		t.Fatalf("swap mutated while nodes-control was silent: %+v", swaps)
	}
	if h.nodesWaits() != 1 {
		t.Fatalf("expected 1 nodes wait, got %d", h.nodesWaits())
	}
	h.nodes.Set(func() { h.nodes.Lose, h.nodes.Down = false, false })
	h.driver.NodesAnswer(h.ctx)
	h.goOn()
	h.wantSwapped()
}

// When the predecessor row is GONE while a swap is open and the successor goes live, renameOf uses the
// swap record so the predecessor is still retired.
func TestAGonePredecessorIsRetiredWhenSwapSuccessorGoesLive(t *testing.T) {
	h := newRenameHarness(t)
	h.beginSwap(true)
	h.stopAt(isCall("service", "rm", oldSvc))
	h.sql("UPDATE pd_deployment SET status = 'GONE' WHERE application_name = $1", oldApp)
	h.restarted()
	h.goOn()
	h.observed()
	h.wantSwapped()
}
