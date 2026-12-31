package deploy

import (
	"context"
	"maps"
	"net/http"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

func TestADeployerSwarmPutsBackSettlesItsOwnRowAndGoesOn(t *testing.T) {
	h := newHarness(t)
	h.runsAs(selfSvc)
	h.docker.Put(selfSvc, &fakeSvc{Image: "registry/qits/" + selfApp + ":" + vOld, DeploymentID: "previous", Tasks: "Running", Replicas: 1})
	h.live("qits-public")
	h.docker.Outcome = func(image string) (string, string) {
		if strings.Contains(image, selfApp) {
			return "rollback_completed", "the new deployer never went healthy"
		}
		return "completed", ""
	}
	h.newProcess()
	h.takeRelease(selfApp, vNew)
	h.takeRelease("qits-public", vNew)
	h.drain()
	if row := h.deployments(selfApp)[0]; row.Status != "ROLLED_BACK" {
		t.Fatalf("own row %+v", row)
	}
	if row := h.deployments("qits-public")[0]; row.Status != "ACTIVE" || deref(row.Version) != vNew {
		t.Fatalf("the next deployment %+v", row)
	}
	h.wantEvents("DeploymentFailed", 1)
}

// The new version of the deployer does not start, swarm puts the old one back, and that one finds
// its successor's row.
func TestTheOldDeployerSettlesTheRowOfASuccessorThatNeverCame(t *testing.T) {
	for name, state := range map[string]string{"nodes-control says it was put back": "rollback_completed", "nodes-control has no request of it": "completed"} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.runsAs(selfSvc)
			live := h.seedDeployment(depSeed{app: selfApp, status: "ACTIVE", version: vOld, container: selfSvc})
			row := h.seedDeployment(depSeed{app: selfApp, status: "STARTING", version: vNew, container: selfSvc})
			h.seedRequest(reqSeed{app: selfApp, version: vNew, repo: "r", settled: true, depID: row.ID})
			h.docker.Put(selfSvc, &fakeSvc{Image: "registry/qits/" + selfApp + ":" + vOld, DeploymentID: live.ID, Tasks: "Running",
				UpdateState: state})
			if state == "rollback_completed" {
				h.nodes.Set(func() {
					s := h.nodes.Services[h.driver.HomeOf(selfSvc).ID]
					s.Results = append([]nodescontrol.Result{{Generation: 2, Operation: nodescontrol.OperationDeploy, Deployment: &row.ID,
						Outcome: nodescontrol.OutcomeRolledBack, Problem: sp("never healthy")}}, s.Results...)
				})
			}
			h.e.SweepInFlight(h.ctx)
			waitFor(t, func() bool { h.drain(); return h.deployment(row.ID).Status != "STARTING" })
			want := map[string]string{"rollback_completed": "ROLLED_BACK", "completed": "FAILED"}[state]
			if got := h.deployment(row.ID); got.Status != want || got.Interrupted || h.deployment(live.ID).Status != "ACTIVE" {
				t.Fatalf("row %+v", got)
			}
			if n := len(h.applied(selfSvc)); n != 0 {
				t.Fatal("the deployer updated itself again")
			}
			h.wantEvents("DeploymentFailed", 1)
		})
	}
}

// leftStarting is a deployment of app that a restart left STARTING and that nodes-control has decided, with a
// failed task. definition is what is stored with it, "" for nothing.
func (h *harness) leftStarting(app, definition, outcome string) (live, row store.PdDeployment) {
	h.t.Helper()
	svc := "dev-" + app
	live = h.seedDeployment(depSeed{app: app, status: "ACTIVE", version: vOld, container: svc})
	h.seedRequest(reqSeed{app: app, version: vOld, repo: "r", settled: true, depID: live.ID})
	row = h.seedDeployment(depSeed{app: app, status: "STARTING", version: vNew, container: svc})
	h.seedRequest(reqSeed{app: app, version: vNew, repo: "r", settled: true, depID: row.ID})
	h.git.ensureDefaultComponent("r", app, app)
	if definition != "" {
		s, err := spec.Parse(definition, "test")
		if err == nil {
			err = storeSpec(h.ctx, store.New(h.pool), row.ID, s, "sha")
		}
		if err != nil {
			h.t.Fatal(err)
		}
	}
	h.docker.Put(svc, &fakeSvc{Image: "registry/qits/live-image:" + vOld, DeploymentID: live.ID, Tasks: "Running", Replicas: 1, UpdateState: "completed"})
	h.nodes.Set(func() {
		s := h.nodes.Services[h.driver.HomeOf(svc).ID]
		s.Results = append([]nodescontrol.Result{{Generation: 2, Operation: nodescontrol.OperationDeploy, Deployment: &row.ID,
			Outcome: outcome, Problem: sp("never healthy"), FailedTasks: []nodescontrol.FailedTask{{ID: "t1", State: "failed", Log: sp("boom")}}}}, s.Results...)
	})
	if outcome == nodescontrol.OutcomeFailed { // then the service still has the version that failed
		h.docker.Mu.Lock()
		s := h.docker.Services[svc]
		before := *s
		before.Labels = maps.Clone(s.Labels)
		s.DeploymentID, s.Image, s.Previous = row.ID, "registry/qits/live-image:"+vNew, &before
		h.docker.Mu.Unlock()
	}
	return live, row
}

func TestADeploymentTakenUpAgainNamesTheImageThatFailed(t *testing.T) {
	restart := func(h *harness, row store.PdDeployment) {
		h.e.SweepInFlight(h.ctx)
		waitFor(h.t, func() bool { h.drain(); return h.deployment(row.ID).Status != "STARTING" })
	}
	own := func(h *harness, row store.PdDeployment) { h.e.awaitReplacement(h.ctx, row) }
	for name, tc := range map[string]struct {
		app, definition, image string
		settle                 func(*harness, store.PdDeployment)
	}{
		"an image of its own":              {"qits-x", "routes: /x\nimage: other-image\n", "other-image", restart},
		"the application's image":          {"qits-x", "routes: /x\n", "qits-x", restart},
		"nothing stored":                   {"qits-x", "", "", restart},
		"the deployer itself":              {selfApp, "routes: /x\n", selfApp, restart},
		"the deployer, without a restart":  {selfApp, "routes: /x\n", selfApp, own},
		"the deployer, and nothing stored": {selfApp, "", "", own},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.runsAs(selfSvc)
			_, row := h.leftStarting(tc.app, tc.definition, nodescontrol.OutcomeRolledBack)
			tc.settle(h, row)
			want := "[never healthy]\nfailed tasks (newest first):\n--- task t1: failed"
			if tc.image != "" {
				want = "[never healthy]\nfailed tasks of registry.qits.wohlben.eu/qits/" + tc.image + ":" + vNew + " (newest first):\n--- task t1: failed"
			}
			got := h.deployment(row.ID)
			if got.Status != "ROLLED_BACK" {
				t.Fatalf("%s: %s", got.Status, deref(got.Detail))
			}
			mustContain(t, deref(got.Detail), want)
			h.wantEvents("DeploymentFailed", 1)
			mustContain(t, h.events.named("DeploymentFailed")[0].Payload["detail"].(string), want)
		})
	}
}

func TestAnInterruptedRowThatIsNotDeployedAgainFailsAndSaysSo(t *testing.T) {
	seeded := func(h *harness, s depSeed) store.PdDeployment {
		h.spec(vNew, "routes: /x\n")
		s.app, s.version = "qits-x", vNew
		row := h.seedDeployment(s)
		h.seedRequest(reqSeed{app: "qits-x", version: vNew, repo: "r", settled: true, depID: row.ID})
		return row
	}
	for name, tc := range map[string]struct {
		row    func(h *harness) store.PdDeployment
		detail string
	}{
		"too old": {func(h *harness) store.PdDeployment {
			return seeded(h, depSeed{status: "QUEUED", created: time.Now().UTC().Add(-2 * time.Hour)})
		}, "it was asked for 2h0m0s ago"},
		"no environment": {func(h *harness) store.PdDeployment {
			return seeded(h, depSeed{status: "QUEUED", noEnv: true})
		}, "it names no environment"},
		"an unknown environment": {func(h *harness) store.PdDeployment {
			return seeded(h, depSeed{status: "QUEUED", env: sp("gone")})
		}, "its environment could not be read"},
		"a redeploy of nothing": {func(h *harness) store.PdDeployment {
			return h.seedDeployment(depSeed{app: "qits-x", status: "QUEUED", version: vNew})
		}, "nothing is live that it could replace"},
		"nodes-control does not answer": {func(h *harness) store.PdDeployment {
			row := seeded(h, depSeed{status: "STARTING", container: "dev-qits-x"})
			h.nodes.Set(func() { h.nodes.Down = true })
			return row
		}, "nodes-control did not say what dev-qits-x runs"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			row := tc.row(h)
			h.e.SweepInFlight(h.ctx)
			got := h.deployment(row.ID)
			if got.Status != "FAILED" || !got.Interrupted || len(h.applied("dev-qits-x")) != 0 {
				t.Fatalf("row %+v", got)
			}
			mustContain(t, deref(got.Detail), "[interrupted by a qits-deployments restart: ")
			mustContain(t, deref(got.Detail), tc.detail)
			h.wantEvents("DeploymentFailed", 1)
		})
	}
}

func TestAnInterruptedRollbackPutsTheOlderVersionBack(t *testing.T) {
	h := newHarness(t)
	h.spec(vOld, "routes: /x\n")
	h.spec(vNew, "routes: /x\n")
	h.ship("qits-x", vOld)
	h.ship("qits-x", vNew)
	row := h.seedDeployment(depSeed{app: "qits-x", status: "STARTING", version: vOld, container: "dev-qits-x"})
	h.e.SweepInFlight(h.ctx)
	if got := h.deployment(row.ID); got.Status != "ACTIVE" || !strings.HasSuffix(h.docker.Service("dev-qits-x").Image, ":"+vOld) {
		t.Fatalf("row %+v", got)
	}
}

func TestAnInterruptedRowALaterDeploymentReplacedIsSuperseded(t *testing.T) {
	h := newHarness(t)
	row := h.seedDeployment(depSeed{app: "qits-x", status: "QUEUED", version: vNew})
	h.seedRequest(reqSeed{app: "qits-x", version: vNew, repo: "r", settled: true, depID: row.ID})
	h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: vNew})
	h.e.SweepInFlight(h.ctx)
	if got := h.deployment(row.ID); got.Status != "SUPERSEDED" || len(h.docker.CallsLike("pull")) != 0 {
		t.Fatalf("row %+v", got)
	}
}

func TestAnInterruptedReleaseIsDeployedAgainWithItsVariants(t *testing.T) {
	h := newHarness(t)
	h.spec(vNew, "routes: /x\nvariants: blue\n")
	h.git.file(vNew, ".config/qits/deployments.blue.yml", "routes: /blue\n", "sha")
	ctx, cancel := contextWithCancel(h)
	h.docker.SetScript(func(args []string) (swarmRes, bool) {
		if args[0] == "pull" {
			cancel()
		}
		return swarmRes{}, false
	})
	h.newProcess()
	h.takeRelease("qits-x", vNew)
	(<-h.e.workCh)(ctx)
	h.docker.SetScript(nil)
	h.newProcess()
	h.e.SweepInFlight(h.ctx)
	for _, app := range []string{"qits-x", "qits-x-blue"} {
		if rows := h.deployments(app); len(rows) == 0 || rows[0].Status != "ACTIVE" {
			t.Fatalf("%s: %+v", app, rows)
		}
	}
	h.wantEvents("DeploymentFailed", 0)
}

// A release held for approval has a request for each variant. The approval of its main application,
// interrupted by a restart, must not carry over to a variant nobody approved.
func TestAnInterruptedApprovedReleaseLeavesItsVariantsHeld(t *testing.T) {
	h := newHarness(t)
	h.spec(vNew, "routes: /x\nvariants: blue\n")
	h.git.file(vNew, ".config/qits/deployments.blue.yml", "routes: /blue\n", "sha")
	h.e.processRelease(h.ctx, h.input(rel{app: "qits-x", version: vNew, hold: true}))
	if _, err := h.e.ApproveRequest(h.ctx, h.requests("qits-x")[0].ID, "alice"); err != nil {
		t.Fatal(err)
	}
	h.newProcess() // stopped before its worker began the approved deployment
	h.e.SweepInFlight(h.ctx)
	if rows := h.deployments("qits-x"); len(rows) != 1 || rows[0].Status != "ACTIVE" {
		t.Fatalf("the approved deployment: %+v", rows)
	}
	if rows := h.deployments("qits-x-blue"); len(rows) != 0 {
		t.Fatalf("a variant nobody approved was deployed: %+v", rows)
	}
	h.wantEvents("DeploymentFailed", 0)
}

// The first deployment of a place replaces nothing, so its retry waits for the git host alone.
func TestAnInterruptedFirstDeploymentWaitsForTheGitHost(t *testing.T) {
	h := newHarness(t)
	h.git.answer(vNew, specPath, http.StatusServiceUnavailable, "")
	row := h.seedDeployment(depSeed{app: "qits-x", status: "QUEUED", version: vNew})
	h.seedRequest(reqSeed{app: "qits-x", version: vNew, repo: "r", settled: true, depID: row.ID})
	h.e.SweepInFlight(h.ctx)
	if got := h.deployment(row.ID); got.Status != "QUEUED" {
		t.Fatalf("row %+v", got)
	}
	h.spec(vNew, "routes: /x\n")
	h.e.RetryRedeploys(h.ctx)
	if got := h.deployment(row.ID); got.Status != "ACTIVE" {
		t.Fatalf("row %+v", got)
	}
}

// Reading the release's file fails with the process, which refuses nothing.
func TestAStopWhileAReleaseIsReadRefusesNothing(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	event := ids.New().String()
	if err := h.e.HandleSoftwareRelease(h.ctx, event, busPayload("qits-x", "1.0.0")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := contextWithCancel(h)
	cancel()
	(<-h.e.workCh)(ctx)
	h.e.refuseRelease(ctx, h.input(rel{app: "qits-x", version: "1.0.0"}), nil, "qits-x", nil, "[refused]", true)
	if n := len(h.events.all()); n != 0 || len(h.requests("qits-x")) != 0 || owedOutcome(h, event) != "" {
		t.Fatalf("%d events, requests %v", n, h.requests("qits-x"))
	}
	h.newProcess()
	h.e.OwedReleaseSweep(h.ctx)
	h.drain()
	if row := h.deployments("qits-x")[0]; row.Status != "ACTIVE" {
		t.Fatalf("row %+v", row)
	}
}

func TestAStoppedWorkerBeginsNothingAndEnds(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := contextWithCancel(h)
	cancel()
	ran := make(chan struct{}, 20)
	for range 20 {
		h.e.Enqueue(func(context.Context) { ran <- struct{}{} })
	}
	h.e.Run(ctx)
	h.e.WaitStopped(5 * time.Second)
	if len(ran) != 0 {
		t.Fatalf("a stopped worker ran %d operations", len(ran))
	}
}

func TestAVerdictReachedBeforeTheStopIsWrittenAndAnnounced(t *testing.T) {
	h := newHarness(t)
	parent, cancel := contextWithCancel(h)
	ctx, done := outlivingStop(parent)
	cancel()
	if ctx.Err() != nil {
		t.Fatal("the stop cut the write off")
	}
	if err := h.pool.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	done()
	if ctx.Err() == nil {
		t.Fatal("the context is released")
	}
}
