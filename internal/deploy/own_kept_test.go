package deploy

import (
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
)

// ownRelease has the deployer live at 1.0.0 with nodes-control, and 1.0.1 on its way, whose file has less than the one before.
func ownRelease(t *testing.T) *harness {
	t.Helper()
	h := newHarness(t)
	h.runsAs(selfSvc)
	h.spec("1.0.0", "routes: /x\nretired-mounts: /var/run/docker.sock\n")
	h.spec("1.0.1", "routes: /x\n")
	h.atNodes(selfApp)
	h.ship("other", "1.0.0")
	h.events.reset()
	return h
}

// The deployment of 2026-12-30 that took only `retired-mounts` out: nodes-control kept the task, so no process ever
// started that could have adopted the row, and it stayed STARTING.
func TestTheDeployerSettlesItsOwnDeploymentThatKeepsItsTask(t *testing.T) {
	h := ownRelease(t)
	h.nodes.Set(func() { h.nodes.Keeps = true })
	h.ship(selfApp, "1.0.1")
	rows := h.deployments(selfApp)
	if got := h.state(selfApp); got != "1.0.1 ACTIVE" || rows[0].FinishedAt == nil || rows[1].Status != "DECOMMISSIONED" {
		t.Fatalf("it is %q, the one before %s", got, rows[1].Status)
	}
	mustContain(t, deref(rows[0].Detail), "task kept")
	h.wantEvents("DeploymentActive", 1)
	if p := h.events.named("DeploymentActive")[0].Payload; p["version"] != "1.0.1" || p["containerName"] != selfSvc {
		t.Fatalf("%v", p)
	}

	// A start afterwards has nothing to adopt, and the worker goes on.
	h.newProcess()
	h.e.SweepInFlight(h.ctx)
	h.drain()
	h.ship("other", "1.0.1")
	if h.state(selfApp) != "1.0.1 ACTIVE" || h.state("other") != "1.0.1 ACTIVE" {
		t.Fatalf("%q, %q", h.state(selfApp), h.state("other"))
	}
	h.wantEvents("DeploymentActive", 2)
}

// A process that is stopped before it has settled the row leaves it to the next one, which announces it once.
func TestAKeptDeploymentOfTheDeployerThatAStopInterruptedIsAdopted(t *testing.T) {
	h := ownRelease(t)
	h.nodes.Set(func() { h.nodes.Keeps, h.nodes.Outcome = true, nodescontrol.OutcomePending })
	before := len(h.nodes.Defined())
	h.takeRelease(selfApp, "1.0.1")
	p := h.work()
	waitFor(t, func() bool { return len(h.nodes.Defined()) > before })
	p.end(t)
	h.wantEvents("DeploymentActive", 0)
	h.nodes.Finish(h.nodes.ID(selfSvc), nodescontrol.OutcomeHealthy)
	h.newProcess()
	h.e.SweepInFlight(h.ctx)
	h.drain()
	if got := h.state(selfApp); got != "1.0.1 ACTIVE" {
		t.Fatalf("it is %q: %s", got, deref(h.deployments(selfApp)[0].Detail))
	}
	h.wantEvents("DeploymentActive", 1)
}
