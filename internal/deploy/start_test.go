package deploy

// qits-5570: a deployer takes up the waiting releases right after its start, also while swarm still
// watches its own update.

import (
	"context"
	"slices"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

// startsUpdated has apps live at 1.0.0 and this process be the version vNew of the deployer, which swarm
// has just started and watches.
func (h *harness) startsUpdated(apps ...string) (own store.PdDeployment) {
	h.t.Helper()
	h.running("", apps...)() // no deployer runs yet
	live := h.served(selfApp, vOld)
	own = h.seedDeployment(depSeed{app: selfApp, status: "STARTING", version: vNew, container: selfSvc})
	h.seedRequest(reqSeed{app: selfApp, version: vNew, repo: "repo-" + selfApp, settled: true, depID: own.ID})
	h.docker.Put(selfSvc, &fakeSvc{Image: "x/" + selfApp + ":" + vNew, DeploymentID: own.ID, TaskDep: own.ID, Tasks: "Running", Replicas: 1,
		UpdateState: "updating", StartedAt: h.docker.Stamp(), Previous: &fakeSvc{Image: "x/" + selfApp + ":" + vOld, DeploymentID: live.ID, Tasks: "Running", Replicas: 1}})
	h.newProcess()
	h.runsAs(selfSvc)
	return own
}

// waiting has a release that the deployer before this one has left.
func (h *harness) waiting(app, version, file string) (event string) {
	h.t.Helper()
	h.spec(version, file)
	return h.seedOrphan(owedSeed{app: app, version: version})
}

// order is the services in the order in which they were updated to another image.
func (h *harness) order() (out []string) {
	for _, c := range h.docker.CallsLike("service", "update") {
		if slices.Contains(c, "--image") {
			out = append(out, strings.TrimPrefix(c[len(c)-1], "dev-"))
		}
	}
	return out
}

func (h *harness) completeAll() {
	h.docker.Mu.Lock()
	h.docker.Outcome = func(string) (string, string) { return "completed", "" }
	h.docker.Mu.Unlock()
}

func TestAStartDeploysTheWaitingReleasesFirstAndTheOldestOfThemFirst(t *testing.T) {
	h := newHarness(t)
	own := h.startsUpdated("a", "b", "c", "d")
	h.completeAll()
	older := h.waiting("a", "1.5.0", plain)
	events := []string{h.waiting("c", "2.0.1", plain), h.waiting("a", "2.0.2", plain), h.waiting("b", "2.0.3", plain)}

	// d is released while the deployer is still busy with its start.
	busy := make(chan struct{})
	h.e.Enqueue(func(context.Context) { <-busy })
	h.works() // without a sweep by the clock
	h.spec("2.0.4", plain)
	fresh := h.takeRelease("d", "2.0.4")
	close(busy)

	h.becomes("d", "2.0.4 ACTIVE")
	if got := h.order(); !slices.Equal(got, []string{"c", "a", "b", "d"}) {
		t.Fatalf("deployed in the order %v", got)
	}
	if s := h.deployment(own.ID).Status; s != "STARTING" {
		t.Fatalf("they waited for the deployer's own verdict: %s", s)
	}
	waitFor(t, func() bool { return owedOutcome(h, fresh) != "" })
	for _, ev := range append(events, fresh) {
		h.wantOutcome(ev, "DISCHARGED")
	}
	h.wantOutcome(older, "SUPERSEDED")
	h.docker.End(selfSvc, "completed", "")
	h.becomes(selfApp, vNew+" ACTIVE")
}

// What stops the deployer, or something it needs to be healthy, waits for the verdict on its own update.
func TestWhatCouldUndoTheDeployersOwnUpdateWaitsForItsVerdict(t *testing.T) {
	const newer = "2026.1117.100000"
	for name, c := range map[string]struct{ app, version, file string }{
		"its next version":                  {selfApp, newer, "routes: /deployments\nupdate_order: stop-first\n"},
		"qits-idp, which stops for a while": {"qits-idp-goservice", "2.0.0", "routes: /idp\nhost: idp\nupdate_order: stop-first\n"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			apps := []string{"a"}
			if c.app != selfApp {
				h.seedProject("p-qits", "qits", false)
				apps = append(apps, c.app)
			}
			own := h.startsUpdated(apps...)
			h.completeAll()
			h.waiting("a", "2.0.1", plain)
			h.waiting(c.app, c.version, c.file)
			h.works()
			h.becomes("a", "2.0.1 ACTIVE")
			h.staysBack(c.app, 0)
			if s := h.deployment(own.ID).Status; s != "STARTING" {
				t.Fatalf("own row %s", s)
			}
			h.docker.End(selfSvc, "completed", "")
			h.begins(c.app, 1)
			if s := h.deployment(own.ID).Status; s != "ACTIVE" {
				t.Fatalf("own row %s", s)
			}
		})
	}
}

// Swarm takes the new deployer back while it deploys. The old version, started again, ends what is
// under way and goes on, and nothing is applied twice.
func TestADeployerTakenBackInTheMiddleLeavesNothingUndoneOrDoneTwice(t *testing.T) {
	h := newHarness(t)
	own := h.startsUpdated("a", "b", "c", "d")
	for i, app := range []string{"a", "b", "c", "d"} {
		h.waiting(app, "2.0."+string(rune('1'+i)), plain)
	}
	stop := h.works()
	h.begins("a", 1)
	h.begins("b", 1)
	stop()
	h.docker.End(selfSvc, "rollback_completed", "task ended")
	applied := h.order()
	h.wantEvents("DeploymentFailed", 0)

	h.newProcess()
	h.runsAs(selfSvc)
	h.completeAll()
	h.works()
	for _, app := range applied { // docker still watches them
		h.docker.End("dev-"+app, "completed", "")
	}
	for i, app := range []string{"a", "b", "c", "d"} {
		h.becomes(app, "2.0."+string(rune('1'+i))+" ACTIVE")
		if n := h.updates(app); n != 1 {
			t.Fatalf("%s was applied %d times", app, n)
		}
	}
	if got := h.order(); !slices.Equal(got, []string{"a", "b", "c", "d"}) {
		t.Fatalf("deployed in the order %v", got)
	}
	if s := h.deployment(own.ID).Status; s != "ROLLED_BACK" {
		t.Fatalf("own row %s", s)
	}
	h.wantEvents("DeploymentFailed", 1)
}

// The hand-over from its first step: the old deployer updates itself with releases behind that, begins
// none of them, and the new one deploys each once.
func TestTheHandOverDeploysWhatWaitedOnceAndOnlyFromTheNewDeployer(t *testing.T) {
	h := newHarness(t)
	h.running("", "a", "b")()
	live := h.served(selfApp, vOld)
	h.docker.Put(selfSvc, &fakeSvc{Image: "x/" + selfApp + ":" + vOld, DeploymentID: live.ID, Tasks: "Running", Replicas: 1,
		UpdateState: "completed", StartedAt: "2026-01-01 00:00:00 +0000 UTC"})
	h.newProcess()
	h.runsAs(selfSvc)
	h.spec(vNew, "routes: /deployments\nupdate_order: stop-first\n")
	h.spec("2.0.1", plain)
	h.spec("2.0.2", plain)
	stopOld := h.works()
	h.takeRelease(selfApp, vNew)
	// qits-5865: releases queued before the self-update starts drain first; releases arriving once
	// the self-update has begun wait in the tables for the new deployer.
	h.begins(selfApp, 1)
	h.takeRelease("b", "2.0.1")
	h.takeRelease("a", "2.0.2")
	h.staysBack("b", 0)
	stopOld()
	if got := h.order(); !slices.Equal(got, []string{selfApp}) {
		t.Fatalf("the old deployer began %v", got)
	}

	h.newProcess()
	h.runsAs(selfSvc)
	h.completeAll()
	h.works()
	h.becomes("a", "2.0.2 ACTIVE")
	h.docker.End(selfSvc, "completed", "")
	h.becomes(selfApp, vNew+" ACTIVE")
	// A look by the clock finds nothing more.
	looked := make(chan struct{})
	h.e.Enqueue(func(ctx context.Context) { h.e.OwedReleaseSweep(ctx); close(looked) })
	<-looked
	if got := h.order(); !slices.Equal(got, []string{selfApp, "b", "a"}) {
		t.Fatalf("deployed in the order %v", got)
	}
	h.wantEvents("DeploymentFailed", 0)
}
