package deploy

// A version is requested once at nodes-control, whatever breaks off in the middle (qits-5908).

import (
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// changes are what can make the same version another definition, so that nodes-control does not know it again.
var changes = map[string]func(h *harness){
	"another setting": func(h *harness) {
		if _, err := h.q.UpsertSetting(h.ctx, store.UpsertSettingParams{ID: ids.New().String(), ApplicationName: "a", EnvironmentName: "dev", SettingKey: "K", Value: "v", UpdatedAt: time.Now()}); err != nil {
			h.t.Fatal(err)
		}
	},
	"another certificate": func(h *harness) { h.certificate("B2", false) },
}

// breaksOff has version 2.0.0 of a requested, and undecided when the deployer stops waiting. Then change comes.
func (h *harness) breaksOff(change func(h *harness)) (id string) {
	h.t.Helper()
	id = h.atNodes("a")
	h.nodes.set(func() { h.nodes.outcome = nodescontrol.OutcomePending })
	h.certificate("A1", false)
	h.spec("2.0.0", plain+"tls: wildcard\ningress: direct\n")
	h.announce(rel{app: "a", version: "2.0.0"})
	h.isNow("a", "2.0.0 QUEUED")
	if got := h.nodes.defined(); len(got) != 1 || len(got[0].SecretFiles) == 0 {
		h.t.Fatalf("requested %d times, or without a certificate", len(got))
	}
	change(h)
	return id
}

func (h *harness) endedOnce(outcome string) {
	h.t.Helper()
	want, failed, active := "ACTIVE", 0, 1
	if outcome == nodescontrol.OutcomeRolledBack {
		want, failed, active = "ROLLED_BACK", 1, 0
	}
	h.goOn() // and nothing comes after it
	h.isNow("a", "2.0.0 "+want)
	if n := len(h.nodes.defined()); n != 1 {
		h.t.Fatalf("it ran %d times", n)
	}
	h.nodesCalled("PUT")
	h.wantEvents("DeploymentFailed", failed)
	h.wantEvents("DeploymentActive", active)
	reqs := h.requests("a")
	if len(h.deployments("a")) != 2 || reqs[0].Version != "2.0.0" || deref(reqs[0].DeploymentID) != h.deployments("a")[0].ID {
		h.t.Fatalf("%+v", reqs)
	}
}

func TestADecidedVersionIsNotRequestedAgain(t *testing.T) {
	for _, outcome := range []string{nodescontrol.OutcomeRolledBack, nodescontrol.OutcomeHealthy} {
		for name, goesOn := range map[string]func(h *harness, id string){
			"the same process": func(h *harness, id string) {
				h.nodes.finish(id, outcome)
				h.goOn()
			},
			"a new process": func(h *harness, id string) {
				h.nodes.finish(id, outcome)
				h.nextProcess()
			},
			"a new process before the verdict": func(h *harness, id string) {
				h.nextProcess()
				h.isNow("a", "2.0.0 QUEUED")
				h.nodes.finish(id, outcome)
				h.goOn()
			},
			"both are away, and it is long ago": func(h *harness, id string) {
				if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment SET created_at = created_at - interval '3 hours'"); err != nil {
					h.t.Fatal(err)
				}
				h.nodes.set(func() { h.nodes.down = true })
				h.nextProcess()
				h.isNow("a", "2.0.0 QUEUED")
				h.nodes.set(func() { h.nodes.down = false })
				h.nodes.finish(id, outcome)
				h.nextProcess()
			},
		} {
			for what, change := range changes {
				t.Run(outcome+", "+what+": "+name, func(t *testing.T) {
					h := newHarness(t)
					goesOn(h, h.breaksOff(change))
					h.endedOnce(outcome)
				})
			}
		}
	}
}

// The answer to the request is lost, and by the next try the version has failed.
func TestAVersionThatIsDecidedBetweenTwoTriesIsNotRequestedAgain(t *testing.T) {
	h := newHarness(t)
	h.atNodes("a")
	h.nodes.set(func() { h.nodes.lose, h.nodes.outcome = true, nodescontrol.OutcomeRolledBack })
	h.spec("2.0.0", plain)
	h.announce(rel{app: "a", version: "2.0.0"})
	h.endedOnce(nodescontrol.OutcomeRolledBack)
}

// A deployer or nodes-control of before has requested it twice: the last try counts.
func TestAnOlderTryOfADeploymentIsNoVerdict(t *testing.T) {
	h := newHarness(t)
	id := h.breaksOff(changes["another setting"])
	dep := h.deployments("a")[0].ID
	h.nodes.set(func() {
		s := h.nodes.services[id]
		s.results[0].Outcome = nodescontrol.OutcomeRolledBack
		s.results = append([]nodescontrol.Result{{Generation: 3, Operation: "deploy", Deployment: &dep, Outcome: "pending"}}, s.results...)
	})
	h.goOn()
	h.isNow("a", "2.0.0 QUEUED")
	h.nodes.finish(id, nodescontrol.OutcomeHealthy)
	h.goOn()
	h.endedOnce(nodescontrol.OutcomeHealthy)
}

// What nodes-control did to a service under a deployment is no request of its definition.
func TestATakeoverIsNoResultOfADeployment(t *testing.T) {
	h := newHarness(t)
	id := h.atNodes("a")
	h.nodes.set(func() { h.nodes.down = true })
	h.spec("2.0.0", plain)
	h.announce(rel{app: "a", version: "2.0.0"})
	dep := h.deployments("a")[0].ID
	h.nodes.set(func() {
		h.nodes.down = false
		s := h.nodes.services[id]
		s.results = append([]nodescontrol.Result{{Generation: 2, Operation: nodescontrol.OperationTakeover, Deployment: &dep, Outcome: nodescontrol.OutcomeHealthy}}, s.results...)
	})
	h.goOn()
	h.endedOnce(nodescontrol.OutcomeHealthy)
}

// A resolver that is put back has the healthy result of its own time, and is requested all the same.
func TestAResolverIsPutBackAlthoughItsResultIsDecided(t *testing.T) {
	h := newHarness(t)
	h.atNodes(resolverApp)
	h.nodes.set(func() {
		h.nodes.outcome = nodescontrol.OutcomeFailed
		h.nodes.after = func(int) {
			if len(h.nodes.bodies) == 1 {
				h.nodes.outcome = nodescontrol.OutcomeHealthy
			}
		}
	})
	h.spec("1.0.0", plain)
	h.spec("2.0.0", plain)
	h.announce(rel{app: resolverApp, version: "2.0.0"})
	d := h.deployments(resolverApp)
	mustContain(t, deref(d[0].Detail), "[rolled back: ")
	h.nodesCalled("PUT", "PUT")
	if got := h.nodes.defined(); len(got) != 2 || got[0].Deployment != d[0].ID || got[1].Deployment != d[1].ID {
		t.Fatalf("%d requests", len(got))
	}
}
