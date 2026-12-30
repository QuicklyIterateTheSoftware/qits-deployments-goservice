package deploy

// Two swarms, one of them silent (qits-5935).

import (
	"context"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicingress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

// The swarm of b and d has been silent for 10 minutes. Everything else is deployed, and nothing there is given up.
func TestASilentSwarmHoldsUpNoDeploymentElsewhere(t *testing.T) {
	h := newHarness(t)
	h.e.HostClaims.Reader = swarm.LastSaid{Driver: h.driver} // as main.go
	other := h.docker.Elsewhere("swarm-2", "workstation")
	const patience = 2 * time.Second
	h.driver.Nodes.Pace.Patience = patience
	h.atNodes("a")
	b := h.running100("b")
	b.Labels[domain.LabelHosts] = "taken"
	other.Put("dev-b", b)
	other.Put("dev-d", h.running100("d"))
	other.Silent(time.Now().Add(-10 * time.Minute))

	h.spec("2.0.0", plain)
	begun := time.Now()
	h.announce(rel{app: "b", version: "2.0.0"})
	h.isNow("b", "2.0.0 QUEUED")
	mustContain(t, deref(h.deployments("b")[0].Detail), "it is not known what runs in the swarm of dev-b, workstation")
	h.announce(rel{app: "a", version: "2.0.0"})
	h.isNow("a", "2.0.0 ACTIVE")
	h.announce(rel{app: "new", version: "2.0.0"})
	h.isNow("new", "2.0.0 ACTIVE")
	h.goOn()
	h.isNow("b", "2.0.0 QUEUED")
	if took := time.Since(begun); took > patience {
		t.Errorf("the worker waited for the silent swarm: %s", took)
	}
	h.nodesCalled("PUT", "PUT")

	// The host of a service there is taken all the same.
	h.spec("3.0.0", "host: taken\n"+plain)
	h.announce(rel{app: "other", version: "3.0.0"})
	h.isNow("other", "3.0.0 FAILED")
	mustContain(t, deref(h.deployments("other")[0].Detail), "`taken` is claimed by both")

	o := &Observer{Engine: h.e}
	for range 2 * strikesToDemote {
		o.ObserveOnce(h.ctx)
	}
	h.isNow("d", "1.0.0 ACTIVE")
	list, err := h.e.Homes(h.ctx)
	if err != nil {
		t.Fatal(err)
	}
	nodes := map[string]string{}
	for _, s := range list {
		nodes[s.ApplicationName] = deref(s.Node)
	}
	if nodes["a"] != "n1" || nodes["b"] != "workstation" || nodes["d"] != "workstation" {
		t.Errorf("%v", nodes)
	}
	if _, err := h.e.Retire(h.ctx, domain.ApplicationKeyOf(&h.env.ID, "d"), nil, "test"); err == nil {
		t.Error("d was retired")
	}

	other.Silent(time.Time{})
	h.goOn()
	h.isNow("b", "2.0.0 ACTIVE")
	if sent := h.nodes.Defined(); sent[len(sent)-1].Swarm != "swarm-2" {
		t.Errorf("b was deployed to %s", sent[len(sent)-1].Swarm)
	}
}

// Without an ingress among the known services, the one in the silent swarm may be it.
func TestAnIngressThatMayBeInASilentSwarmIsNotMissing(t *testing.T) {
	h := newHarness(t)
	other := h.docker.Elsewhere("swarm-2", "workstation")
	h.atNodes("a")
	other.Put("dev-b", h.running100("b"))
	s := &publicingress.Service{Pool: h.pool, Driver: h.driver, Served: func(context.Context) ([]endpoints.Shown, error) { return nil, nil }}
	running := func(want, known bool) {
		t.Helper()
		if _, deployed, err := s.Running(h.ctx); deployed != want || (err == nil) != known {
			t.Fatalf("deployed %v, %v", deployed, err)
		}
	}
	running(false, true)
	other.Silent(time.Now().Add(-10 * time.Minute))
	running(false, false)
	ingress := h.running100("ingress")
	ingress.Labels[domain.LabelPublicIngress] = "true"
	h.docker.Put("dev-ingress", ingress)
	running(true, true)
}
