package deploy

// Two swarms, one of them silent (qits-5935).

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicingress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm/swarmtest"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// The swarm of b and d has been silent for 10 minutes. Everything else is deployed, and nothing there is given up.
func TestASilentSwarmHoldsUpNoDeploymentElsewhere(t *testing.T) {
	h := newHarness(t)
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

// The other way round: the platform's own swarm is silent, and neither the volumes of b nor a hand-started copy are looked
// for there.
func TestADeploymentElsewhereDoesNotWaitForThePlatformsOwnSwarm(t *testing.T) {
	for name, volumes := range map[string]string{"without a volume": "", "with a volume": "volumes: private:data:/data\n"} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			other := h.docker.Elsewhere("swarm-2", "workstation")
			h.atNodes("a")
			other.Put("dev-b", h.running100("b"))
			h.docker.Silent(time.Now().Add(-10 * time.Minute))
			h.spec("2.0.0", "renamed_from: old\n"+volumes+plain)
			h.announce(rel{app: "b", version: "2.0.0"})
			h.isNow("b", "2.0.0 ACTIVE")
			h.spec("3.0.0", plain)
			h.announce(rel{app: "a", version: "3.0.0"})
			h.isNow("a", "3.0.0 QUEUED")
		})
	}
}

// A predecessor that was stopped for a successor that fails comes back where it ran.
func TestAPredecessorIsRestoredInItsOwnSwarm(t *testing.T) {
	h := newHarness(t)
	other := h.docker.Elsewhere("swarm-2", "workstation")
	h.atNodes("a")
	other.Put("dev-b", h.running100("b"))
	h.neverHealthy("2.0.0")
	h.spec("2.0.0", "application: c\nrenamed_from: b\nupdate_order: stop-first\n"+plain)
	h.announce(rel{app: "c", version: "2.0.0"})
	h.isNow("c", "2.0.0 FAILED")
	mustContain(t, deref(h.deployments("c")[0].Detail), "serves under its own name again")
	if home := h.homeOf("b"); home.State != homes.Nodes || home.Swarm != "swarm-2" || other.Service("dev-b") == nil || h.docker.Service("dev-b") != nil {
		t.Fatalf("%+v, there %v", home, other.Service("dev-b") != nil)
	}
}

// Of b nodes-control says nothing at all, so its host is the one on record. That of c, which has no deployment, is not
// known, and so none is free.
func TestTheHostOfAServiceOfWhichNothingIsSaidIsTaken(t *testing.T) {
	h := newHarness(t)
	h.docker.Elsewhere("swarm-2", "workstation")
	h.atNodes("a")
	h.spec("1.0.0", "host: taken\n"+plain)
	h.announce(rel{app: "b", version: "1.0.0"})
	h.isNow("b", "1.0.0 ACTIVE")
	gone := func(app string) {
		home := h.homeOf(app)
		home.Service, home.Application, home.State, home.Swarm = "dev-"+app, domain.ApplicationKeyOf(&h.env.ID, app), homes.Nodes, "swarm-gone"
		home.ID = ids.New().String()
		if err := h.driver.Nodes.Homes.Set(h.ctx, home); err != nil {
			t.Fatal(err)
		}
	}
	gone("b")
	h.spec("2.0.0", "host: taken\n"+plain)
	h.announce(rel{app: "other", version: "2.0.0"})
	h.isNow("other", "2.0.0 FAILED")
	mustContain(t, deref(h.deployments("other")[0].Detail), "`taken` is claimed by both")
	h.spec("3.0.0", "host: free\n"+plain)
	h.announce(rel{app: "other", version: "3.0.0"})
	h.isNow("other", "3.0.0 ACTIVE")

	gone("c")
	h.spec("4.0.0", "host: another\n"+plain)
	h.announce(rel{app: "third", version: "4.0.0"})
	h.isNow("third", "4.0.0 FAILED")
	mustContain(t, deref(h.deployments("third")[0].Detail), "it is not known which host dev-c has")
	h.spec("5.0.0", "host: free\n"+plain) // it has that one already
	h.announce(rel{app: "other", version: "5.0.0"})
	h.isNow("other", "5.0.0 ACTIVE")
}

// silentAfter has a swarm say nothing from when it is asked for a change that begins with command.
func silentAfter(in *swarmtest.Docker, command ...string) {
	in.SetScript(func(args []string) (swarmRes, bool) {
		if len(args) >= len(command) && slices.Equal(args[:len(command)], command) {
			in.Silent(time.Now().Add(-10 * time.Minute))
		}
		return swarmRes{}, false
	})
}

// The swarm falls silent while the result of a version there is awaited.
func TestASwarmThatFallsSilentBeforeTheResultHoldsUpOnlyItsOwn(t *testing.T) {
	h := newHarness(t)
	other := h.docker.Elsewhere("swarm-2", "workstation")
	h.atNodes("a")
	other.Put("dev-b", h.running100("b"))
	silentAfter(other, "service", "update")
	h.nodes.Set(func() { h.nodes.Outcome = "pending" })
	h.spec("2.0.0", plain)
	begun := time.Now()
	h.announce(rel{app: "b", version: "2.0.0"})
	h.isNow("b", "2.0.0 QUEUED")
	mustContain(t, deref(h.deployments("b")[0].Detail), "waiting for nodes-control")
	h.nodes.Set(func() { h.nodes.Outcome = "healthy" })
	h.announce(rel{app: "a", version: "2.0.0"})
	h.isNow("a", "2.0.0 ACTIVE")
	if took := time.Since(begun); took > 10*time.Second {
		t.Errorf("the worker waited for the silent swarm: %s", took)
	}
	other.SetScript(nil)
	other.Silent(time.Time{})
	h.nodes.Finish(h.homeOf("b").ID, "healthy")
	h.goOn()
	h.isNow("b", "2.0.0 ACTIVE")
	if n := len(other.CallsLike("service", "update")); n != 1 {
		t.Errorf("the version was requested %d times", n)
	}
}

// The same while a removal is confirmed: the service is not forgotten before the swarm has said that it is gone.
func TestASwarmThatFallsSilentDuringARemovalForgetsNothing(t *testing.T) {
	h := newHarness(t)
	other := h.docker.Elsewhere("swarm-2", "workstation")
	h.atNodes("a")
	other.Put("dev-b", h.running100("b"))
	silentAfter(other, "service", "rm")
	h.driver.Nodes.Pace.LabelsGone = time.Hour
	if err := h.driver.RemoveService(h.ctx, "dev-b"); err == nil || !strings.Contains(err.Error(), "workstation") {
		t.Errorf("%v", err)
	}
	if home := h.homeOf("b"); home.State != homes.Removing || home.Swarm != "swarm-2" {
		t.Fatalf("%+v", home)
	}
	other.Silent(time.Time{})
	h.goOn()
	if home := h.homeOf("b"); home.State != homes.Docker || other.Service("dev-b") != nil {
		t.Fatalf("%+v", home)
	}
}

// While the platform's own swarm is silent, the hosts of its services stay taken for one elsewhere.
func TestAHostStaysTakenWhileThePlatformsOwnSwarmIsSilent(t *testing.T) {
	for name, unsaid := range map[string]bool{"as it was said last": false, "of a service of which nothing was said": true} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			other := h.docker.Elsewhere("swarm-2", "workstation")
			h.atNodes("first")
			h.spec("1.0.0", "host: taken\n"+plain)
			h.announce(rel{app: "a", version: "1.0.0"})
			h.isNow("a", "1.0.0 ACTIVE")
			other.Put("dev-b", h.running100("b"))
			h.docker.Service("dev-a").Unknown = unsaid
			h.docker.Silent(time.Now().Add(-10 * time.Minute))
			h.spec("2.0.0", "host: taken\n"+plain)
			h.announce(rel{app: "b", version: "2.0.0"})
			h.isNow("b", "2.0.0 FAILED")
			mustContain(t, deref(h.deployments("b")[0].Detail), "`taken` is claimed by both")
			h.spec("3.0.0", "host: free\n"+plain)
			h.announce(rel{app: "b", version: "3.0.0"})
			h.isNow("b", "3.0.0 ACTIVE")
		})
	}
}

// The predecessor comes back also when nodes-control, just then, does not say what its definition needs, or its swarm is
// silent. Nobody else would ask for it again.
func TestAPredecessorIsRestoredOnceItsDefinitionCanBeMade(t *testing.T) {
	for name, silence := range map[string]func(h *harness, other *fakeDocker, on bool){
		"the shares are not said": func(h *harness, _ *fakeDocker, on bool) {
			if on {
				h.nodes.NoShares = true // the swarm asks for the outcome with the lock held
				return
			}
			h.nodes.Set(func() { h.nodes.NoShares = false })
		},
		"its swarm is silent": func(_ *harness, other *fakeDocker, on bool) {
			since := time.Time{}
			if on {
				since = time.Now().Add(-10 * time.Minute)
			}
			other.Silent(since)
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			other := h.docker.Elsewhere("swarm-2", "workstation")
			h.atNodes("a")
			other.Put("dev-b", h.running100("b"))
			h.docker.Outcome = func(image string) (string, string) {
				if strings.HasSuffix(image, "/c:2.0.0") {
					silence(h, other, true)
					return "rollback_completed", "never healthy"
				}
				return "completed", ""
			}
			h.spec("2.0.0", "application: c\nrenamed_from: b\nupdate_order: stop-first\n"+plain)
			h.announce(rel{app: "c", version: "2.0.0"})
			h.isNow("c", "2.0.0 STARTING") // it is settled once b is known to be back
			h.goOn()
			h.isNow("c", "2.0.0 STARTING")
			if other.Service("dev-b") != nil {
				t.Fatal("the test silences nothing")
			}
			silence(h, other, false)
			h.goOn()
			h.isNow("c", "2.0.0 FAILED")
			mustContain(t, deref(h.deployments("c")[0].Detail), "serves under its own name again")
			if home := h.homeOf("b"); home.State != homes.Nodes || home.Swarm != "swarm-2" || other.Service("dev-b") == nil || h.docker.Service("dev-b") != nil {
				t.Fatalf("%+v, there %v", home, other.Service("dev-b") != nil)
			}
			defined := len(h.nodes.Defined())
			if h.goOn(); len(h.nodes.Defined()) != defined {
				t.Error("it was requested twice")
			}
		})
	}
}

// b was removed for c, which failed, and could not be put back as its node was silent. Once b is retired it stays away.
func TestARetiredServiceIsNotPutBack(t *testing.T) {
	h := newHarness(t)
	other := h.docker.Elsewhere("swarm-2", "workstation")
	h.atNodes("a")
	other.Put("dev-b", h.running100("b"))
	h.docker.Outcome = func(image string) (string, string) {
		if strings.HasSuffix(image, "/c:2.0.0") {
			other.Silent(time.Now().Add(-10 * time.Minute))
			return "rollback_completed", "never healthy"
		}
		return "completed", ""
	}
	h.spec("2.0.0", "application: c\nrenamed_from: b\nupdate_order: stop-first\n"+plain)
	h.announce(rel{app: "c", version: "2.0.0"})
	h.isNow("c", "2.0.0 STARTING")
	other.Silent(time.Time{})
	if other.Service("dev-b") != nil || !h.driver.WillRequest("dev-b") {
		t.Fatal("b runs, or is not to be put back")
	}
	if _, err := h.e.Retire(h.ctx, h.appID("b"), nil, "alice"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	h.isNow("b", "1.0.0 DECOMMISSIONED")
	h.goOn()
	if other.Service("dev-b") != nil || h.docker.Service("dev-b") != nil || h.homeOf("b").State == homes.Nodes {
		t.Fatalf("b runs again: %+v", h.homeOf("b"))
	}
	h.isNow("c", "2.0.0 FAILED")
	mustContain(t, deref(h.deployments("c")[0].Detail), "b was retired meanwhile, so it was not restored")
}
