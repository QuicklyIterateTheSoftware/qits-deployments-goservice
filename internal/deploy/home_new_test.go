package deploy

// qits-5767: a new platform has nodes-control before its first deployment. Its bootstrap has started some
// services by hand, as qits_<name>.

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

// byHand puts the copy of an application that a bootstrap starts, with the label that it gives it.
func (h *harness) byHand(app string) (copy string) {
	h.t.Helper()
	copy = "qits_dev-" + app
	h.docker.Put(copy, &fakeSvc{Image: "x/" + app + ":1.0.0", Tasks: "Running", Replicas: 1,
		Labels: map[string]string{domain.LabelApplication: "dev:" + app}})
	return copy
}

// newAtNodes switches the setting on, for a new process.
func (h *harness) newAtNodes() {
	h.t.Helper()
	h.newServices = homes.Nodes
	h.runsAs(selfSvc)
}

func (h *harness) writesOf(services ...string) (out []string) {
	for _, s := range services {
		out = append(out, h.dockerWrites(s)...)
	}
	return out
}

func (h *harness) rows() (out []string) {
	for _, home := range h.driver.Nodes.Homes.All() {
		out = append(out, home.Service+" "+string(home.State))
	}
	return out
}

func (h *harness) isNow(app, want string) {
	h.t.Helper()
	if got := h.state(app); got != want {
		h.t.Fatalf("%s is %q, want %q: %s", app, got, want, deref(h.deployments(app)[0].Detail))
	}
}

func TestTheHomeOfAServiceThatIsNotThereYet(t *testing.T) {
	for _, c := range []struct {
		name    string
		setting homes.State
		copy    bool
		calls   []string
		writes  []string // the docker commands, by their first two words and the last
		rows    []string
	}{
		{"nodes", homes.Nodes, false, []string{"PUT"}, nil, []string{"dev-a nodes"}},
		{"nodes, with a hand-started copy", homes.Nodes, true, []string{"POST takeover", "DELETE", "PUT"}, nil, []string{"dev-a nodes"}},
		{"without the setting", "", false, nil, []string{"create dev-a"}, nil},
		{"without the setting, with a copy", "", true, nil, []string{"rm qits_dev-a", "create dev-a"}, nil},
		{"docker", homes.Docker, true, nil, []string{"rm qits_dev-a", "create dev-a"}, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.newServices = c.setting
			h.runsAs(selfSvc)
			if c.copy {
				h.byHand("a")
			}
			h.spec("1.0.0", plain)
			h.announce(rel{app: "a", version: "1.0.0"})
			h.isNow("a", "1.0.0 ACTIVE")
			h.nodesCalled(c.calls...)
			var writes []string
			for _, call := range h.docker.CallsLike("service") {
				for _, s := range []string{"qits_dev-a", "dev-a"} {
					if (call[1] == "rm" || call[1] == "create" || call[1] == "update") && slices.Contains(call, s) {
						writes = append(writes, call[1]+" "+s)
						break
					}
				}
			}
			if !slices.Equal(writes, c.writes) || !slices.Equal(h.rows(), c.rows) {
				t.Fatalf("docker was asked %q, want %q; the homes are %q, want %q", writes, c.writes, h.rows(), c.rows)
			}
			if h.docker.Service("qits_dev-a") != nil || h.docker.Service("dev-a") == nil || len(h.nodes.beside) > 0 {
				t.Fatalf("the copy is still there, or was when its successor was made: %q", h.nodes.beside)
			}
			h.spec("2.0.0", plain)
			h.announce(rel{app: "a", version: "2.0.0"})
			h.isNow("a", "2.0.0 ACTIVE")
		})
	}
}

// With the setting, a service that is there stays where it is, and so does its next deployment.
func TestTheSettingMovesNoServiceThatIsThere(t *testing.T) {
	h := newHarness(t)
	h.newAtNodes()
	h.atDocker("a")
	h.spec("2.0.0", plain)
	h.announce(rel{app: "a", version: "2.0.0"})
	h.isNow("a", "2.0.0 ACTIVE")
	h.nodesCalled()
	if h.updates("a") != 1 || len(h.rows()) != 0 {
		t.Fatalf("%d updates, homes %q", h.updates("a"), h.rows())
	}
}

// The process ends, or nodes-control goes away, before and after each call that a first deployment makes.
func TestAFirstDeploymentThatBreaksOffAnywhereEnds(t *testing.T) {
	type fault struct {
		name string
		at   func(h *harness, call int, cancel func())
	}
	hook := func(call int, do func()) func(int) {
		return func(n int) {
			if n == call {
				do()
			}
		}
	}
	for _, f := range []fault{
		{"the process ends before", func(h *harness, call int, cancel func()) { h.nodes.before = hook(call, cancel) }},
		{"the process ends after", func(h *harness, call int, cancel func()) { h.nodes.after = hook(call, cancel) }},
		{"nodes-control goes away before", func(h *harness, call int, _ func()) {
			h.nodes.before = hook(call, func() { h.nodes.down = true })
		}},
		{"nodes-control goes away after", func(h *harness, call int, _ func()) {
			h.nodes.after = hook(call, func() { h.nodes.down = true })
		}},
	} {
		t.Run(f.name, func(t *testing.T) {
			seen := map[string]bool{}
			for call := 1; ; call++ {
				h := newHarness(t)
				h.newAtNodes()
				h.byHand("a")
				h.spec("1.0.0", plain)
				background := h.ctx
				ctx, cancel := context.WithCancel(background)
				f.at(h, call, cancel)
				h.ask(h.input(rel{app: "a", version: "1.0.0"}))
				h.ctx = ctx
				h.drain()
				h.ctx = background
				cancel()
				reached := h.nodes.asked >= call
				h.nodes.set(func() { h.nodes.before, h.nodes.after, h.nodes.down = nil, nil, false })
				seen[strings.Join(h.rows(), ", ")] = true

				h.runsAs(selfSvc) // the next process, which has only the tables
				clear(h.e.heldRedeploys)
				for range 5 {
					h.driver.FinishMoves(h.ctx)
					h.e.SweepInFlight(h.ctx)
					h.e.CheckNodes(h.ctx)
					h.e.RetryRedeploys(h.ctx)
					h.drain()
				}
				at := fmt.Sprintf("%s call %d", f.name, call)
				if got := h.state("a"); got != "1.0.0 ACTIVE" {
					t.Fatalf("%s: a is %q: %s; homes %q", at, got, deref(h.deployments("a")[0].Detail), h.rows())
				}
				if rows := h.rows(); !slices.Equal(rows, []string{"dev-a nodes"}) || h.docker.Service("qits_dev-a") != nil {
					t.Fatalf("%s: homes %q, copy %v", at, rows, h.docker.Service("qits_dev-a"))
				}
				if wrote := h.writesOf("dev-a", "qits_dev-a"); len(wrote) > 0 || len(h.nodes.beside) > 0 {
					t.Fatalf("%s: docker was asked %q; beside its copy were made %q", at, wrote, h.nodes.beside)
				}
				if n := len(h.nodes.defined()); n != 1 || len(h.nodes.services) != 1 {
					t.Fatalf("%s: %d generations of %d services", at, n, len(h.nodes.services))
				}
				if !reached {
					break
				}
			}
			for _, want := range []string{"dev-a nodes, qits_dev-a taking-over", "dev-a nodes, qits_dev-a removing", "dev-a nodes"} {
				if !seen[want] {
					t.Errorf("it never broke off with the homes %q, only with %v", want, seen)
				}
			}
		})
	}
}

// What is stored between two calls, where no call shows it.
func TestAFirstDeploymentGoesOnFromEachStoredStep(t *testing.T) {
	const id, twin = "11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222"
	for _, c := range []struct {
		name string
		at   func(h *harness)
	}{
		{"the home is stored", func(h *harness) { h.byHand("a") }},
		{"the copy was taken over", func(h *harness) {
			h.byHand("a")
			h.nodes.services[twin] = &nodeService{name: "qits_dev-a", application: "dev:a"}
			h.nodes.label("qits_dev-a", twin)
			if err := h.driver.Nodes.Homes.Set(h.ctx, homes.Home{Service: "qits_dev-a", Application: h.appID("a"), State: homes.Nodes, ID: twin}); err != nil {
				h.t.Fatal(err)
			}
		}},
		{"the copy is gone", func(*harness) {}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.newAtNodes()
			h.home("a", homes.Nodes, id)
			c.at(h)
			h.spec("1.0.0", plain)
			row := h.seedDeployment(depSeed{app: "a", status: "STARTING", version: "1.0.0", container: "dev-a"})
			h.seedRequest(reqSeed{app: "a", version: "1.0.0", repo: "repo-a", settled: true, depID: row.ID})
			h.runsAs(selfSvc)
			h.e.SweepInFlight(h.ctx)
			h.drain()
			h.isNow("a", "1.0.0 ACTIVE")
			if h.docker.Service("qits_dev-a") != nil || !slices.Equal(h.rows(), []string{"dev-a nodes"}) || len(h.nodes.beside) > 0 {
				t.Fatalf("homes %q", h.rows())
			}
		})
	}
}

func TestACopyThatMayNotGoStays(t *testing.T) {
	for _, c := range []struct {
		name, app, why string
		breaks         func(h *harness)
		calls          []string
	}{
		{"it has no label", "a", "its label qits.platform.deployments.application is \"\"", func(h *harness) {
			delete(h.docker.Services["qits_dev-a"].Labels, domain.LabelApplication)
		}, nil},
		{"the homes are in it", resources.PrivatePostgresApp, "move it to nodes first", func(*harness) {}, nil},
		{"it would remove it", "nodes-control", "move it to nodes first", func(*harness) {}, nil},
		{"the takeover fails", "a", "the takeover failed: the health check said no", func(h *harness) {
			h.nodes.outcome = nodescontrol.OutcomeFailed
		}, []string{"POST takeover", "POST handback"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.newAtNodes()
			copy := h.byHand(c.app)
			c.breaks(h)
			h.spec("1.0.0", plain)
			h.announce(rel{app: c.app, version: "1.0.0"})
			h.isNow(c.app, "1.0.0 FAILED")
			mustContain(t, deref(h.deployments(c.app)[0].Detail), c.why)
			h.nodesCalled(c.calls...)
			if h.docker.Service(copy) == nil || h.driver.HomeOf(copy).State != homes.Docker || h.homeOf(c.app).State != homes.Docker {
				t.Fatalf("homes %q", h.rows())
			}
			if wrote := h.writesOf("dev-"+c.app, copy); len(wrote) > 0 {
				t.Fatalf("docker was asked %q", wrote)
			}
			// The copy serves, and is of the version. It is not the deployment.
			h.e.Observer.ObserveOnce(h.ctx)
			h.isNow(c.app, "1.0.0 FAILED")
			in := h.input(rel{app: c.app, version: "1.0.0"})
			in.state = &releaseState{recorded: []store.ListRequestsOfReleaseRow{{ApplicationName: c.app, EnvironmentID: &h.env.ID, Interrupted: true}}}
			if why := h.e.unsettledDeployment(h.ctx, in, []store.PdEnvironment{h.env}); why != "" {
				t.Fatalf("it counts as deployed: %s", why)
			}
			// It goes on once that is put right.
			if c.app == "a" {
				h.nodes.set(func() { h.nodes.outcome = nodescontrol.OutcomeHealthy })
				h.docker.Services[copy].Labels = map[string]string{domain.LabelApplication: h.appID("a")}
				h.spec("1.0.1", plain)
				h.announce(rel{app: "a", version: "1.0.1"})
				h.isNow("a", "1.0.1 ACTIVE")
			}
		})
	}
}

// ---------------------------------------------------------------- the move without a deployment

func TestAHandStartedServiceMovesWithoutADeployment(t *testing.T) {
	h := newHarness(t)
	h.newAtNodes()
	copy := h.byHand("a")
	before, err := h.e.MoveHome(h.ctx, h.appID("a"), homes.Nodes, "the bootstrap")
	if err != nil || before.Home.String() != "docker" || before.ApplicationName != "a" || deref(before.EnvironmentName) != "dev" {
		t.Fatalf("%+v, %v", before, err)
	}
	if _, err := h.e.MoveHome(h.ctx, h.appID("a"), homes.Nodes, "again"); err != nil { // before the first is done
		t.Fatal(err)
	}
	h.drain()
	home := h.homeOf("a")
	if home.Service != copy || home.State != homes.Nodes || home.Application != h.appID("a") || home.ChangedBy != "the bootstrap" {
		t.Fatalf("%+v", home)
	}
	h.nodesCalled("POST takeover")
	if now, err := h.e.MoveHome(h.ctx, h.appID("a"), homes.Nodes, "x"); err != nil || now.Home.String() != "nodes" {
		t.Fatalf("%+v, %v", now, err)
	}
	h.drain()
	h.nodesCalled("POST takeover")

	// Its first deployment updates it in place: it keeps its name.
	h.spec("1.0.0", plain)
	h.announce(rel{app: "a", version: "1.0.0"})
	h.isNow("a", "1.0.0 ACTIVE")
	h.nodesCalled("POST takeover", "PUT")
	if d := h.nodes.defined()[0]; d.Name != copy || h.homeOf("a").ID != home.ID || h.docker.Service("dev-a") != nil {
		t.Fatalf("it was defined as %s, the home is %+v", d.Name, h.homeOf("a"))
	}
	if wrote := h.writesOf("dev-a", copy); len(wrote) > 0 {
		t.Fatalf("docker was asked %q", wrote)
	}
}

func TestAHandStartedServiceGoesBackToDocker(t *testing.T) {
	h := newHarness(t)
	h.byHand("a")
	for _, to := range []homes.State{homes.Nodes, homes.Docker} {
		if _, err := h.e.MoveHome(h.ctx, h.appID("a"), to, "x"); err != nil {
			t.Fatal(err)
		}
		h.drain()
		if got := h.homeOf("a").State; got != to {
			t.Fatalf("it is at %s, want %s", got, to)
		}
	}
	h.nodesCalled("POST takeover", "POST handback")
}

func TestAMoveOfAHandStartedServiceIsRefused(t *testing.T) {
	for _, c := range []struct {
		name, why string
		status    int
		breaks    func(h *harness)
	}{
		{"it has no label", "its label", 409, func(h *harness) { h.docker.Services["qits_dev-a"].Labels = map[string]string{} }},
		{"there are two of it", "which one to move is not clear", 409, func(h *harness) {
			h.docker.Put("dev-other", &fakeSvc{Labels: map[string]string{domain.LabelApplication: h.appID("a")}})
		}},
		{"its deployment is under way", "a move waits for it", 409, func(h *harness) {
			h.seedDeployment(depSeed{app: "a", status: "QUEUED", version: "1.0.0"})
		}},
		{"there is none", "nothing has ever been deployed", 404, func(h *harness) { delete(h.docker.Services, "qits_dev-a") }},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.byHand("a")
			c.breaks(h)
			_, err := h.e.MoveHome(h.ctx, h.appID("a"), homes.Nodes, "x")
			if statusOf(t, err) != c.status {
				t.Fatal(err)
			}
			mustContain(t, err.Error(), c.why)
			h.e.moveToNodes(h.ctx, h.appID("a"), "x") // the same on the worker
			h.nodesCalled()
			if len(h.rows()) != 0 {
				t.Fatalf("homes %q", h.rows())
			}
		})
	}
}

// The platform was set up again with its volumes: the homes are of the services of before.
func TestAHandStartedServiceOfASecondLifeIsTakenOverAnew(t *testing.T) {
	const old = "11111111-1111-4111-8111-111111111111"
	h := newHarness(t)
	h.newAtNodes()
	h.served("a", "0.9.0")
	h.home("a", homes.Nodes, old)
	h.byHand("a")
	h.nodes.set(func() { h.nodes.services[old] = &nodeService{name: "dev-a", ending: true} })
	if _, err := h.e.MoveHome(h.ctx, h.appID("a"), homes.Nodes, "x"); statusOf(t, err) != 409 || !strings.Contains(err.Error(), "wait until it is gone") {
		t.Fatal(err)
	}
	h.nodes.set(func() { delete(h.nodes.services, old) })
	if _, err := h.e.MoveHome(h.ctx, h.appID("a"), homes.Nodes, "x"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	if home := h.homeOf("a"); home.ID == old || home.State != homes.Nodes || !slices.Equal(h.rows(), []string{"qits_dev-a nodes"}) {
		t.Fatalf("%+v, homes %q", home, h.rows())
	}
	h.nodesCalled("POST takeover")
	h.spec("1.0.0", plain)
	h.announce(rel{app: "a", version: "1.0.0"})
	h.isNow("a", "1.0.0 ACTIVE")

	// One that is not moved, but deployed: its copy goes, and it gets a new id.
	h.home("b", homes.Nodes, old)
	h.byHand("b")
	h.announce(rel{app: "b", version: "1.0.0"})
	h.isNow("b", "1.0.0 ACTIVE")
	if home := h.homeOf("b"); home.ID == old || h.docker.Service("qits_dev-b") != nil || h.docker.Service("dev-b") == nil {
		t.Fatalf("%+v", home)
	}
}

// ---------------------------------------------------------------- a new id

func TestAServiceThatEndedAtNodesControlGetsANewID(t *testing.T) {
	for _, c := range []struct {
		name  string
		ends  func(h *harness, id string)
		state string
		same  bool
	}{
		{"it was removed there", func(h *harness, id string) {
			delete(h.docker.Services, "dev-a")
			h.nodes.set(func() { delete(h.nodes.services, id) })
		}, "2.0.0 ACTIVE", false},
		{"it is being removed there", func(h *harness, id string) {
			delete(h.docker.Services, "dev-a")
			asked := 0
			h.nodes.set(func() {
				h.nodes.services[id].ending = true
				h.nodes.before = func(int) {
					if asked++; asked == 4 {
						delete(h.nodes.services, id) // the manager has confirmed it
					}
				}
			})
		}, "2.0.0 ACTIVE", false},
		{"docker lost it, and nodes-control knows it", func(h *harness, _ string) {
			delete(h.docker.Services, "dev-a")
		}, "2.0.0 ACTIVE", true},
		{"it was handed back there", func(h *harness, id string) {
			h.nodes.label("dev-a", "")
			h.nodes.set(func() { delete(h.nodes.services, id) })
		}, "2.0.0 FAILED", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			id := h.atNodes("a")
			c.ends(h, id)
			h.spec("2.0.0", plain)
			h.announce(rel{app: "a", version: "2.0.0"})
			h.isNow("a", c.state)
			if home := h.homeOf("a"); (home.ID == id) != c.same || home.State != homes.Nodes {
				t.Fatalf("%+v, the id was %s", home, id)
			}
			if wrote := h.dockerWrites("dev-a"); len(wrote) > 0 {
				t.Fatalf("docker was asked %q", wrote)
			}
		})
	}
}

// While the old one ends its name is taken, so the deployment waits for it, beside the worker.
func TestADeploymentWaitsUntilTheServiceOfBeforeHasEnded(t *testing.T) {
	h := newHarness(t)
	id := h.atNodes("a")
	delete(h.docker.Services, "dev-a")
	h.nodes.set(func() { h.nodes.services[id].ending = true })
	h.spec("2.0.0", plain)
	h.announce(rel{app: "a", version: "2.0.0"})
	h.isNow("a", "2.0.0 QUEUED")
	if h.e.CheckNodes(h.ctx) {
		t.Fatal("it is tried again although the service still ends")
	}
	h.nodes.set(func() { delete(h.nodes.services, id) })
	if !h.e.CheckNodes(h.ctx) {
		t.Fatal("it is not tried again")
	}
	h.e.RetryRedeploys(h.ctx)
	h.drain()
	h.isNow("a", "2.0.0 ACTIVE")
	if h.homeOf("a").ID == id {
		t.Fatal("it has the id of before")
	}
}

// ---------------------------------------------------------------- the deployer itself

// The hand-started deployer is taken over and deployed for the first time. Until the old process ends there
// are two.
func TestTheHandStartedDeployerIsUpdatedInPlaceByTwoProcesses(t *testing.T) {
	h := newHarness(t)
	h.newServices = homes.Nodes
	copy := h.byHand(selfApp)
	h.runsAs(copy)
	h.e.moveToNodes(h.ctx, h.appID(selfApp), "x")
	h.nodesCalled("POST takeover")
	background := h.ctx
	ctx, stop := context.WithCancel(background)
	h.nodes.set(func() {
		h.nodes.outcome = nodescontrol.OutcomePending
		h.nodes.after = func(int) {
			if h.nodes.calls[len(h.nodes.calls)-1] == "PUT" {
				stop() // the update ends the old process
			}
		}
	})
	h.spec(vNew, "routes: /deployments\nupdate_order: stop-first\n")
	h.ask(h.input(rel{app: selfApp, version: vNew}))
	h.ctx = ctx
	h.drain()
	h.ctx = background
	h.isNow(selfApp, vNew+" STARTING")
	h.nodesCalled("POST takeover", "PUT")
	older := h.driver
	id := h.driver.HomeOf(selfSvc).ID

	h.nodes.finish(id, nodescontrol.OutcomeHealthy)
	h.runsAs(copy)
	h.e.SweepInFlight(h.ctx)
	h.drain()
	h.isNow(selfApp, vNew+" ACTIVE")
	h.nodesCalled("POST takeover", "PUT")
	// The new one deploys a service for the first time. The old one, which does not know that, ends its moves.
	h.nodes.set(func() { h.nodes.outcome = nodescontrol.OutcomeHealthy })
	h.byHand("a")
	h.spec("1.0.0", plain)
	h.announce(rel{app: "a", version: "1.0.0"})
	h.isNow("a", "1.0.0 ACTIVE")
	calls := h.nodes.called()
	older.FinishMoves(h.ctx)
	h.nodesCalled(calls...)
	h.runsAs(copy)
	if got := h.rows(); !slices.Equal(got, []string{"dev-a nodes", copy + " nodes"}) || h.docker.Service(copy) == nil {
		t.Fatalf("homes %q", got)
	}
	if wrote := h.writesOf(copy, selfSvc, "dev-a", "qits_dev-a"); len(wrote) > 0 {
		t.Fatalf("docker was asked %q", wrote)
	}
}

// Its copy is never removed, also when it was not taken over.
func TestTheHandStartedDeployerIsNeverRemoved(t *testing.T) {
	h := newHarness(t)
	h.newServices = homes.Nodes
	copy := h.byHand(selfApp)
	h.runsAs(copy)
	h.spec(vNew, "routes: /deployments\nupdate_order: stop-first\n")
	h.announce(rel{app: selfApp, version: vNew})
	h.nodesCalled()
	if h.docker.Service(copy) == nil || len(h.rows()) != 0 || len(h.applied(copy)) != 1 {
		t.Fatalf("homes %q, updated in place %d times", h.rows(), len(h.applied(copy)))
	}
}

// The bootstrap starts nodes-control under its final name.
func TestAServiceThatWasStartedUnderItsFinalNameMoves(t *testing.T) {
	h := newHarness(t)
	h.newAtNodes()
	h.byHand("nodes-control")
	h.docker.Services["dev-nodes-control"] = h.docker.Services["qits_dev-nodes-control"]
	delete(h.docker.Services, "qits_dev-nodes-control")
	if _, err := h.e.MoveHome(h.ctx, h.appID("nodes-control"), homes.Nodes, "x"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	h.spec("1.0.0", plain)
	h.announce(rel{app: "nodes-control", version: "1.0.0"})
	h.isNow("nodes-control", "1.0.0 ACTIVE")
	h.nodesCalled("POST takeover", "PUT")
	if wrote := h.dockerWrites("dev-nodes-control"); len(wrote) > 0 {
		t.Fatalf("docker was asked %q", wrote)
	}
}
