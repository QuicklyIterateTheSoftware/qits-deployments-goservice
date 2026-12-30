package deploy

// qits-5767: a new platform has nodes-control before its first deployment. Its bootstrap has started some
// services by hand, as qits_<name>.

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm/swarmtest"
)

// byHand puts the copy of an application that a bootstrap starts, with the label that it gives it.
func (h *harness) byHand(app string) (copy string) {
	h.t.Helper()
	copy = "qits_dev-" + app
	h.docker.Put(copy, &fakeSvc{Image: "x/" + app + ":1.0.0", Tasks: "Running", Replicas: 1,
		Labels: map[string]string{domain.LabelApplication: "dev:" + app}})
	return copy
}

// newAtNodes is a new process.
func (h *harness) newAtNodes() {
	h.t.Helper()
	h.runsAs(selfSvc)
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
	for name, calls := range map[string][]string{
		"without a copy":           {"PUT"},
		"with a hand-started copy": {"POST takeover", "DELETE", "PUT"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			if len(calls) > 1 {
				h.byHand("a")
			}
			h.spec("1.0.0", plain)
			h.announce(rel{app: "a", version: "1.0.0"})
			h.isNow("a", "1.0.0 ACTIVE")
			h.nodesCalled(calls...)
			if !slices.Equal(h.rows(), []string{"dev-a nodes"}) || h.docker.Service("qits_dev-a") != nil || h.docker.Service("dev-a") == nil || len(h.nodes.Beside) > 0 {
				t.Fatalf("homes %q; the copy is still there, or was when its successor was made: %q", h.rows(), h.nodes.Beside)
			}
			h.spec("2.0.0", plain)
			h.announce(rel{app: "a", version: "2.0.0"})
			h.isNow("a", "2.0.0 ACTIVE")
			h.nodesCalled(append(calls, "PUT")...)
		})
	}
}

// A service that is not at nodes-control is changed by nothing, and named. The others go on.
func TestAServiceThatIsNotAtNodesControlIsChangedByNothing(t *testing.T) {
	h := newHarness(t)
	var logs bytes.Buffer
	h.e.Log = slog.New(slog.NewTextHandler(&logs, nil))
	live := h.atDocker("a")
	h.spec("1.0.0", plain)
	h.atNodes("b")
	for range 3 {
		h.e.Observer.ObserveOnce(h.ctx)
	}
	if n := strings.Count(logs.String(), "level=WARN"); n != 1 || !strings.Contains(logs.String(), "dev-a") || strings.Contains(logs.String(), "dev-b") {
		t.Fatalf("%d warnings: %s", n, logs.String())
	}
	const why = "qits deployments homes move"
	h.spec("2.0.0", plain)
	h.announce(rel{app: "a", version: "2.0.0"})
	h.announce(rel{app: "b", version: "2.0.0"})
	h.isNow("b", "2.0.0 ACTIVE")
	h.isNow("a", "2.0.0 FAILED")
	mustContain(t, deref(h.deployments("a")[0].Detail), why)
	for name, do := range map[string]func() error{
		"restart": func() error { return h.driver.Restart(h.ctx, "dev-a") },
		"scale":   func() error { return h.driver.Scale(h.ctx, "dev-a", 1) },
		"removal": func() error { return h.driver.RemoveService(h.ctx, "dev-a") },
	} {
		if err := do(); err == nil || !strings.Contains(err.Error(), why) {
			t.Errorf("%s: %v", name, err)
		}
	}
	h.nodesCalled("PUT")
	if svc := h.docker.Service("dev-a"); svc.DeploymentID != live || svc.Replicas != 1 {
		t.Fatalf("%+v", svc)
	}
	// Once it is moved, it is deployed as the others.
	h.e.moveToNodes(h.ctx, h.appID("a"), "x")
	h.spec("2.0.1", plain)
	h.announce(rel{app: "a", version: "2.0.1"})
	h.isNow("a", "2.0.1 ACTIVE")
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
		{"the process ends before", func(h *harness, call int, cancel func()) { h.nodes.Before = hook(call, cancel) }},
		{"the process ends after", func(h *harness, call int, cancel func()) { h.nodes.After = hook(call, cancel) }},
		{"nodes-control goes away before", func(h *harness, call int, _ func()) {
			h.nodes.Before = hook(call, func() { h.nodes.Down = true })
		}},
		{"nodes-control goes away after", func(h *harness, call int, _ func()) {
			h.nodes.After = hook(call, func() { h.nodes.Down = true })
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
				reached := h.nodes.Asked >= call
				h.nodes.Set(func() { h.nodes.Before, h.nodes.After, h.nodes.Down = nil, nil, false })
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
				if len(h.nodes.Beside) > 0 {
					t.Fatalf("%s: beside its copy were made %q", at, h.nodes.Beside)
				}
				if n := len(h.nodes.Defined()); n != 1 || len(h.nodes.Services) != 1 {
					t.Fatalf("%s: %d generations of %d services", at, n, len(h.nodes.Services))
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
			h.nodes.Services[twin] = &swarmtest.NodeService{Name: "qits_dev-a", Application: "dev:a"}
			h.nodes.Label("qits_dev-a", twin)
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
			if h.docker.Service("qits_dev-a") != nil || !slices.Equal(h.rows(), []string{"dev-a nodes"}) || len(h.nodes.Beside) > 0 {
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
			h.nodes.Outcome = nodescontrol.OutcomeFailed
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
				h.nodes.Set(func() { h.nodes.Outcome = nodescontrol.OutcomeHealthy })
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
	if d := h.nodes.Defined()[0]; d.Name != copy || h.homeOf("a").ID != home.ID || h.docker.Service("dev-a") != nil {
		t.Fatalf("it was defined as %s, the home is %+v", d.Name, h.homeOf("a"))
	}
}

func TestAMoveOfAHandStartedServiceIsRefused(t *testing.T) {
	for _, c := range []struct {
		name, why string
		status    int
		breaks    func(h *harness)
	}{
		{"it has no label", "its label", 409, func(h *harness) { h.docker.Services["qits_dev-a"].Labels = map[string]string{} }},
		{"there are two of it", "which one to move is not clear", 409, func(h *harness) {
			h.docker.Put("dev-other", &fakeSvc{ByHand: true, Labels: map[string]string{domain.LabelApplication: h.appID("a")}})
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
	h.nodes.Set(func() { h.nodes.Services[old] = &swarmtest.NodeService{Name: "dev-a", Ending: true} })
	if _, err := h.e.MoveHome(h.ctx, h.appID("a"), homes.Nodes, "x"); statusOf(t, err) != 409 || !strings.Contains(err.Error(), "wait until it is gone") {
		t.Fatal(err)
	}
	h.nodes.Set(func() { delete(h.nodes.Services, old) })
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
			h.nodes.Set(func() { delete(h.nodes.Services, id) })
		}, "2.0.0 ACTIVE", false},
		{"it is being removed there", func(h *harness, id string) {
			delete(h.docker.Services, "dev-a")
			asked := 0
			h.nodes.Set(func() {
				h.nodes.Services[id].Ending = true
				h.nodes.Before = func(int) {
					if asked++; asked == 6 {
						delete(h.nodes.Services, id) // the manager has confirmed it
					}
				}
			})
		}, "2.0.0 ACTIVE", false},
		{"docker lost it, and nodes-control knows it", func(h *harness, _ string) {
			delete(h.docker.Services, "dev-a")
		}, "2.0.0 ACTIVE", true},
		{"it was handed back there", func(h *harness, id string) {
			h.nodes.Label("dev-a", "")
			h.nodes.Set(func() { delete(h.nodes.Services, id) })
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
		})
	}
}

// While the old one ends its name is taken, so the deployment waits for it, beside the worker.
func TestADeploymentWaitsUntilTheServiceOfBeforeHasEnded(t *testing.T) {
	h := newHarness(t)
	id := h.atNodes("a")
	delete(h.docker.Services, "dev-a")
	h.nodes.Set(func() { h.nodes.Services[id].Ending = true })
	h.spec("2.0.0", plain)
	h.announce(rel{app: "a", version: "2.0.0"})
	h.isNow("a", "2.0.0 QUEUED")
	if h.e.CheckNodes(h.ctx) {
		t.Fatal("it is tried again although the service still ends")
	}
	h.nodes.Set(func() { delete(h.nodes.Services, id) })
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
	copy := h.byHand(selfApp)
	h.runsAs(copy)
	h.e.moveToNodes(h.ctx, h.appID(selfApp), "x")
	h.nodesCalled("POST takeover")
	background := h.ctx
	ctx, stop := context.WithCancel(background)
	h.nodes.Set(func() {
		h.nodes.Outcome = nodescontrol.OutcomePending
		h.nodes.After = func(int) {
			if h.nodes.Calls[len(h.nodes.Calls)-1] == "PUT" {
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

	h.nodes.Finish(id, nodescontrol.OutcomeHealthy)
	h.runsAs(copy)
	h.e.SweepInFlight(h.ctx)
	h.drain()
	h.isNow(selfApp, vNew+" ACTIVE")
	h.nodesCalled("POST takeover", "PUT")
	// The new one deploys a service for the first time. The old one, which does not know that, ends its moves.
	h.nodes.Set(func() { h.nodes.Outcome = nodescontrol.OutcomeHealthy })
	h.byHand("a")
	h.spec("1.0.0", plain)
	h.announce(rel{app: "a", version: "1.0.0"})
	h.isNow("a", "1.0.0 ACTIVE")
	calls := h.nodes.Called()
	older.FinishMoves(h.ctx)
	h.nodesCalled(calls...)
	h.runsAs(copy)
	if got := h.rows(); !slices.Equal(got, []string{"dev-a nodes", copy + " nodes"}) || h.docker.Service(copy) == nil {
		t.Fatalf("homes %q", got)
	}
}

// Its copy is never removed, also when it was not taken over.
func TestTheHandStartedDeployerIsNeverRemoved(t *testing.T) {
	h := newHarness(t)
	copy := h.byHand(selfApp)
	h.runsAs(copy)
	h.spec(vNew, "routes: /deployments\nupdate_order: stop-first\n")
	h.announce(rel{app: selfApp, version: vNew})
	h.nodesCalled()
	h.isNow(selfApp, vNew+" FAILED")
	mustContain(t, deref(h.deployments(selfApp)[0].Detail), "qits deployments homes move")
	if h.docker.Service(copy) == nil || len(h.rows()) != 0 {
		t.Fatalf("homes %q", h.rows())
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
}
