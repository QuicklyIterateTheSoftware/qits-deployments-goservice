package deploy

// qits-5767: what a first deployment through nodes-control must not lose, whatever fails on its way.

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

// onceRemoved does something after the first removal at nodes-control, with its lock held.
func (h *harness) onceRemoved(do func()) {
	done := false
	h.nodes.set(func() {
		h.nodes.after = func(int) {
			if n := len(h.nodes.calls); !done && n > 0 && h.nodes.calls[n-1] == "DELETE" {
				done = true
				do()
			}
		}
	})
}

// goOn is what the ticker does, a few times.
func (h *harness) goOn() {
	for range 5 {
		h.driver.FinishMoves(h.ctx)
		h.e.CheckNodes(h.ctx)
		h.e.RetryRedeploys(h.ctx)
		h.drain()
	}
}

// nextProcess has only the tables.
func (h *harness) nextProcess() {
	h.runsAs(selfSvc)
	clear(h.e.heldRedeploys)
	h.driver.FinishMoves(h.ctx)
	h.e.SweepInFlight(h.ctx)
	h.drain()
	h.goOn()
}

func TestARefusedTryKeepsTheIDThatNodesControlHas(t *testing.T) {
	h := newHarness(t)
	h.newAtNodes()
	copy := h.byHand("a")
	h.onceRemoved(func() { h.nodes.outcome = nodescontrol.OutcomeFailed })
	h.spec("1.0.0", plain)
	h.announce(rel{app: "a", version: "1.0.0"})
	h.isNow("a", "1.0.0 FAILED")
	id := h.homeOf("a").ID
	h.nodes.set(func() { h.nodes.outcome = nodescontrol.OutcomeHealthy })

	h.byHand("a") // the bootstrap once more, and this time without the label
	delete(h.docker.Services[copy].Labels, domain.LabelApplication)
	h.spec("1.0.1", plain)
	h.announce(rel{app: "a", version: "1.0.1"})
	h.isNow("a", "1.0.1 FAILED")
	if h.homeOf("a").ID != id {
		t.Fatalf("the id %s is forgotten, and nodes-control still has it: %q", id, h.rows())
	}
	h.byHand("a")
	h.spec("1.0.2", plain)
	h.announce(rel{app: "a", version: "1.0.2"})
	h.isNow("a", "1.0.2 ACTIVE")

	// While nodes-control does not say, the id stays too. Once it knows none, it goes.
	delete(h.docker.Services, "dev-a")
	h.byHand("a")
	delete(h.docker.Services[copy].Labels, domain.LabelApplication)
	h.nodes.set(func() { h.nodes.down = true })
	h.spec("1.0.3", plain)
	h.announce(rel{app: "a", version: "1.0.3"})
	h.isNow("a", "1.0.3 FAILED")
	if h.homeOf("a").ID != id {
		t.Fatal("the id is forgotten although nodes-control said nothing")
	}
	h.nodes.set(func() { h.nodes.down = false; clear(h.nodes.services) })
	h.spec("1.0.4", plain)
	h.announce(rel{app: "a", version: "1.0.4"})
	h.isNow("a", "1.0.4 FAILED")
	if len(h.rows()) != 0 {
		t.Fatalf("homes %q", h.rows())
	}
}

func TestACopyGoesOnlyWhenNodesControlWouldTakeItsSuccessor(t *testing.T) {
	no := false
	for _, c := range []struct {
		name, state, why string
		says             func(n *fakeNodes)
	}{
		{"there is no room", "FAILED", "no-space: no space available: 512 MiB", func(n *fakeNodes) {
			n.room = &nodescontrol.Room{Code: sp("no-space"), Message: sp("no space available: 512 MiB were asked for")}
		}},
		{"it has no limit", "FAILED", "no-memory-limit", func(n *fakeNodes) { n.room = &nodescontrol.Room{Code: sp("no-memory-limit")} }},
		{"it is too large", "FAILED", "too-large", func(n *fakeNodes) { n.noCompare = "too-large" }},
		{"it is invalid", "FAILED", "invalid-request", func(n *fakeNodes) { n.noCompare = "invalid-request" }},
		{"the name is taken", "FAILED", "it has another service dev-a, other: remove", func(n *fakeNodes) {
			n.services["other"] = &nodeService{name: "dev-a"}
		}},
		{"the definition would fail", "FAILED", "the network x is not there", func(n *fakeNodes) {
			n.comparison = &nodescontrol.Comparison{Found: &no, ReplacesTasks: &no, Problems: []string{"the network x is not there"}}
		}},
		{"the one with the name is ending", "QUEUED", "waiting for nodes-control", func(n *fakeNodes) {
			n.services["other"] = &nodeService{name: "dev-a", ending: true}
		}},
		{"the manager is away", "QUEUED", "waiting for nodes-control", func(n *fakeNodes) { n.noCompare = "node-away" }},
		{"there is room", "ACTIVE", "", func(n *fakeNodes) { n.room = &nodescontrol.Room{Free: true} }},
		{"an older one", "ACTIVE", "", func(*fakeNodes) {}},
		{"the agent is too old", "FAILED", "agent-too-old", func(n *fakeNodes) { n.noCompare = "agent-too-old" }},
		{"the manager is slow", "QUEUED", "no-answer", func(n *fakeNodes) { n.noCompare = "no-answer" }},
		{"there is no comparison", "QUEUED", "the swarm does not answer the agent now", func(n *fakeNodes) {
			n.comparison = &nodescontrol.Comparison{Problem: sp("the swarm does not answer the agent now")}
		}},
		{"there is none, and nothing says why", "QUEUED", "the answer has no comparison", func(n *fakeNodes) {
			n.comparison = &nodescontrol.Comparison{}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.newAtNodes()
			copy := h.byHand("a")
			h.nodes.set(func() { c.says(h.nodes) })
			h.spec("1.0.0", plain)
			h.announce(rel{app: "a", version: "1.0.0"})
			h.isNow("a", "1.0.0 "+c.state)
			if !slices.Contains(h.nodes.replaces, copy) {
				t.Fatalf("it was asked about the removal of %q", h.nodes.replaces)
			}
			if c.state == "ACTIVE" {
				h.nodesCalled("POST takeover", "DELETE", "PUT")
				return
			}
			mustContain(t, deref(h.deployments("a")[0].Detail), c.why)
			h.nodesCalled()
			if h.docker.Service(copy) == nil || len(h.writesOf("dev-a", copy)) > 0 {
				t.Fatal("the copy was changed")
			}
			if c.state == "FAILED" && len(h.rows()) != 0 {
				t.Fatalf("homes %q", h.rows())
			}
			// Once that is over, it goes on.
			h.nodes.set(func() {
				h.nodes.room, h.nodes.noCompare, h.nodes.comparison = nil, "", nil
				clear(h.nodes.services)
			})
			if c.state == "FAILED" {
				h.spec("1.0.1", plain)
				h.announce(rel{app: "a", version: "1.0.1"})
			}
			h.goOn()
			if !strings.HasSuffix(h.state("a"), " ACTIVE") {
				t.Fatalf("it is %s: %s", h.state("a"), deref(h.deployments("a")[0].Detail))
			}
		})
	}
}

// A deployment that gets no comparison gives up in the end, and its copy runs on.
func TestACopyStaysWhenThereIsNoComparisonForTooLong(t *testing.T) {
	h := newHarness(t)
	h.newAtNodes()
	copy := h.byHand("a")
	h.nodes.set(func() { h.nodes.noCompare = "no-answer" })
	h.spec("1.0.0", plain)
	h.announce(rel{app: "a", version: "1.0.0"})
	h.goOn()
	h.isNow("a", "1.0.0 QUEUED")
	h.driver.Nodes.Pace.Unanswered = 0
	h.goOn()
	h.isNow("a", "1.0.0 FAILED")
	mustContain(t, deref(h.deployments("a")[0].Detail), "nodes-control did not say in ")
	mustContain(t, deref(h.deployments("a")[0].Detail), "no-answer")
	h.nodesCalled()
	if h.docker.Service(copy) == nil || len(h.rows()) != 0 {
		t.Fatalf("homes %q", h.rows())
	}
}

// The worker waits a short time for a comparison and once. The next is asked for beside it.
func TestASlowComparisonIsAskedForBesideTheWorker(t *testing.T) {
	h := newHarness(t)
	h.newAtNodes()
	h.byHand("a")
	h.nodes.set(func() { h.nodes.slow = 500 * time.Millisecond })
	h.spec("1.0.0", plain)
	h.announce(rel{app: "a", version: "1.0.0"})
	h.isNow("a", "1.0.0 QUEUED")
	mustContain(t, deref(h.deployments("a")[0].Detail), "no answer within 200ms")
	h.e.RetryRedeploys(h.ctx) // the worker, before anybody asked again
	h.drain()
	if h.nodes.compared != 1 {
		t.Fatalf("it was asked %d times", h.nodes.compared)
	}
	h.nodes.set(func() { h.nodes.comparison = &nodescontrol.Comparison{Problem: sp("not now")} })
	if h.e.CheckNodes(h.ctx) || h.nodes.compared != 2 {
		t.Fatalf("it is tried without an answer, asked %d times", h.nodes.compared)
	}
	h.nodes.set(func() { h.nodes.comparison = nil })
	if !h.e.CheckNodes(h.ctx) {
		t.Fatal("the answer is there, and it is not tried")
	}
	h.e.RetryRedeploys(h.ctx)
	h.drain()
	h.isNow("a", "1.0.0 ACTIVE")
	if h.nodes.compared != 3 {
		t.Fatalf("the worker asked too: %d times", h.nodes.compared)
	}
}

// Without the setting, and where there is no copy, nobody asks.
func TestOnlyTheReplacementOfACopyAsksWhetherThereIsRoom(t *testing.T) {
	for _, setting := range []homes.State{homes.Docker, homes.Nodes} {
		h := newHarness(t)
		h.newServices = setting
		h.runsAs(selfSvc)
		if setting == homes.Docker {
			h.byHand("a")
		}
		h.spec("1.0.0", plain)
		h.announce(rel{app: "a", version: "1.0.0"})
		h.isNow("a", "1.0.0 ACTIVE")
		var stored int
		if err := h.pool.QueryRow(h.ctx, "SELECT count(*) FROM pd_prepared_spec").Scan(&stored); err != nil || stored != 0 || len(h.nodes.replaces) != 0 {
			t.Fatalf("%s: asked %q, %d stored, %v", setting, h.nodes.replaces, stored, err)
		}
	}
}

// A rename is cut over in Docker, and what it stopped comes back there: nodes-control could refuse it.
func TestARenamedPredecessorComesBackInDocker(t *testing.T) {
	h := newRenameHarness(t)
	h.deployPredecessor(idpOnly)
	h.newAtNodes()
	h.docker.ResetCalls()
	h.failConvergence(newSvc, nil)
	d := h.deploySuccessor(newVer, idpOnly+"update_order: stop-first\n")
	mustContain(t, deref(d.Detail), oldApp+" was restored from its last ACTIVE deployment")
	h.nodesCalled()
	if len(h.creates(oldSvc)) != 1 || len(h.rows()) != 0 {
		t.Fatalf("it was made %d times, homes %q", len(h.creates(oldSvc)), h.rows())
	}
}

func TestAResolverComesBackInDocker(t *testing.T) {
	h := newHarness(t)
	h.spec(vOld, "routes: /dns\nexposure: private\n")
	h.spec(vNew, "routes: /dns\nexposure: private\n")
	h.ship(resolverApp, vOld)
	h.newAtNodes()
	h.docker.SetScript(func(args []string) (swarm.CmdResult, bool) {
		refused := args[0] == "service" && args[1] == "create" && strings.HasSuffix(args[len(args)-1], ":"+vNew)
		return failRes("no suitable node"), refused
	})
	h.ship(resolverApp, vNew)
	mustContain(t, deref(h.deployments(resolverApp)[0].Detail), "[rolled back: ")
	h.nodesCalled()
	if h.docker.Service(resolverSvc) == nil || len(h.rows()) != 0 {
		t.Fatalf("homes %q", h.rows())
	}
}

const onVolume = plain + "volumes: private:data:/data\nupdate_order: stop-first\nstop_grace_period: 1s\n"

// tasksOf has docker show tasks of these services that still stop.
func (h *harness) tasksOf(names ...string) {
	h.docker.SetScript(func(args []string) (swarm.CmdResult, bool) {
		if args[0] != "ps" {
			return swarm.CmdResult{}, false
		}
		for _, name := range names {
			if slices.Contains(args, "label=com.docker.swarm.service.name="+name) {
				return outRes("c1\n"), true
			}
		}
		return swarm.CmdResult{}, false
	})
}

func TestANewIDIsRequestedOnlyWhenTheTasksOfBeforeAreGone(t *testing.T) {
	for _, c := range []struct {
		name, stops, spec string
		begins            func(h *harness)
	}{
		{"a first home", "dev-a", onVolume, func(h *harness) { h.newAtNodes() }},
		{"without a volume", "dev-a", plain + "stop_grace_period: 1s\n", func(h *harness) { h.newAtNodes() }},
		{"its copy", "qits_dev-a", onVolume, func(h *harness) { h.newAtNodes(); h.byHand("a") }},
		{"both lost it", "dev-a", onVolume, func(h *harness) {
			h.atNodes("a")
			delete(h.docker.Services, "dev-a")
			h.nodes.set(func() { clear(h.nodes.services) })
		}},
		{"it ended there", "dev-a", onVolume, func(h *harness) {
			id := h.atNodes("a")
			delete(h.docker.Services, "dev-a")
			h.nodes.set(func() {
				h.nodes.services[id].ending = true
				h.nodes.after = func(int) {
					if n := len(h.nodes.calls); n > 0 && h.nodes.calls[n-1] == "PUT" {
						delete(h.nodes.services, id)
					}
				}
			})
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			c.begins(h)
			h.tasksOf(c.stops)
			h.spec("2.0.0", c.spec)
			h.announce(rel{app: "a", version: "2.0.0"})
			h.isNow("a", "2.0.0 QUEUED")
			mustContain(t, deref(h.deployments("a")[0].Detail), "did not drain")
			if got := h.nodes.defined(); len(got) != 0 {
				t.Fatalf("a second writer was requested: %+v", got)
			}
			h.docker.SetScript(nil)
			h.nodes.set(func() { h.nodes.after = nil })
			h.goOn()
			h.isNow("a", "2.0.0 ACTIVE")
			if len(h.nodes.defined()) != 1 {
				t.Fatal("it was not requested once")
			}
		})
	}
	// One that keeps its id does not wait: nodes-control knows its tasks.
	h := newHarness(t)
	h.atNodes("a")
	h.tasksOf("dev-a")
	h.spec("2.0.0", onVolume)
	h.announce(rel{app: "a", version: "2.0.0"})
	h.isNow("a", "2.0.0 ACTIVE")
}

// The memory of the copy may count for longer than docker shows its tasks here, and nothing serves meanwhile.
func TestWithItsCopyGoneAServiceWaitsForRoom(t *testing.T) {
	for _, copied := range []bool{true, false} {
		h := newHarness(t)
		h.newAtNodes()
		if copied {
			h.byHand("a")
		}
		h.nodes.set(func() { h.nodes.full = true })
		h.spec("1.0.0", plain)
		h.announce(rel{app: "a", version: "1.0.0"})
		if !copied {
			h.isNow("a", "1.0.0 FAILED")
			mustContain(t, deref(h.deployments("a")[0].Detail), "no-space")
			continue
		}
		h.isNow("a", "1.0.0 QUEUED")
		h.driver.FinishMoves(h.ctx)
		h.nodes.set(func() { h.nodes.full = false })
		h.driver.FinishMoves(h.ctx)
		if h.docker.Service("dev-a") == nil {
			t.Fatal("the prepared request was dropped")
		}
		h.goOn()
		h.isNow("a", "1.0.0 ACTIVE")
	}
}

// Also without the setting: a task that never ends holds the worker once, and not at every retry.
func TestARetryLooksOnceForTheTasksOfBefore(t *testing.T) {
	h := newHarness(t)
	h.runsAs(selfSvc)
	h.atNodes("a")
	delete(h.docker.Services, "dev-a")
	h.nodes.set(func() { clear(h.nodes.services) })
	h.tasksOf("dev-a")
	h.spec("2.0.0", plain+"stop_grace_period: 1s\n")
	at := time.Now()
	h.announce(rel{app: "a", version: "2.0.0"})
	if waited := time.Since(at); waited < time.Second {
		t.Fatalf("the first try waited %s", waited)
	}
	at = time.Now()
	h.goOn()
	if waited := time.Since(at); waited > time.Second {
		t.Fatalf("five retries held the worker for %s", waited)
	}
	h.isNow("a", "2.0.0 QUEUED")
	h.docker.SetScript(nil)
	h.goOn()
	h.isNow("a", "2.0.0 ACTIVE")
}

// 1.0.0 lost its copy and waits. 1.0.1 is requested, and the answer is lost.
func TestAnOlderVersionIsNotRequestedAfterANewerOne(t *testing.T) {
	h := newHarness(t)
	h.newAtNodes()
	h.byHand("a")
	h.onceRemoved(func() { h.nodes.down = true })
	h.spec("1.0.0", plain)
	h.announce(rel{app: "a", version: "1.0.0"})
	h.nodes.set(func() {
		h.nodes.down = false
		h.nodes.after = func(int) {
			if n := len(h.nodes.calls); n > 0 && h.nodes.calls[n-1] == "PUT" {
				h.nodes.down = true
			}
		}
	})
	h.driver.NodesAnswer(h.ctx)
	h.spec("1.0.1", plain)
	h.announce(rel{app: "a", version: "1.0.1"})
	h.nodes.set(func() { h.nodes.after, h.nodes.down = nil, false })
	h.driver.NodesAnswer(h.ctx)
	h.goOn()
	h.isNow("a", "1.0.1 ACTIVE")
	var images []string
	for _, r := range h.nodes.defined() {
		images = append(images, r.Image[strings.LastIndex(r.Image, ":")+1:])
	}
	if !slices.Equal(images, []string{"1.0.1"}) {
		t.Fatalf("requested were %q", images)
	}
	if older := h.deployments("a")[1]; older.Status != "SUPERSEDED" {
		t.Fatalf("1.0.0 is %s", older.Status)
	}
}

// ---------------------------------------------------------------- the copy was what a retry needs

// The copy is the git host: nobody else has the deployments.yml.
func TestARetryNeedsNoGitHost(t *testing.T) {
	for _, restarts := range []bool{false, true} {
		h := newHarness(t)
		h.newAtNodes()
		h.byHand("a")
		h.spec("1.0.0", onVolume)
		h.onceRemoved(func() {
			h.nodes.down = true
			h.git.answer("1.0.0", specPath, http.StatusServiceUnavailable, "")
			h.git.atCommit("sha-1.0.0", specPath, http.StatusServiceUnavailable, "")
		})
		h.announce(rel{app: "a", version: "1.0.0"})
		h.isNow("a", "1.0.0 QUEUED")
		if h.docker.Service("qits_dev-a") != nil {
			t.Fatal("the copy is still there")
		}
		h.nodes.set(func() { h.nodes.down = false })
		if restarts {
			h.nextProcess()
		} else {
			h.driver.Nodes.NewServices = homes.Nodes
			h.goOn()
		}
		h.isNow("a", "1.0.0 ACTIVE")
		got := h.nodes.defined()
		if len(got) != 1 || len(got[0].Volumes) != 1 || deref(h.deployments("a")[0].CommitSha) != "sha-1.0.0" {
			t.Fatalf("restarts %v: requested %+v", restarts, got)
		}
		// The next one to be prepared drops what is over.
		h.byHand("b")
		h.spec("1.0.0", plain)
		h.announce(rel{app: "b", version: "1.0.0"})
		var ids []string
		rows, _ := h.pool.Query(h.ctx, "SELECT deployment_id FROM pd_prepared_spec")
		for rows.Next() {
			var id string
			_ = rows.Scan(&id)
			ids = append(ids, id)
		}
		if !slices.Equal(ids, []string{h.deployments("b")[0].ID}) {
			t.Fatalf("stored are %q", ids)
		}
	}
}

// The copy is qits-idp: a retry from the start would need it. The prepared request goes out without.
func TestTheSuccessorIsRequestedWithoutARetryOfItsDeployment(t *testing.T) {
	h := newHarness(t)
	h.newAtNodes()
	h.byHand("a")
	h.onceRemoved(func() { h.nodes.down = true })
	h.spec("1.0.0", plain)
	h.announce(rel{app: "a", version: "1.0.0"})
	h.isNow("a", "1.0.0 QUEUED")
	h.nodes.set(func() { h.nodes.down = false })
	h.driver.NodesAnswer(h.ctx)
	h.driver.FinishMoves(h.ctx) // the end of the removal, and the request; no deployment is tried again here
	if len(h.nodes.defined()) != 1 || h.docker.Service("dev-a") == nil {
		t.Fatalf("it was asked %q, homes %q", h.nodes.called(), h.rows())
	}
	h.driver.FinishMoves(h.ctx)
	h.goOn()
	h.isNow("a", "1.0.0 ACTIVE")
	h.nodesCalled("POST takeover", "DELETE", "DELETE", "PUT", "PUT") // the same request again, which changes nothing
	if len(h.nodes.defined()) != 1 {
		t.Fatalf("%d versions", len(h.nodes.defined()))
	}
}

// A service that is retired meanwhile does not come back.
func TestARetiredServiceIsNotRequestedAgain(t *testing.T) {
	h := newHarness(t)
	h.newAtNodes()
	h.byHand("a")
	h.onceRemoved(func() { h.nodes.down = true })
	h.spec("1.0.0", plain)
	h.announce(rel{app: "a", version: "1.0.0"})
	h.nodes.set(func() { h.nodes.down = false })
	h.driver.NodesAnswer(h.ctx)
	if err := h.driver.RemoveService(h.ctx, "dev-a"); err != nil {
		t.Fatal(err)
	}
	h.driver.FinishMoves(h.ctx)
	h.driver.FinishMoves(h.ctx)
	if len(h.nodes.defined()) != 0 {
		t.Fatal("it was requested again")
	}
}

func TestACopyGoesOnlyWithANewToken(t *testing.T) {
	h := newHarness(t)
	asked, fails := []string{}, errors.New("no idp")
	h.newToken = func(context.Context) error { asked = append(asked, h.nodes.called()...); return fails }
	h.newAtNodes()
	h.byHand("a")
	h.spec("1.0.0", plain)
	h.announce(rel{app: "a", version: "1.0.0"})
	h.isNow("a", "1.0.0 QUEUED")
	h.nodesCalled()
	if h.docker.Service("qits_dev-a") == nil {
		t.Fatal("the copy is gone")
	}
	fails = nil
	h.goOn()
	h.isNow("a", "1.0.0 ACTIVE")
	if len(asked) != 0 {
		t.Fatalf("the token was got after %q", asked)
	}
}

// What is stored of a release is all of it.
func TestAPreparedSpecIsReadAsItWas(t *testing.T) {
	full, err := spec.Parse(onVolume+"resources: postgresql:db, idp:client\nimage: x\naliases: y\nmemory: 128m\n", "test")
	if err != nil {
		t.Fatal(err)
	}
	h := newHarness(t)
	if err := h.e.prepareSpec(h.ctx, "d", full, "sha"); err != nil {
		t.Fatal(err)
	}
	job := redeployJob{depID: "d"}
	if _, _, found := h.e.preparedSpec(h.ctx, job); found {
		t.Fatal("it is read for a deployment that is not tried again")
	}
	job.firstAt = time.Now()
	got, sha, found := h.e.preparedSpec(h.ctx, job)
	if !found || sha != "sha" || !reflect.DeepEqual(got, full) {
		t.Fatalf("%v %s\n%+v\n%+v", found, sha, got, full)
	}
	var visit func(reflect.Type)
	seen := map[reflect.Type]bool{}
	visit = func(rt reflect.Type) {
		for rt.Kind() == reflect.Slice || rt.Kind() == reflect.Pointer || rt.Kind() == reflect.Map {
			rt = rt.Elem()
		}
		if rt.Kind() != reflect.Struct || seen[rt] {
			return
		}
		seen[rt] = true
		for i := range rt.NumField() {
			if f := rt.Field(i); !f.IsExported() || f.Tag.Get("json") != "" {
				t.Errorf("%s.%s is not stored as it is", rt, f.Name)
			}
			visit(rt.Field(i).Type)
		}
	}
	visit(reflect.TypeFor[spec.Spec]())
}

// ---------------------------------------------------------------- guards

func TestAnIDIsKeptWhileItIsNotSureThatTheServiceIsGone(t *testing.T) {
	silent := func(h *harness) {
		h.docker.SetScript(func(args []string) (swarm.CmdResult, bool) {
			if len(args) > 2 && args[0] == "service" && args[1] == "inspect" && args[len(args)-1] == "dev-a" {
				return failRes("Cannot connect to the Docker daemon"), true
			}
			return swarm.CmdResult{}, false
		})
	}
	t.Run("a first home needs docker's word", func(t *testing.T) {
		h := newHarness(t)
		h.newAtNodes()
		silent(h)
		_, err := h.driver.Apply(h.ctx, swarm.ServiceSpec{ServiceName: "dev-a", ApplicationName: "a", ApplicationID: h.appID("a"), EnvironmentName: "dev", ImageRef: "x/a:1"})
		if err == nil || !strings.Contains(err.Error(), "docker did not say whether the service dev-a is there") || len(h.rows()) != 0 {
			t.Fatalf("%v, homes %q", err, h.rows())
		}
	})
	t.Run("docker does not answer, and nodes-control does not know it", func(t *testing.T) {
		h := newHarness(t)
		id := h.atNodes("a")
		h.nodes.set(func() { delete(h.nodes.services, id) })
		h.spec("2.0.0", plain)
		inspected := 0
		h.docker.SetScript(func(args []string) (swarm.CmdResult, bool) {
			if len(args) > 4 && args[1] == "inspect" && args[3] == "{{.ID}}" && args[4] == "dev-a" {
				inspected++
				return failRes("Cannot connect to the Docker daemon"), inspected > 1
			}
			return swarm.CmdResult{}, false
		})
		h.announce(rel{app: "a", version: "2.0.0"})
		if h.homeOf("a").ID != id {
			t.Fatalf("it has a new id: %s, inspected %d times", h.state("a"), inspected)
		}
	})
	t.Run("one that nodes-control does not know, and docker has", func(t *testing.T) {
		h := newHarness(t)
		id := h.atNodes("a")
		h.nodes.label("dev-a", "")
		h.nodes.set(func() { delete(h.nodes.services, id) })
		h.spec("2.0.0", plain)
		h.announce(rel{app: "a", version: "2.0.0"})
		h.isNow("a", "2.0.0 FAILED")
		mustContain(t, deref(h.deployments("a")[0].Detail), "Docker still has it")
		h.nodesCalled()
		if h.homeOf("a").ID != id {
			t.Fatal("it has a new id")
		}
	})
	t.Run("one that ended there, and docker has", func(t *testing.T) {
		h := newHarness(t)
		id := h.atNodes("a") // with its label: it is told again under the id
		h.nodes.set(func() {
			h.nodes.services[id].ending = true
			h.nodes.after = func(int) {
				if n := len(h.nodes.calls); n > 0 && h.nodes.calls[n-1] == "PUT" {
					delete(h.nodes.services, id)
				}
			}
		})
		h.spec("2.0.0", plain)
		h.announce(rel{app: "a", version: "2.0.0"})
		h.isNow("a", "2.0.0 FAILED")
		mustContain(t, deref(h.deployments("a")[0].Detail), "Docker still has it")
		h.nodesCalled("PUT")
		if h.homeOf("a").ID != id {
			t.Fatal("it has a new id")
		}
	})
}

// ---------------------------------------------------------------- the takeover's key, and a scale

func TestATakeoverAsksForTheSameServiceEachTime(t *testing.T) {
	h := newHarness(t)
	copy := h.byHand("a")
	h.nodes.set(func() {
		h.nodes.after = func(int) { h.nodes.down = true } // it is taken over, and the answer is lost afterwards
	})
	h.e.moveToNodes(h.ctx, h.appID("a"), "x")
	if h.driver.Nodes.Homes.Of(copy).State != homes.TakingOver {
		t.Fatalf("homes %q", h.rows())
	}
	h.docker.Services[copy].Labels[domain.LabelApplication] = "" // Docker says something else now
	h.nodes.set(func() { h.nodes.after, h.nodes.down = nil, false })
	h.runsAs(selfSvc)
	h.driver.FinishMoves(h.ctx)
	if h.driver.Nodes.Homes.Of(copy).State != homes.Nodes || h.driver.Nodes.Homes.Of(copy).TakeoverKey != "" {
		t.Fatalf("homes %q", h.rows())
	}
	if len(h.nodes.keys) < 2 || len(slices.Compact(slices.Clone(h.nodes.keys))) != 1 || h.nodes.keys[0] != "dev:a" {
		t.Fatalf("it was asked for %q", h.nodes.keys)
	}
}

func TestAScaleThatNodesControlRefusesIsInTheDetail(t *testing.T) {
	h := newHarness(t)
	h.atNodes("a")
	scale := func(n int) string {
		if _, err := h.e.Scale(h.ctx, h.appID("a"), &n, "Kim"); err != nil {
			t.Fatal(err)
		}
		h.drain()
		return deref(h.deployments("a")[0].Detail)
	}
	h.nodes.set(func() { h.nodes.noScale = true })
	for range 2 { // the second stamp replaces the first
		detail := scale(1)
		mustContain(t, detail, "[not scaled to 1: what Kim asked for at ")
		mustContain(t, detail, "refused: could not scale")
		mustContain(t, detail, "no-space")
		if strings.Count(detail, "not scaled") != 1 {
			t.Fatal(detail)
		}
	}
	h.isNow("a", "1.0.0 ACTIVE")
	h.nodes.set(func() { h.nodes.noScale = false; h.nodes.down = true })
	mustContain(t, scale(1), "not confirmed, and may still be done")
	h.nodes.set(func() { h.nodes.down = false })
	h.driver.NodesAnswer(h.ctx)
	if detail := scale(1); strings.Contains(detail, "not scaled") {
		t.Fatal(detail)
	}
}
