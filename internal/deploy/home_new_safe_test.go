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
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm/swarmtest"
)

// onceRemoved does something after the first removal at nodes-control, with its lock held.
func (h *harness) onceRemoved(do func()) {
	done := false
	h.nodes.Set(func() {
		h.nodes.After = func(int) {
			if n := len(h.nodes.Calls); !done && n > 0 && h.nodes.Calls[n-1] == "DELETE" {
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
	h.onceRemoved(func() { h.nodes.Outcome = nodescontrol.OutcomeFailed })
	h.spec("1.0.0", plain)
	h.announce(rel{app: "a", version: "1.0.0"})
	h.isNow("a", "1.0.0 FAILED")
	id := h.homeOf("a").ID
	h.nodes.Set(func() { h.nodes.Outcome = nodescontrol.OutcomeHealthy })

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
	h.nodes.Set(func() { h.nodes.Down = true })
	h.spec("1.0.3", plain)
	h.announce(rel{app: "a", version: "1.0.3"})
	h.isNow("a", "1.0.3 QUEUED")
	if h.homeOf("a").ID != id {
		t.Fatal("the id is forgotten although nodes-control said nothing")
	}
	h.nodes.Set(func() { h.nodes.Down = false; clear(h.nodes.Services) })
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
		says             func(n *swarmtest.Nodes)
	}{
		{"there is no room", "FAILED", "no-space: no space available: 512 MiB", func(n *swarmtest.Nodes) {
			n.Room = &nodescontrol.Room{Code: sp("no-space"), Message: sp("no space available: 512 MiB were asked for")}
		}},
		{"it has no limit", "FAILED", "no-memory-limit", func(n *swarmtest.Nodes) { n.Room = &nodescontrol.Room{Code: sp("no-memory-limit")} }},
		{"it is too large", "FAILED", "too-large", func(n *swarmtest.Nodes) { n.NoCompare = "too-large" }},
		{"it is invalid", "FAILED", "invalid-request", func(n *swarmtest.Nodes) { n.NoCompare = "invalid-request" }},
		{"the name is taken", "FAILED", "it has another service dev-a, other: remove", func(n *swarmtest.Nodes) {
			n.Services["other"] = &swarmtest.NodeService{Name: "dev-a"}
		}},
		{"the definition would fail", "FAILED", "the network x is not there", func(n *swarmtest.Nodes) {
			n.Comparison = &nodescontrol.Comparison{Found: &no, ReplacesTasks: &no, Problems: []string{"the network x is not there"}}
		}},
		{"the one with the name is ending", "QUEUED", "waiting for nodes-control", func(n *swarmtest.Nodes) {
			n.Services["other"] = &swarmtest.NodeService{Name: "dev-a", Ending: true}
		}},
		{"the manager is away", "QUEUED", "waiting for nodes-control", func(n *swarmtest.Nodes) { n.NoCompare = "node-away" }},
		{"there is room", "ACTIVE", "", func(n *swarmtest.Nodes) { n.Room = &nodescontrol.Room{Free: true} }},
		{"an older one", "ACTIVE", "", func(*swarmtest.Nodes) {}},
		{"the agent is too old", "FAILED", "agent-too-old", func(n *swarmtest.Nodes) { n.NoCompare = "agent-too-old" }},
		{"the manager is slow", "QUEUED", "no-answer", func(n *swarmtest.Nodes) { n.NoCompare = "no-answer" }},
		{"there is no comparison", "QUEUED", "the swarm does not answer the agent now", func(n *swarmtest.Nodes) {
			n.Comparison = &nodescontrol.Comparison{Problem: sp("the swarm does not answer the agent now")}
		}},
		{"there is none, and nothing says why", "QUEUED", "the answer has no comparison", func(n *swarmtest.Nodes) {
			n.Comparison = &nodescontrol.Comparison{}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.newAtNodes()
			copy := h.byHand("a")
			h.nodes.Set(func() { c.says(h.nodes) })
			h.spec("1.0.0", plain)
			h.announce(rel{app: "a", version: "1.0.0"})
			h.isNow("a", "1.0.0 "+c.state)
			if ending := c.name == "the one with the name is ending"; slices.Contains(h.nodes.Replaces, copy) == ending {
				t.Fatalf("it was asked about the removal of %q", h.nodes.Replaces)
			}
			if c.state == "ACTIVE" {
				h.nodesCalled("POST takeover", "DELETE", "PUT")
				return
			}
			mustContain(t, deref(h.deployments("a")[0].Detail), c.why)
			h.nodesCalled()
			if h.docker.Service(copy) == nil {
				t.Fatal("the copy was changed")
			}
			if c.state == "FAILED" && len(h.rows()) != 0 {
				t.Fatalf("homes %q", h.rows())
			}
			// Once that is over, it goes on.
			h.nodes.Set(func() {
				h.nodes.Room, h.nodes.NoCompare, h.nodes.Comparison = nil, "", nil
				clear(h.nodes.Services)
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
	h.nodes.Set(func() { h.nodes.NoCompare = "no-answer" })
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
	h.nodes.Set(func() { h.nodes.Slow = 500 * time.Millisecond })
	h.spec("1.0.0", plain)
	h.announce(rel{app: "a", version: "1.0.0"})
	h.isNow("a", "1.0.0 QUEUED")
	mustContain(t, deref(h.deployments("a")[0].Detail), "no answer within 200ms")
	h.e.RetryRedeploys(h.ctx) // the worker, before anybody asked again
	h.drain()
	if h.nodes.Compared != 1 {
		t.Fatalf("it was asked %d times", h.nodes.Compared)
	}
	h.nodes.Set(func() { h.nodes.Comparison = &nodescontrol.Comparison{Problem: sp("not now")} })
	if h.e.CheckNodes(h.ctx) || h.nodes.Compared != 2 {
		t.Fatalf("it is tried without an answer, asked %d times", h.nodes.Compared)
	}
	h.nodes.Set(func() { h.nodes.Comparison = nil })
	if !h.e.CheckNodes(h.ctx) {
		t.Fatal("the answer is there, and it is not tried")
	}
	h.e.RetryRedeploys(h.ctx)
	h.drain()
	h.isNow("a", "1.0.0 ACTIVE")
	if h.nodes.Compared != 3 {
		t.Fatalf("the worker asked too: %d times", h.nodes.Compared)
	}
}

// What a rename stopped comes back at nodes-control too.
func TestARenamedPredecessorComesBack(t *testing.T) {
	h := newRenameHarness(t)
	h.deployPredecessor(idpOnly)
	h.newAtNodes()
	h.docker.ResetCalls()
	h.failConvergence(newSvc, nil)
	d := h.deploySuccessor(newVer, idpOnly+"update_order: stop-first\n")
	mustContain(t, deref(d.Detail), oldApp+" was restored from its last ACTIVE deployment")
	if len(h.creates(oldSvc)) != 1 || h.driver.HomeOf(oldSvc).State != homes.Nodes || h.docker.Service(oldSvc) == nil || h.docker.Service(newSvc) != nil {
		t.Fatalf("it was made %d times, homes %q", len(h.creates(oldSvc)), h.rows())
	}
}

const onVolume = plain + "volumes: private:data:/data\nupdate_order: stop-first\nstop_grace_period: 1s\n"

// The memory of the copy may count for longer than docker shows its tasks here, and nothing serves meanwhile.
func TestWithItsCopyGoneAServiceWaitsForRoom(t *testing.T) {
	for _, copied := range []bool{true, false} {
		h := newHarness(t)
		h.newAtNodes()
		if copied {
			h.byHand("a")
		}
		h.nodes.Set(func() { h.nodes.Full = true })
		h.spec("1.0.0", plain)
		h.announce(rel{app: "a", version: "1.0.0"})
		if !copied {
			h.isNow("a", "1.0.0 FAILED")
			mustContain(t, deref(h.deployments("a")[0].Detail), "no-space")
			continue
		}
		h.isNow("a", "1.0.0 QUEUED")
		h.driver.FinishMoves(h.ctx)
		h.nodes.Set(func() { h.nodes.Full = false })
		h.driver.FinishMoves(h.ctx)
		if h.docker.Service("dev-a") == nil {
			t.Fatal("the prepared request was dropped")
		}
		h.goOn()
		h.isNow("a", "1.0.0 ACTIVE")
	}
}

// 1.0.0 lost its copy and waits. 1.0.1 is requested, and the answer is lost.
func TestAnOlderVersionIsNotRequestedAfterANewerOne(t *testing.T) {
	h := newHarness(t)
	h.newAtNodes()
	h.byHand("a")
	h.onceRemoved(func() { h.nodes.Down = true })
	h.spec("1.0.0", plain)
	h.announce(rel{app: "a", version: "1.0.0"})
	h.nodes.Set(func() {
		h.nodes.Down = false
		h.nodes.After = func(int) {
			if n := len(h.nodes.Calls); n > 0 && h.nodes.Calls[n-1] == "PUT" {
				h.nodes.Down = true
			}
		}
	})
	h.driver.NodesAnswer(h.ctx)
	h.spec("1.0.1", plain)
	h.announce(rel{app: "a", version: "1.0.1"})
	h.nodes.Set(func() { h.nodes.After, h.nodes.Down = nil, false })
	h.driver.NodesAnswer(h.ctx)
	h.goOn()
	h.isNow("a", "1.0.1 ACTIVE")
	var images []string
	for _, r := range h.nodes.Defined() {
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
			h.nodes.Down = true
			h.git.answer("1.0.0", specPath, http.StatusServiceUnavailable, "")
			h.git.atCommit("sha-1.0.0", specPath, http.StatusServiceUnavailable, "")
		})
		h.announce(rel{app: "a", version: "1.0.0"})
		h.isNow("a", "1.0.0 QUEUED")
		if h.docker.Service("qits_dev-a") != nil {
			t.Fatal("the copy is still there")
		}
		h.nodes.Set(func() { h.nodes.Down = false })
		if restarts {
			h.nextProcess()
		} else {
			h.goOn()
		}
		h.isNow("a", "1.0.0 ACTIVE")
		got := h.nodes.Defined()
		if len(got) != 1 || len(got[0].Directories) != 1 || got[0].Directories[0].Path != "/data" || got[0].Project != "qits" || got[0].Component != "a" || deref(h.deployments("a")[0].CommitSha) != "sha-1.0.0" {
			t.Fatalf("restarts %v: requested %+v", restarts, got)
		}
		// The next one drops what is over, and what is live keeps its own.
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
		if len(ids) != 2 || !slices.Contains(ids, h.deployments("a")[0].ID) || !slices.Contains(ids, h.deployments("b")[0].ID) {
			t.Fatalf("stored are %q", ids)
		}
	}
}

// The copy is qits-idp: a retry from the start would need it. The prepared request goes out without.
func TestTheSuccessorIsRequestedWithoutARetryOfItsDeployment(t *testing.T) {
	h := newHarness(t)
	h.newAtNodes()
	h.byHand("a")
	h.onceRemoved(func() { h.nodes.Down = true })
	h.spec("1.0.0", plain)
	h.announce(rel{app: "a", version: "1.0.0"})
	h.isNow("a", "1.0.0 QUEUED")
	h.nodes.Set(func() { h.nodes.Down = false })
	h.driver.NodesAnswer(h.ctx)
	h.driver.FinishMoves(h.ctx) // the end of the removal, and the request; no deployment is tried again here
	if len(h.nodes.Defined()) != 1 || h.docker.Service("dev-a") == nil {
		t.Fatalf("it was asked %q, homes %q", h.nodes.Called(), h.rows())
	}
	h.driver.FinishMoves(h.ctx)
	h.goOn()
	h.isNow("a", "1.0.0 ACTIVE")
	h.nodesCalled("POST takeover", "DELETE", "DELETE", "PUT")
	if len(h.nodes.Defined()) != 1 {
		t.Fatalf("%d versions", len(h.nodes.Defined()))
	}
}

// A service that is retired meanwhile does not come back.
func TestARetiredServiceIsNotRequestedAgain(t *testing.T) {
	h := newHarness(t)
	h.newAtNodes()
	h.byHand("a")
	h.onceRemoved(func() { h.nodes.Down = true })
	h.spec("1.0.0", plain)
	h.announce(rel{app: "a", version: "1.0.0"})
	h.nodes.Set(func() { h.nodes.Down = false })
	h.driver.NodesAnswer(h.ctx)
	if err := h.driver.RemoveService(h.ctx, "dev-a"); err != nil {
		t.Fatal(err)
	}
	h.driver.FinishMoves(h.ctx)
	h.driver.FinishMoves(h.ctx)
	if len(h.nodes.Defined()) != 0 {
		t.Fatal("it was requested again")
	}
}

func TestACopyGoesOnlyWithANewToken(t *testing.T) {
	h := newHarness(t)
	asked, fails := []string{}, errors.New("no idp")
	h.newToken = func(context.Context) error { asked = append(asked, h.nodes.Called()...); return fails }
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
	full, err := spec.Parse(onVolume+"retired-mounts: /old\nresources: postgresql:db, idp:client\nimage: x\naliases: y\nmemory: 128m\n", "test")
	if err != nil {
		t.Fatal(err)
	}
	h := newHarness(t)
	if err := storeSpec(h.ctx, store.New(h.pool), "d", full, "sha"); err != nil {
		t.Fatal(err)
	}
	if got := h.e.storedSpec(h.ctx, "d"); got == nil || got.commitSha != "sha" || !reflect.DeepEqual(got.spec, full) {
		t.Fatalf("%+v\n%+v", got, full)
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
	t.Run("a first home needs to know what runs", func(t *testing.T) {
		h := newHarness(t)
		h.newAtNodes()
		h.nodes.Set(func() { h.nodes.Stale = true })
		_, err := h.driver.Apply(h.ctx, swarm.ServiceSpec{ServiceName: "dev-a", ApplicationName: "a", ApplicationID: h.appID("a"), EnvironmentName: "dev", ImageRef: "x/a:1"})
		if !errors.Is(err, swarm.ErrNotKnown) || len(h.rows()) != 0 || len(h.nodes.Called()) != 0 {
			t.Fatalf("%v, homes %q", err, h.rows())
		}
	})
	t.Run("what runs is not known, and nodes-control does not know the id", func(t *testing.T) {
		h := newHarness(t)
		id := h.atNodes("a")
		h.nodes.Set(func() { delete(h.nodes.Services, id) })
		h.spec("2.0.0", plain)
		inspected := 0
		h.docker.SetScript(func(args []string) (swarmRes, bool) {
			if len(args) > 1 && args[1] == "ls" {
				inspected++
				return failRes("Cannot connect to the Docker daemon"), inspected > 1
			}
			return swarmRes{}, false
		})
		h.announce(rel{app: "a", version: "2.0.0"})
		if h.homeOf("a").ID != id {
			t.Fatalf("it has a new id: %s, inspected %d times", h.state("a"), inspected)
		}
	})
	t.Run("one that nodes-control does not know, and that runs", func(t *testing.T) {
		h := newHarness(t)
		id := h.atNodes("a")
		h.nodes.Label("dev-a", "")
		h.nodes.Set(func() { delete(h.nodes.Services, id) })
		h.spec("2.0.0", plain)
		h.announce(rel{app: "a", version: "2.0.0"})
		h.isNow("a", "2.0.0 FAILED")
		mustContain(t, deref(h.deployments("a")[0].Detail), "take it over again")
		h.nodesCalled()
		if h.homeOf("a").ID != id {
			t.Fatal("it has a new id")
		}
	})
	t.Run("one that ended there, and docker has", func(t *testing.T) {
		h := newHarness(t)
		id := h.atNodes("a") // with its label: it is told again under the id
		h.nodes.Set(func() {
			h.nodes.Services[id].Ending = true
			h.nodes.After = func(int) {
				if n := len(h.nodes.Calls); n > 0 && h.nodes.Calls[n-1] == "PUT" {
					delete(h.nodes.Services, id)
				}
			}
		})
		h.spec("2.0.0", plain)
		h.announce(rel{app: "a", version: "2.0.0"})
		h.isNow("a", "2.0.0 FAILED")
		mustContain(t, deref(h.deployments("a")[0].Detail), "take it over again")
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
	h.nodes.Set(func() {
		h.nodes.After = func(int) { h.nodes.Down = slices.Contains(h.nodes.Calls, "POST takeover") } // and nothing is heard of it
	})
	h.e.moveToNodes(h.ctx, h.appID("a"), "x")
	if h.driver.Nodes.Homes.Of(copy).State != homes.TakingOver {
		t.Fatalf("homes %q", h.rows())
	}
	h.docker.Services[copy].Labels[domain.LabelApplication] = "" // it says something else now
	h.nodes.Set(func() { h.nodes.After, h.nodes.Down = nil, false })
	h.runsAs(selfSvc)
	h.driver.FinishMoves(h.ctx)
	if h.driver.Nodes.Homes.Of(copy).State != homes.Nodes || h.driver.Nodes.Homes.Of(copy).TakeoverKey != "" {
		t.Fatalf("homes %q", h.rows())
	}
	if len(h.nodes.Keys) < 2 || len(slices.Compact(slices.Clone(h.nodes.Keys))) != 1 || h.nodes.Keys[0] != "dev:a" {
		t.Fatalf("it was asked for %q", h.nodes.Keys)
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
	h.nodes.Set(func() { h.nodes.NoScale = true })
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
	h.nodes.Set(func() { h.nodes.NoScale = false; h.nodes.Down = true })
	mustContain(t, scale(1), "not confirmed, and may still be done")
	h.nodes.Set(func() { h.nodes.Down = false })
	h.driver.NodesAnswer(h.ctx)
	if detail := scale(1); strings.Contains(detail, "not scaled") {
		t.Fatal(detail)
	}
}
