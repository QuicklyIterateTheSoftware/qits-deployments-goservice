package deploy

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
)

// issueDesk is qits-projects as far as issues go.
type issueDesk struct {
	opened, resolved []map[string]string
	loses            bool // the answer to the next issue, which is filed
	down             bool
}

func newIssueDesk(h *harness) *issueDesk {
	d := &issueDesk{}
	h.projects.handle(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		switch {
		case d.down:
			w.WriteHeader(http.StatusServiceUnavailable)
		case r.Method == http.MethodPost && r.URL.Path == "/projects/api/work":
			body["qualifiedId"] = "qits-" + string(rune('1'+len(d.opened)))
			d.opened = append(d.opened, body)
			if d.loses {
				d.loses = false
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			jsonReply(http.StatusCreated, body)(w, r)
		case r.Method == http.MethodGet && r.URL.Path == "/projects/api/work":
			jsonReply(http.StatusOK, map[string]any{"entities": d.opened})(w, r)
		case strings.HasSuffix(r.URL.Path, "/status"):
			body["path"] = r.URL.Path
			d.resolved = append(d.resolved, body)
		default:
			http.NotFound(w, r)
		}
	})
	return d
}

func (h *harness) logged() *bytes.Buffer {
	var b bytes.Buffer
	h.e.Log = slog.New(slog.NewTextHandler(&b, nil))
	return &b
}

// later makes everything that waits for nodes-control have waited longer.
func (h *harness) later(by string) {
	h.t.Helper()
	for _, sql := range []string{
		"UPDATE pd_nodes_wait SET since = since - $1::interval",
		"UPDATE pd_service_home SET moving_since = moving_since - $1::interval",
	} {
		if _, err := h.pool.Exec(h.ctx, sql, by); err != nil {
			h.t.Fatal(err)
		}
	}
}

func (h *harness) nodesWaits() int {
	h.t.Helper()
	rows, err := h.q.ListNodesWaits(h.ctx)
	if err != nil {
		h.t.Fatal(err)
	}
	return len(rows)
}

func TestADeploymentThatWaitsLongForNodesControlIsToldOfOnce(t *testing.T) {
	h := newHarness(t)
	desk, log := newIssueDesk(h), h.logged()
	h.atNodes("a")
	h.nodes.Set(func() { h.nodes.Down = true })
	h.spec("2.0.0", plain)
	h.announce(rel{app: "a", version: "2.0.0"})
	const told = "The deployment of dev-a waits for nodes-control"

	h.later("14 minutes")
	h.e.TellOfNodesWaits(h.ctx)
	if len(desk.opened) != 0 || strings.Contains(log.String(), told) {
		t.Fatalf("told after 14 minutes: %v", desk.opened)
	}
	// Tries and restarts do not begin the wait anew.
	h.runsAs("dev-qits-deployments-goservice")
	h.e.CheckNodes(h.ctx)
	h.e.RetryRedeploys(h.ctx)
	h.later("2 minutes")
	for range 3 {
		h.e.TellOfNodesWaits(h.ctx)
		h.runsAs("dev-qits-deployments-goservice")
	}
	if len(desk.opened) != 1 || strings.Count(log.String(), told) != 1 {
		t.Fatalf("%d issues, and the log says\n%s", len(desk.opened), log)
	}
	issue := desk.opened[0]
	mustContain(t, issue["title"], "dev-a: a deployment waits for nodes-control since 20")
	mustContain(t, issue["description"], "2.0.0. It goes on by itself once nodes-control answers. See `qits deployments homes list`")
	mustContain(t, log.String(), "level=WARN msg=\""+told)

	h.nodes.Set(func() { h.nodes.Down = false })
	if !h.e.CheckNodes(h.ctx) {
		t.Fatal("it cannot go on")
	}
	h.e.RetryRedeploys(h.ctx)
	h.drain()
	if got := h.state("a"); got != "2.0.0 ACTIVE" {
		t.Fatalf("a is %q", got)
	}
	h.e.TellOfNodesWaits(h.ctx)
	if len(desk.resolved) != 1 || desk.resolved[0]["path"] != "/projects/api/work/qits-1/status" || h.nodesWaits() != 0 {
		t.Fatalf("resolved %v, %d waits", desk.resolved, h.nodesWaits())
	}
}

// A first deployment whose question nobody can answer waits without end, whatever limit there is for a slow answer.
func TestADeploymentThatWaitsForANodeThatIsAwayIsToldOf(t *testing.T) {
	h := newHarness(t)
	desk, log := newIssueDesk(h), h.logged()
	copy := h.byHand("a")
	h.nodes.Set(func() { h.nodes.NoCompare = nodescontrol.CodeNodeAway })
	h.driver.Nodes.Pace.Unanswered = 0
	h.spec("1.0.0", plain)
	h.announce(rel{app: "a", version: "1.0.0"})
	h.later("14 minutes")
	h.goOn()
	h.e.TellOfNodesWaits(h.ctx)
	if len(desk.opened) != 0 {
		t.Fatalf("told after 14 minutes: %v", desk.opened)
	}
	h.later("2 minutes")
	for range 3 {
		h.goOn()
		h.e.TellOfNodesWaits(h.ctx)
	}
	h.isNow("a", "1.0.0 QUEUED")
	mustContain(t, deref(h.deployments("a")[0].Detail), nodescontrol.CodeNodeAway)
	if n := strings.Count(log.String(), "The deployment of dev-a waits for nodes-control"); n != 1 || len(desk.opened) != 1 || h.docker.Service(copy) == nil {
		t.Fatalf("%d issues, %d times in the log", len(desk.opened), n)
	}

	h.nodes.Set(func() { h.nodes.NoCompare = "" })
	h.goOn()
	h.isNow("a", "1.0.0 ACTIVE")
	h.e.TellOfNodesWaits(h.ctx)
	if len(desk.resolved) != 1 || h.nodesWaits() != 0 {
		t.Fatalf("resolved %v, %d waits", desk.resolved, h.nodesWaits())
	}
}

func TestAnIssueWhoseAnswerWasLostIsNotFiledTwice(t *testing.T) {
	h := newHarness(t)
	desk := newIssueDesk(h)
	log := h.logged()
	h.atNodes("a")
	h.nodes.Set(func() { h.nodes.Down = true })
	h.spec("2.0.0", plain)
	h.announce(rel{app: "a", version: "2.0.0"})
	h.later("16 minutes")
	desk.down = true
	h.e.TellOfNodesWaits(h.ctx)
	desk.down, desk.loses = false, true
	h.e.TellOfNodesWaits(h.ctx) // filed, and not answered
	h.e.TellOfNodesWaits(h.ctx)
	h.e.TellOfNodesWaits(h.ctx)
	if len(desk.opened) != 1 || strings.Count(log.String(), "waits for nodes-control, ") != 1 {
		t.Fatalf("%v\n%s", desk.opened, log)
	}
	rows, err := h.q.ListNodesWaits(h.ctx)
	if err != nil || len(rows) != 1 || deref(rows[0].Issue) != "qits-1" {
		t.Fatalf("%+v, %v", rows, err)
	}
}

func TestAMoveThatHangsIsToldOfOnce(t *testing.T) {
	const id = "11111111-1111-4111-8111-111111111111"
	for state, ends := range map[homes.State]homes.State{homes.TakingOver: homes.Nodes, homes.HandingBack: homes.Docker, homes.Removing: homes.Docker} {
		t.Run(string(state), func(t *testing.T) {
			h := newHarness(t)
			desk, log := newIssueDesk(h), h.logged()
			h.atDocker("a")
			h.nodes.Set(func() { h.nodes.Down = true })
			h.home("a", state, id)
			for range 3 { // each try writes the home
				h.driver.FinishMoves(h.ctx)
				h.driver.NodesAnswer(h.ctx)
			}
			h.e.TellOfNodesWaits(h.ctx)
			if len(desk.opened) != 0 {
				t.Fatalf("%v", desk.opened)
			}
			h.later("16 minutes")
			for range 3 {
				h.runsAs("dev-qits-deployments-goservice")
				h.driver.FinishMoves(h.ctx)
				h.e.TellOfNodesWaits(h.ctx)
			}
			if len(desk.opened) != 1 || strings.Count(log.String(), "The move of dev-a hangs, "+string(state)) != 1 {
				t.Fatalf("%v\n%s", desk.opened, log)
			}
			h.nodes.Set(func() { h.nodes.Down = false })
			h.driver.NodesAnswer(h.ctx)
			h.driver.FinishMoves(h.ctx)
			if home := h.homeOf("a"); home.State != ends {
				t.Fatalf("%+v", home)
			}
			h.e.TellOfNodesWaits(h.ctx)
			if len(desk.resolved) != 1 || h.nodesWaits() != 0 {
				t.Fatalf("resolved %v, %d waits", desk.resolved, h.nodesWaits())
			}
		})
	}
}

// The deployer's own deployment stays STARTING while nodes-control does not say its outcome.
func TestTheDeployersOwnWaitIsToldOf(t *testing.T) {
	h := newHarness(t)
	desk := newIssueDesk(h)
	h.atNodes("qits-deployments-goservice")
	row := h.deployments("qits-deployments-goservice")[0]
	if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment SET status = 'STARTING' WHERE id = $1", row.ID); err != nil {
		t.Fatal(err)
	}
	h.nodes.Set(func() { h.nodes.Down = true })
	ctx, stop := context.WithCancel(h.ctx)
	defer stop()
	row.Status = "STARTING"
	a := h.e.rowSpec(ctx, row)
	a.own = true
	h.e.resumeAdopted(ctx, []adoptedRow{a})
	waitFor(t, func() bool { own, _ := h.e.ownWaits.Load().(string); return own == row.ID })
	h.e.TellOfNodesWaits(h.ctx)
	if len(desk.opened) != 0 {
		t.Fatal(desk.opened)
	}
	h.later("16 minutes")
	h.e.TellOfNodesWaits(h.ctx)
	h.e.TellOfNodesWaits(h.ctx)
	if len(desk.opened) != 1 {
		t.Fatal(desk.opened)
	}
	stop()
	<-h.e.ended
}

// While nodes-control is away, the deploy worker asks it nothing for what waits already: another deployment,
// such as nodes-control's own, does not wait for the silence of each service again.
func TestTheWorkerDoesNotWaitWithTheDeploymentsThatWait(t *testing.T) {
	h := newHarness(t)
	const patience = 400 * time.Millisecond
	h.driver.Nodes.Pace.Patience, h.driver.Nodes.Pace.Busy = patience, patience
	apps := []string{"a", "b", "c", "d", "e"}
	for _, app := range apps {
		h.atNodes(app)
	}
	h.atNodes("moving")
	h.home("moving", homes.HandingBack, h.homeOf("moving").ID)
	h.atNodes("nodes-control")
	h.nodes.Set(func() { h.nodes.Down = true })
	h.spec("2.0.0", plain)
	begun := time.Now()
	for _, app := range apps {
		h.announce(rel{app: app, version: "2.0.0"})
	}
	// The first one finds out, for all.
	if took := time.Since(begun); took > 3*patience {
		t.Errorf("five deployments held the worker for %s, with a patience of %s", took, patience)
	}
	asked := func() (n int) { h.nodes.Set(func() { n = h.nodes.Asked }); return n }
	before := asked()
	for range 3 {
		h.driver.FinishMoves(h.ctx)
		h.e.RetryRedeploys(h.ctx)
	}
	if n := asked() - before; n != 0 {
		t.Errorf("the worker asked %d times while nodes-control is away", n)
	}
	h.spec("2.0.1", plain)
	h.announce(rel{app: "nodes-control", version: "2.0.1"})
	if got := h.state("nodes-control"); got != "2.0.1 QUEUED" { // nobody else could make it
		t.Fatalf("nodes-control is %q", got)
	}

	// A new one does not wait for a manager either, which has been away for a minute then.
	h.nodes.Set(func() { h.nodes.Down, h.nodes.SwarmAway, h.nodes.Outcome = false, true, nodescontrol.OutcomePending })
	h.atNodes("f")
	h.spec("2.0.0", plain)
	h.driver.Nodes.Pace.Away = time.Hour
	h.announce(rel{app: "f", version: "2.0.0"})
	if got := h.state("f"); got != "2.0.0 QUEUED" {
		t.Fatalf("f is %q", got)
	}

	// The same when nodes-control answers and nobody in the swarm does what it says, or another request is under way.
	h.nodes.Set(func() { h.nodes.Down, h.nodes.SwarmAway = false, true })
	if h.e.CheckNodes(h.ctx) {
		t.Error("ready without a manager")
	}
	id := h.homeOf("a").ID
	h.nodes.Set(func() {
		h.nodes.SwarmAway, h.nodes.Outcome = false, nodescontrol.OutcomeHealthy
		for _, app := range append(apps, "nodes-control") {
			h.nodes.Services[h.homeOf(app).ID].Results[0].Outcome = nodescontrol.OutcomePending
		}
	})
	if h.e.CheckNodes(h.ctx) {
		t.Error("ready while another request is under way")
	}
	h.nodes.Set(func() { h.nodes.Services[id].Results[0].Outcome = nodescontrol.OutcomeHealthy })
	if !h.e.CheckNodes(h.ctx) {
		t.Fatal("nothing can go on")
	}
	h.e.RetryRedeploys(h.ctx)
	h.drain()
	if a, b := h.state("a"), h.state("b"); a != "2.0.0 ACTIVE" || b != "2.0.0 QUEUED" {
		t.Fatalf("a is %q, b is %q", a, b)
	}
}
