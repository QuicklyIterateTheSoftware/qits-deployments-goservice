package deploy

// A service moves to the swarm of another node (qits-5939): two swarms, qits-dns, and the deployer as main.go makes it.

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm/swarmtest"
)

const (
	movable    = "host: b\nroutes: /x\nexposure: private\ningress: direct\ntls: wildcard\nupdate_order: start-first\n"
	ownAddress = "10.0.0.9" // of every service in the platform's own swarm
)

// moving is the service b, live in the platform's own swarm, and another node that can have it.
type moving struct {
	*harness
	other   *fakeDocker
	node    string // to move to
	dns     *peerServer
	stuck   string // what qits-dns answers whatever runs
	down    bool   // qits-dns
	refuses error  // what who calls the new copy gets
	asked   []string
	old     *fakeSvc
	oldID   string
}

func newMoving(t *testing.T) *moving {
	m := &moving{harness: newHarness(t)}
	m.other = m.docker.Elsewhere("swarm-2", "workstation")
	m.atNodes("a") // by which this deployer knows its own swarm
	m.certificates()
	m.dns = newPeerServer(t)
	m.dns.handle(m.answer)
	m.connect()
	m.spec("1.0.0", movable)
	m.announce(rel{app: "b", version: "1.0.0"})
	m.isNow("b", "1.0.0 ACTIVE")
	m.old, m.oldID = m.docker.Service("dev-b"), m.homeOf("b").ID
	if m.old == nil || m.oldID == "" {
		t.Fatal("b does not run")
	}
	m.docker.ResetCalls()
	return m
}

func (m *moving) connect() {
	m.e.DNS = &peers.DNSClient{BaseURL: m.dns.URL + "/dns/api", Tokens: staticTokens{}}
	m.e.Reach = func(_ context.Context, name, address string) error {
		m.asked = append(m.asked, name+" "+address)
		if address == swarmtest.Elsewhere {
			return m.refuses
		}
		return nil
	}
	m.patient()
}

// patient gives each step so much time that no slow machine uses it up.
func (m *moving) patient() {
	const long = 20 * time.Second
	m.e.MoveTimes = MoveTimes{Every: time.Millisecond, Silent: long, Tell: 5 * time.Millisecond, Testing: long, Switching: long, Draining: 10 * time.Millisecond, Removing: long}
}

// hasty is for a step that is to run out of time.
func (m *moving) hasty() {
	const short = 50 * time.Millisecond
	m.patient()
	m.e.MoveTimes.Testing, m.e.MoveTimes.Switching = short, short
}

// restart goes on as another process, which has only the tables.
func (m *moving) restart() {
	m.newProcess()
	m.connect()
}

// answer is qits-dns: a copy whose name waits answers only when no other has an address (qits-5938). Of two whose name
// does not wait it is the one that was not there first.
func (m *moving) answer(w http.ResponseWriter, _ *http.Request) {
	if m.down {
		http.Error(w, "not read yet", http.StatusServiceUnavailable)
		return
	}
	answer := "NXDOMAIN"
	if a := m.leads(); a != "" {
		answer = "A " + a
	}
	if m.stuck != "" {
		answer = m.stuck
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode([]map[string]any{{"name": "b.qits", "fqdn": "b.qits.wohlben.eu", "exposure": "private", "environment": "dev", "application": "b", "target": "service",
		"source": "source", "answers": map[string]string{"zone": answer, "tunnel": answer, "overlay": answer}}})
}

func (m *moving) leads() string {
	waiting := ""
	both := []*fakeDocker{m.other, m.docker}
	if m.homeOf("b").Swarm != "" && m.last().Result == nil && m.last().OwnSwarm == m.last().ToSwarm {
		slices.Reverse(both) // it moves back
	}
	for _, in := range both {
		svc := in.Service("dev-b")
		if svc == nil || svc.ByHand {
			continue
		}
		address := swarmtest.Elsewhere
		if in == m.docker {
			address = ownAddress
		}
		in.Mu.Lock()
		waits := svc.Labels[domain.LabelNameWaits] == "true"
		in.Mu.Unlock()
		if !waits {
			return address
		}
		waiting = address
	}
	return waiting
}

func (m *moving) id() string { return domain.ApplicationKeyOf(&m.env.ID, "b") }

func (m *moving) begin() {
	m.t.Helper()
	got, began, err := m.e.Move(m.ctx, m.id(), "workstation", false, "somebody")
	if err != nil || !began || got.Step != apigen.MoveStepChecking || got.From != "n1" || got.To != "workstation" {
		m.t.Fatalf("%+v %v %v", got, began, err)
	}
}

// last is the newest move.
func (m *moving) last() store.PdMove {
	m.t.Helper()
	rows, err := m.q.ListMoves(m.ctx, 1)
	if err != nil || len(rows) != 1 {
		m.t.Fatalf("%v %v", rows, err)
	}
	return rows[0]
}

func (m *moving) look() {
	m.e.StepMove(m.ctx)
	m.drain()
	time.Sleep(time.Millisecond)
}

// until looks until a move is in a step.
func (m *moving) until(step string) store.PdMove {
	m.t.Helper()
	for end := time.Now().Add(60 * time.Second); time.Now().Before(end); m.look() {
		if now := m.last(); now.Step == step {
			return now
		}
	}
	m.t.Fatalf("the move does not get to %s: %+v", step, m.last())
	return store.PdMove{}
}

func (m *moving) isMoved() {
	m.t.Helper()
	if end := m.until(stepDone); deref(end.Result) != resultMoved || end.Reason != "" {
		m.t.Fatalf("%s: %s", deref(end.Result), end.Reason)
	}
	home := m.homeOf("b")
	if home.Swarm != "swarm-2" || home.ID == m.oldID || m.docker.Service("dev-b") != nil || m.leads() != swarmtest.Elsewhere {
		m.t.Fatalf("%+v, the old copy is there: %v, the name leads to %s", home, m.docker.Service("dev-b") != nil, m.leads())
	}
	if m.other.Service("dev-b").Labels[domain.LabelNameWaits] != "" {
		m.t.Error("its name still waits")
	}
	m.isNow("b", "1.0.0 ACTIVE")
}

// isUntouched is that the old copy runs as before, with the same task and at the same address.
func (m *moving) isUntouched() {
	m.t.Helper()
	if m.docker.Service("dev-b") != m.old || len(m.docker.CallsLike("service")) > 0 || m.homeOf("b").ID != m.oldID || m.homeOf("b").Swarm != "" {
		m.t.Fatalf("the old copy was changed: %v, home %+v", m.docker.CallsLike("service"), m.homeOf("b"))
	}
}

func (m *moving) failsWith(says string) {
	m.t.Helper()
	end := m.until(stepDone)
	if deref(end.Result) != resultFailed {
		m.t.Fatalf("%+v", end)
	}
	mustContain(m.t, end.Reason, says)
	m.isUntouched()
	if m.other.Service("dev-b") != nil {
		m.t.Error("the new copy is still there")
	}
	if m.leads() != ownAddress {
		m.t.Errorf("the name leads to %s", m.leads())
	}
	// Nothing is left that hinders another try.
	m.patient()
	m.stuck, m.down, m.refuses = "", false, nil
	m.docker.Mu.Lock()
	m.docker.Outcome = nil
	m.docker.Mu.Unlock()
	m.other.Mu.Lock()
	m.other.Outcome = nil
	m.other.Mu.Unlock()
	m.begin()
	m.isMoved()
}

func TestAServiceMovesToAnotherNodeAndBack(t *testing.T) {
	m := newMoving(t)
	m.begin()
	m.until(stepTesting)
	there := m.other.Service("dev-b")
	if there.Labels[domain.LabelNameWaits] != "true" || there.Labels[domain.LabelDeployment] != m.deployments("b")[0].ID || !slices.Equal(there.Networks, []string{"apps"}) ||
		len(there.Secrets) != 2 || m.leads() != ownAddress {
		t.Fatalf("%+v, the name leads to %s", there, m.leads())
	}
	started := there.TaskDep
	m.until(stepEnding)
	m.isUntouched()
	if m.leads() != swarmtest.Elsewhere || !slices.Contains(m.asked, "b.qits.wohlben.eu "+swarmtest.Elsewhere) {
		t.Fatalf("the name leads to %s, asked %v", m.leads(), m.asked)
	}
	m.isMoved()
	if there.TaskDep != started || len(m.other.CallsLike("service", "create")) != 1 {
		t.Error("the tested task was replaced")
	}
	words := map[string]bool{}
	for _, req := range m.nodes.Defined() {
		if req.Swarm == "swarm-2" {
			words[req.Deployment] = true
		}
	}
	if len(words) != 2 {
		t.Errorf("nodes-control decides each word once, and got %v", words)
	}

	// The next release goes there.
	m.spec("2.0.0", movable)
	m.announce(rel{app: "b", version: "2.0.0"})
	m.isNow("b", "2.0.0 ACTIVE")
	if m.docker.Service("dev-b") != nil || !strings.HasSuffix(m.other.Service("dev-b").Image, ":2.0.0") {
		t.Fatal("2.0.0 runs elsewhere")
	}

	// And back, where nobody has to share anything.
	m.nodes.Set(func() { m.docker.Share.Uses = []nodescontrol.ShareUse{} })
	if _, began, err := m.e.Move(m.ctx, m.id(), "n1", false, "somebody"); err != nil || !began {
		t.Fatal(err)
	}
	if end := m.until(stepDone); deref(end.Result) != resultMoved {
		t.Fatal(end.Reason)
	}
	if home := m.homeOf("b"); home.Swarm != "" || m.other.Service("dev-b") != nil || !slices.Equal(m.docker.Service("dev-b").Networks, []string{"qits-private"}) || m.leads() != ownAddress {
		t.Fatalf("%+v", home)
	}
	m.isNow("b", "2.0.0 ACTIVE")
}

func TestAMoveGoesBack(t *testing.T) {
	for name, c := range map[string]struct {
		says  string
		wrong func(m *moving)
		at    string // the step before which it goes wrong
	}{
		"the new copy never gets healthy": {"starting: the health check said no", func(m *moving) {
			m.other.Outcome = func(string) (string, string) { return "paused", "the health check said no" }
		}, ""},
		"it is healthy and nobody reaches it": {"does not answer as b.qits.wohlben.eu at " + swarmtest.Elsewhere + ": no route", func(m *moving) {
			m.refuses = errors.New("no route")
		}, ""},
		"it stops after its test": {"switching: ", func(m *moving) {
			m.other.Mu.Lock()
			delete(m.other.Services, "dev-b")
			m.other.Mu.Unlock()
			id := m.last().ToID
			m.nodes.Set(func() { delete(m.nodes.Services, id) })
		}, stepSwitching},
		"nodes-control refuses the definition": {"no-space: said no-space", func(m *moving) {
			m.nodes.Set(func() { m.nodes.Full = true })
		}, stepStarting},
		"the new copy stops answering while the old one drains": {"draining: testing: the new copy is healthy, but it does not answer", func(m *moving) {
			m.refuses = errors.New("it answered 502")
		}, stepDraining},
	} {
		t.Run(name, func(t *testing.T) {
			m := newMoving(t)
			m.hasty()
			if c.at == "" {
				c.wrong(m)
			}
			m.begin()
			if c.at != "" {
				m.until(c.at)
				c.wrong(m)
			}
			if name == "nodes-control refuses the definition" {
				m.until(stepRemoving)
				m.nodes.Set(func() { m.nodes.Full = false })
			}
			m.failsWith(c.says)
		})
	}
}

// The name does not go over: qits-dns goes on with the old address.
func TestAMoveGoesBackWhenTheNameDoesNotGoOver(t *testing.T) {
	m := newMoving(t)
	m.hasty()
	m.begin()
	m.until(stepSwitching)
	m.stuck = "A " + ownAddress
	m.until(stepSwitchingBack)
	m.isUntouched()
	m.stuck = "A " + swarmtest.Elsewhere // and is late, so that callers go to the new copy now
	for range 5 {
		m.look()
	}
	if m.other.Service("dev-b") == nil {
		t.Fatal("the new copy was removed while the name leads to it")
	}
	m.stuck = ""
	m.until(stepDrainingBack)
	if m.other.Service("dev-b").Labels[domain.LabelNameWaits] != "true" {
		t.Error("its name does not wait again")
	}
	m.failsWith("switching: the name did not go over to the new copy")
}

// The last look before the old copy ends: the name leads to it again, so it stays.
func TestAMoveGoesBackWhenTheNameLeavesTheNewCopy(t *testing.T) {
	m := newMoving(t)
	m.hasty()
	m.begin()
	m.until(stepDraining)
	m.stuck = "A " + ownAddress
	m.until(stepSwitchingBack)
	m.isUntouched()
	m.stuck = ""
	m.failsWith("draining: the name does not lead to the new copy any more")
}

// In no step is anything lost, whether it had been begun or not.
func TestARestartGoesOnWithAMove(t *testing.T) {
	for _, step := range []string{stepChecking, stepStarting, stepTesting, stepSwitching, stepDraining, stepEnding} {
		for _, begun := range []bool{false, true} {
			t.Run(step, func(t *testing.T) {
				m := newMoving(t)
				m.begin()
				m.until(step)
				if begun {
					m.e.StepMove(m.ctx)
				}
				m.restart()
				m.isMoved()
				if n := len(m.other.CallsLike("service", "create")); n != 1 {
					t.Errorf("the new copy was made %d times", n)
				}
			})
		}
	}
	for _, step := range []string{stepSwitchingBack, stepDrainingBack, stepRemoving} {
		t.Run(step, func(t *testing.T) {
			m := newMoving(t)
			m.hasty()
			m.begin()
			m.until(stepSwitching)
			m.stuck = "A " + ownAddress
			m.until(step)
			m.e.StepMove(m.ctx)
			m.restart()
			m.failsWith("did not go over")
		})
	}
}

// Every request was made and its answer lost: nothing is made twice.
func TestALostAnswerDoesNotStopAMove(t *testing.T) {
	m := newMoving(t)
	m.begin()
	for m.last().Step != stepDone {
		m.nodes.Set(func() { m.nodes.Lose = true })
		m.look()
	}
	m.isMoved()
	if n := len(m.other.CallsLike("service", "create")); n != 1 {
		t.Errorf("the new copy was made %d times", n)
	}
}

// Who does not answer has said nothing. A move waits for it, before the name goes over not for ever.
func TestAMoveWaitsForAnAnswer(t *testing.T) {
	quiet := map[string]func(m *moving, on bool){
		"nodes-control": func(m *moving, on bool) { m.nodes.Set(func() { m.nodes.Down = on }) },
		"qits-dns":      func(m *moving, on bool) { m.down = on },
		"the node": func(m *moving, on bool) {
			since := time.Time{}
			if on {
				since = time.Now().Add(-10 * time.Minute)
			}
			m.other.Silent(since)
		},
	}
	early := []string{stepChecking, stepStarting, stepTesting}
	for who, silence := range quiet {
		for _, step := range []string{stepChecking, stepStarting, stepTesting, stepSwitching, stepDraining, stepEnding, stepSwitchingBack, stepRemoving} {
			t.Run(who+" in "+step, func(t *testing.T) {
				m := newMoving(t)
				m.begin()
				back := step == stepSwitchingBack || step == stepRemoving
				if back {
					m.hasty()
					m.until(stepSwitching)
					m.stuck = "A " + ownAddress
				}
				m.until(step)
				m.patient()
				m.stuck = ""
				silence(m, true)
				if who == "qits-dns" && (step == stepStarting || step == stepEnding || step == stepRemoving) || who == "the node" && step == stepEnding {
					// It is not needed for that.
					if step == stepStarting {
						m.until(stepTesting)
					}
				} else if who == "the node" && step == stepChecking {
					m.until(stepDone) // a refusal
					mustContain(t, m.last().Reason, "workstation has not answered since ")
				} else {
					for end := time.Now().Add(30 * time.Millisecond); time.Now().Before(end); {
						m.look()
					}
					if now := m.last(); now.Step != step && !(who == "the node" && step == stepRemoving) {
						t.Fatalf("it went on to %s: %s", now.Step, now.Reason)
					}
				}
				if step != stepEnding {
					m.isUntouched()
				}
				silence(m, false)
				if who == "the node" && step == stepChecking {
					return
				}
				if back {
					m.failsWith("did not go over")
					return
				}
				m.isMoved()
			})
		}
		for _, step := range early {
			t.Run(who+" for long in "+step, func(t *testing.T) {
				if who != "nodes-control" && step != stepTesting {
					t.Skip("it is not needed, or refused at once")
				}
				m := newMoving(t)
				m.begin()
				m.until(step)
				m.e.MoveTimes.Silent = 50 * time.Millisecond
				silence(m, true)
				for end := time.Now().Add(150 * time.Millisecond); time.Now().Before(end); {
					m.look()
				}
				if now := m.last(); now.Step != stepRemoving && now.Step != stepDone || !strings.Contains(now.Reason, step+": there was no answer for") {
					t.Fatalf("%s: %s", now.Step, now.Reason)
				}
				m.isUntouched()
				silence(m, false)
				m.failsWith("there was no answer for")
			})
		}
	}
}

// After the name went over a move waits for as long as it takes, and says so once.
func TestAMoveThatHasSwitchedWaitsWithOneWarning(t *testing.T) {
	m := newMoving(t)
	logs := m.logs()
	m.e.MoveTimes.Silent = 50 * time.Millisecond
	m.begin()
	m.until(stepDraining)
	m.nodes.Set(func() { m.nodes.Down = true })
	for end := time.Now().Add(200 * time.Millisecond); time.Now().Before(end); {
		m.look()
	}
	if m.last().Step != stepDraining || !m.last().Told {
		t.Fatalf("%+v", m.last())
	}
	if n := strings.Count(logs.String(), "a move waits for an answer"); n != 1 {
		t.Errorf("%d warnings", n)
	}
	m.isUntouched()
	m.nodes.Set(func() { m.nodes.Down = false })
	m.isMoved()
}

// Nothing else changes the service meanwhile, and everything else goes on.
func TestWhatElseIsAskedForWhileAServiceMoves(t *testing.T) {
	m := newMoving(t)
	m.begin()
	m.until(stepSwitching)
	m.stuck = "A " + ownAddress
	m.docker.ResetCalls()

	m.spec("2.0.0", movable)
	m.announce(rel{app: "b", version: "2.0.0"})
	m.isNow("b", "2.0.0 QUEUED")
	mustContain(t, deref(m.deployments("b")[0].Detail), "[waiting for the move of b to workstation to end")
	m.spec("3.0.0", "renamed_from: b\n"+movable)
	m.announce(rel{app: "c", version: "3.0.0"})
	m.isNow("c", "3.0.0 QUEUED")
	m.isUntouched()
	one := 1
	for name, do := range map[string]func() error{
		"scale":    func() error { _, err := m.e.Scale(m.ctx, m.id(), &one, "x"); return err },
		"restart":  func() error { _, err := m.e.Restart(m.ctx, m.id(), "x"); return err },
		"redeploy": func() error { _, err := m.e.Redeploy(m.ctx, m.id()); return err },
		"rollback": func() error {
			_, err := m.e.Rollback(m.ctx, m.id(), &RollbackRequest{Version: "1.0.0"}, "x")
			return err
		},
		"retire":       func() error { _, err := m.e.Retire(m.ctx, m.id(), nil, "x"); return err },
		"decommission": func() error { _, err := m.e.Decommission(m.ctx, m.id(), nil, nil, "x"); return err },
		"home":         func() error { _, err := m.e.MoveHome(m.ctx, m.id(), "nodes", "x"); return err },
	} {
		if err := do(); err == nil || !strings.Contains(err.Error(), "b is being moved to workstation") {
			t.Errorf("%s: %v", name, err)
		}
	}
	m.spec("4.0.0", plain)
	m.announce(rel{app: "a", version: "4.0.0"})
	m.isNow("a", "4.0.0 ACTIVE")

	m.stuck = ""
	if end := m.until(stepDone); deref(end.Result) != resultMoved {
		t.Fatal(end.Reason)
	}
	m.goOn()
	if rows := m.deployments("b"); rows[0].Status != "ACTIVE" || deref(rows[0].Version) != "2.0.0" {
		// c takes its place when it comes first.
		m.isNow("c", "3.0.0 ACTIVE")
	}
}

// What was asked for before the move began comes first, and what changed since then ends it.
func TestAMoveDoesNotBeginOverADeployment(t *testing.T) {
	m := newMoving(t)
	m.begin()
	m.seedDeployment(depSeed{app: "b", version: "2.0.0", status: "QUEUED"})
	if end := m.until(stepDone); end.Reason != "A deployment of b is under way." || len(m.other.CallsLike("service")) > 0 {
		t.Fatalf("%s, %v", end.Reason, m.other.CallsLike("service"))
	}
	m.isUntouched()
}

// New settings meanwhile do not reach the copy that was tested: it goes back.
func TestSettingsThatChangeDuringAMoveEndIt(t *testing.T) {
	m := newMoving(t)
	m.begin()
	m.until(stepSwitching)
	yes := true
	m.nodes.Set(func() {
		m.nodes.Comparison = &nodescontrol.Comparison{Found: &yes, ReplacesTasks: &yes, Changes: []nodescontrol.Change{{Field: "environment", Change: "changed", ReplacesTasks: true}}}
	})
	m.until(stepSwitchingBack)
	m.nodes.Set(func() { m.nodes.Comparison = nil })
	m.failsWith("the new copy was tested and is not to be changed")
}
