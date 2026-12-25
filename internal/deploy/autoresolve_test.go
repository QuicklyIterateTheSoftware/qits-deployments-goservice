package deploy

// A held deployment that waits for a release request or a toggle (qits-5209). The keeper's loop is run
// by hand with a clock of the test (looks), except where the start of the process is the subject.

import (
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/httpx"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// releaseWorld is a qits-release with some release requests.
type releaseWorld struct {
	mu       sync.Mutex
	requests map[string]map[string]any
	broken   map[string]http.HandlerFunc // answers in place of the request
	reads    map[string]int
	reading  func(id string, nth int) // called before the nth answer about a request
}

func newReleaseWorld(h *harness) *releaseWorld {
	w := &releaseWorld{requests: map[string]map[string]any{}, broken: map[string]http.HandlerFunc{}, reads: map[string]int{}}
	h.release.handle(func(rw http.ResponseWriter, r *http.Request) {
		id, ok := strings.CutPrefix(r.URL.Path, "/release/api/repositories/-/release-requests/")
		if !ok {
			http.NotFound(rw, r) // what the issues ask
			return
		}
		w.mu.Lock()
		w.reads[id]++
		nth, reading := w.reads[id], w.reading
		w.mu.Unlock()
		if reading != nil {
			reading(id, nth)
		}
		w.mu.Lock()
		request, broken := w.requests[strings.ToLower(id)], w.broken[id]
		w.mu.Unlock()
		switch {
		case broken != nil:
			broken(rw, r)
		case request == nil:
			jsonReply(http.StatusNotFound, map[string]string{"code": "NO_SUCH_RELEASE_REQUEST", "message": "none"})(rw, r)
		default:
			jsonReply(200, map[string]any{"request": request})(rw, r)
		}
	})
	return w
}

// is puts a request into a state; its repository is what its id starts with.
func (w *releaseWorld) is(id, state string, branches ...string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	sources := []map[string]string{{"name": "main"}}
	for _, b := range branches {
		sources = append(sources, map[string]string{"name": b})
	}
	repository, _, _ := strings.Cut(id, "-rr-")
	w.requests[id] = map[string]any{"qualifiedId": id, "state": state, "detail": nil, "projectSlug": "proj-1", "repoName": repository, "sources": sources}
}

func (w *releaseWorld) replaced(id, by string, branches ...string) {
	w.is(id, "OBSOLETE", branches...)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.requests[id]["supersededByQualifiedId"] = by
}

func (w *releaseWorld) breaks(id string, answer http.HandlerFunc) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if answer == nil {
		delete(w.broken, id)
		return
	}
	w.broken[id] = answer
}

func (w *releaseWorld) onRead(f func(id string, nth int)) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.reading, w.reads = f, map[string]int{}
}

func (w *releaseWorld) readsOf(id string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.reads[id]
}

// clock is a clock that a test moves.
type clock struct {
	mu sync.Mutex
	at time.Time
}

func (c *clock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.at }
func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at = c.at.Add(d)
}

func (h *harness) clocked() *clock {
	c := &clock{at: time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)}
	h.e.AutoResolve.Now = c.now
	return c
}

// held seeds a held deployment of the application of repository, which the release request qid released.
func (h *harness) held(repository, qid string) store.PdDeploymentRequest {
	h.t.Helper()
	h.spec("1.0.0", "routes: /x\n")
	return h.seedRequest(reqSeed{app: "app-" + repository, version: "1.0.0", repo: "repo-" + repository, repoName: repository, project: "proj-1", gate: "UNMET", hold: true, qid: qid})
}

func (h *harness) set(id string, c AutoResolveCriterion) DeploymentRequestDTO {
	h.t.Helper()
	res, err := h.e.AutoResolve.Set(h.ctx, id, c, "alice")
	if err != nil {
		h.t.Fatal(err)
	}
	return res.DeploymentRequest
}

func (h *harness) request(id string) DeploymentRequestDTO {
	h.t.Helper()
	res, err := h.e.GetRequest(h.ctx, id)
	if err != nil {
		h.t.Fatal(err)
	}
	return res.DeploymentRequest
}

func (h *harness) event(qid string) {
	h.t.Helper()
	if err := h.e.AutoResolve.ReleaseRequestChanged(h.ctx, qid); err != nil {
		h.t.Fatal(err)
	}
}

// looks does what the keeper does now, and answers how long it then sleeps: 0 for ever.
func (h *harness) looks() time.Duration {
	at := h.e.AutoResolve.lookAtDue(h.ctx)
	if at.IsZero() {
		return 0
	}
	return at.Sub(h.e.AutoResolve.now())
}

func (h *harness) wantCriterion(id, state, detail string) DeploymentRequestDTO {
	h.t.Helper()
	r := h.request(id)
	if r.AutoResolve == nil || r.AutoResolve.State != state || deref(r.AutoResolve.Detail) != detail {
		h.t.Fatalf("criterion %+v, detail %q; want %s %q", r.AutoResolve, deref(r.AutoResolve.Detail), state, detail)
	}
	return r
}

// wantStarts fails unless the application was deployed this often, each time once.
func (h *harness) wantStarts(app string, want int) {
	h.t.Helper()
	h.drain()
	queued, started := 0, 0
	for _, e := range h.events.all() {
		if e.Payload["applicationName"] == app {
			switch e.Name {
			case "DeploymentQueued":
				queued++
			case "DeploymentStarted":
				started++
			}
		}
	}
	if rows := h.deployments(app); len(rows) != want || queued != want || started != want {
		h.t.Fatalf("%s: %d rows, %d queued, %d started; want %d", app, len(rows), queued, started, want)
	}
}

func forRequest(qid string) AutoResolveCriterion { return AutoResolveCriterion{ReleaseRequest: qid} }

func forToggle(slug string, value bool) AutoResolveCriterion {
	return AutoResolveCriterion{Toggle: slug, Value: &value}
}

// ---------------------------------------------------------------- starting

func TestACriterionThatIsMetAlreadyStartsTheDeploymentAtOnce(t *testing.T) {
	h := newHarness(t)
	newReleaseWorld(h).is("b-rr-1", "FINALIZED")
	r := h.held("a", "a-rr-1")
	res, err := h.e.AutoResolve.Set(h.ctx, r.ID, forRequest("B-rr-1"), " ")
	if err != nil {
		t.Fatal(err)
	}
	got := res.DeploymentRequest
	if got.QualityGate != "MET" || deref(got.ApprovedBy) != "auto-resolve (release request b-rr-1)" ||
		deref(got.GateDetail) != "started by itself: release request b-rr-1 is FINALIZED" || res.Deployment == nil {
		t.Fatalf("request %+v", got)
	}
	c := got.AutoResolve
	if c.State != AutoResolveMet || c.EndedAt == nil || deref(c.ReleaseRequest) != "b-rr-1" || c.SetBy != "an operator" || c.Toggle != nil || c.Value != nil {
		t.Fatalf("criterion %+v", c)
	}
	h.wantStarts("app-a", 1)
	if h.deployments("app-a")[0].Status != "ACTIVE" {
		t.Fatal("it is deployed")
	}
	if listed := h.requests("app-a"); len(listed) != 1 || listed[0].AutoResolve == nil || listed[0].AutoResolve.State != AutoResolveMet {
		t.Fatalf("listed %+v", listed)
	}
}

func TestAnEventStartsWhatWaitsAndNothingElseIsRead(t *testing.T) {
	h := newHarness(t)
	w := newReleaseWorld(h)
	w.is("b-rr-1", "READY")
	w.is("c-rr-1", "READY")
	a, d := h.held("a", "a-rr-1"), h.held("d", "d-rr-1")
	if r := h.set(a.ID, forRequest("b-rr-1")); r.QualityGate != "UNMET" || r.AutoResolve.State != AutoResolveWaiting || r.AutoResolve.SetBy != "alice" || r.AutoResolve.EndedAt != nil {
		t.Fatalf("request %+v", r)
	}
	h.set(d.ID, forRequest("c-rr-1"))
	w.onRead(nil)
	for _, state := range []string{"REJECTED", "CONFLICTED", "FAILED", "RELEASED"} {
		w.is("b-rr-1", state)
		h.event("b-rr-1")
		h.looks()
		h.wantCriterion(a.ID, AutoResolveWaiting, "")
	}
	w.is("b-rr-1", "FINALIZED")
	h.event("b-rr-1")
	if h.looks() != 0 {
		t.Fatal("nothing is due")
	}
	h.wantCriterion(a.ID, AutoResolveMet, "")
	h.wantStarts("app-a", 1)
	h.wantStarts("app-d", 0)
	if w.readsOf("b-rr-1") != 5 || w.readsOf("c-rr-1") != 0 {
		t.Fatalf("reads %v", w.reads)
	}
	// The event again, and one of a request nobody waits for.
	h.event("b-rr-1")
	h.event("x-rr-9")
	h.looks()
	h.wantStarts("app-a", 1)
	if w.readsOf("b-rr-1") != 5 {
		t.Fatal("what has started is not read again")
	}
}

func TestATogglesValueStartsTheDeployment(t *testing.T) {
	h := newHarness(t)
	var mu sync.Mutex
	values, origins, people := map[string]string{"new-ui": "false"}, []string{}, []string{}
	h.toggles.handle(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		origins = append(origins, r.Header.Get(httpx.HeaderOrigin))
		people = append(people, r.Header.Get(httpx.HeaderOnBehalfOf))
		value, ok := values[strings.Split(r.URL.Path, "/")[4]]
		if !ok {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_, _ = w.Write([]byte(value))
	})
	r, other := h.held("a", "a-rr-1"), h.held("b", "b-rr-1")
	// The caller's chain and person are not those of the read.
	caller := httpx.With(h.ctx, httpx.Incoming{OnBehalfOf: "alice", OriginTraceID: strings.Repeat("a", 32)})
	if _, err := h.e.AutoResolve.Set(caller, r.ID, forToggle("new-ui", true), "alice"); err != nil {
		t.Fatal(err)
	}
	h.wantCriterion(r.ID, AutoResolveWaiting, "")
	got := h.set(other.ID, forToggle("new-ui", false))
	if deref(got.ApprovedBy) != "auto-resolve (toggle new-ui is false)" || *got.AutoResolve.Value {
		t.Fatalf("met at once: %+v", got)
	}
	mu.Lock()
	values["new-ui"] = "true"
	mu.Unlock()
	if err := h.e.AutoResolve.ToggleChanged(h.ctx, "new-ui"); err != nil {
		t.Fatal(err)
	}
	h.looks()
	if got := h.wantCriterion(r.ID, AutoResolveMet, ""); deref(got.GateDetail) != "started by itself: toggle new-ui is true" {
		t.Fatalf("request %+v", got)
	}
	h.wantStarts("app-a", 1)
	slices.Sort(origins)
	if len(origins) != 5 || len(slices.Compact(origins)) != 5 || slices.Contains(origins, strings.Repeat("a", 32)) || len(origins[0]) != 32 {
		t.Fatalf("each read is a chain of its own: %v", origins)
	}
	for _, p := range people {
		if p != "" {
			t.Fatalf("a read for %q", p)
		}
	}

	c := h.held("c", "c-rr-1")
	if _, err := h.e.AutoResolve.Set(h.ctx, c.ID, forToggle("gone", true), ""); statusOf(t, err) != http.StatusBadRequest {
		t.Fatal("undeclared")
	}
	h.set(c.ID, forToggle("new-ui", false))
	mu.Lock()
	delete(values, "new-ui")
	mu.Unlock()
	_ = h.e.AutoResolve.ToggleChanged(h.ctx, "new-ui")
	h.looks()
	h.wantCriterion(c.ID, AutoResolveImpossible, "toggle new-ui is not declared any more")
	h.wantStarts("app-c", 0)
}

func TestAnEventBetweenTheReadAndTheWriteOfASetIsNotMissed(t *testing.T) {
	h := newHarness(t)
	w := newReleaseWorld(h)
	w.is("b-rr-1", "RELEASED")
	r := h.held("a", "a-rr-1")
	var once sync.Once
	// The answer to the first read is on its way when the request is finalized and its event arrives.
	w.breaks("b-rr-1", func(rw http.ResponseWriter, req *http.Request) {
		state := "FINALIZED"
		once.Do(func() { state = "RELEASED"; h.event("b-rr-1") })
		jsonReply(200, map[string]any{"request": map[string]any{"qualifiedId": "b-rr-1", "state": state}})(rw, req)
	})
	if got := h.set(r.ID, forRequest("b-rr-1")); got.AutoResolve.State != AutoResolveMet {
		t.Fatalf("criterion %+v", got.AutoResolve)
	}
	h.wantStarts("app-a", 1)
}

func TestExactlyOneOfManyStartsADeployment(t *testing.T) {
	h := newHarness(t)
	newReleaseWorld(h).is("b-rr-1", "FINALIZED")
	a := h.e.AutoResolve
	for round := range 40 {
		repository := fmt.Sprintf("r%d", round)
		r := h.held(repository, repository+"-rr-1")
		if err := h.q.SetAutoResolve(h.ctx, store.SetAutoResolveParams{
			RequestID: r.ID, Revision: ids.New().String(), ReleaseRequest: sp("b-rr-1"), SetBy: "bob", SetAt: time.Now(),
		}); err != nil {
			t.Fatal(err)
		}
		go_ := make(chan struct{})
		var wg sync.WaitGroup
		together := func(f func()) {
			wg.Add(1)
			go func() { defer wg.Done(); <-go_; f() }()
		}
		settled := func(err error) {
			if err != nil && statusOf(t, err) != http.StatusConflict {
				t.Error(err)
			}
		}
		together(func() { _ = a.ReleaseRequestChanged(h.ctx, "b-rr-1"); a.lookAtDue(h.ctx) })
		together(func() { a.plan(everything, a.now()); a.lookAtDue(h.ctx) })
		together(func() { _, err := a.Set(h.ctx, r.ID, forRequest("b-rr-1"), "alice"); settled(err) })
		var approved error
		together(func() { _, approved = h.e.ApproveRequest(h.ctx, r.ID, "carol"); settled(approved) })
		close(go_)
		wg.Wait()
		h.looks()
		h.wantStarts("app-"+repository, 1)
		got := h.request(r.ID)
		by, state := "auto-resolve (release request b-rr-1)", AutoResolveMet
		if approved == nil {
			by, state = "carol", AutoResolveNotUsed
		}
		if deref(got.ApprovedBy) != by || got.AutoResolve.State != state || deref(got.DeploymentID) != h.deployments(got.ApplicationName)[0].ID {
			t.Fatalf("round %d: %+v / %+v", round, got, got.AutoResolve)
		}
	}
}

func TestWhatChangesWhileACriterionIsReadStartsNothing(t *testing.T) {
	for name, c := range map[string]struct {
		change func(h *harness, id string) error
		state  string
	}{
		"removed": {func(h *harness, id string) error { _, err := h.e.AutoResolve.Remove(h.ctx, id); return err }, ""},
		"changed": {func(h *harness, id string) error {
			_, err := h.e.AutoResolve.Set(h.ctx, id, forRequest("c-rr-1"), "bob")
			return err
		}, AutoResolveWaiting},
		"declined": {func(h *harness, id string) error {
			_, err := h.e.DeclineRequest(h.ctx, id, "", "bob")
			return err
		}, AutoResolveNotUsed},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			w := newReleaseWorld(h)
			w.is("b-rr-1", "READY")
			w.is("c-rr-1", "READY")
			r := h.held("a", "a-rr-1")
			h.set(r.ID, forRequest("b-rr-1"))
			w.is("b-rr-1", "FINALIZED")
			w.onRead(func(id string, nth int) {
				if id == "b-rr-1" {
					if err := c.change(h, r.ID); err != nil {
						t.Error(err)
					}
				}
			})
			h.event("b-rr-1")
			h.looks()
			h.wantStarts("app-a", 0)
			got := h.request(r.ID)
			if got.ApprovedBy != nil || (got.AutoResolve == nil) != (c.state == "") || got.AutoResolve != nil && got.AutoResolve.State != c.state {
				t.Fatalf("request %+v / %+v", got, got.AutoResolve)
			}
		})
	}
}

// The same criterion again is another one too: what was decided on the first counts for nothing.
func TestTheRevisionIsCheckedInTheTransactionThatStarts(t *testing.T) {
	h := newHarness(t)
	w := newReleaseWorld(h)
	w.is("b-rr-1", "READY")
	r := h.held("a", "a-rr-1")
	h.set(r.ID, forRequest("b-rr-1"))
	old, err := h.q.GetWaitingAutoResolve(h.ctx, r.ID)
	if err != nil {
		t.Fatal(err)
	}
	h.set(r.ID, forRequest("b-rr-1"))
	keep := func(err error) error { return err }
	if err := h.e.AutoResolve.startMet(h.ctx, old.PdAutoResolve, sight{met: true}, keep); err != nil {
		t.Fatal(err)
	}
	if err := h.e.AutoResolve.end(h.ctx, old.PdAutoResolve, sight{}, "no"); err != nil {
		t.Fatal(err)
	}
	h.wantCriterion(r.ID, AutoResolveWaiting, "")
	h.wantStarts("app-a", 0)
}

func TestAPersonStartsOrDeclinesWhateverTheCriterionSays(t *testing.T) {
	h := newHarness(t)
	w := newReleaseWorld(h)
	w.is("b-rr-1", "READY")
	r := h.held("a", "a-rr-1")
	h.set(r.ID, forRequest("b-rr-1"))
	res, err := h.e.ApproveRequest(h.ctx, r.ID, "carol")
	if err != nil {
		t.Fatal(err)
	}
	got := res.DeploymentRequest
	if deref(got.ApprovedBy) != "carol" || deref(got.GateDetail) != "approved by carol" || got.AutoResolve.State != AutoResolveNotUsed {
		t.Fatalf("approved %+v / %+v", got, got.AutoResolve)
	}
	w.is("b-rr-1", "FINALIZED")
	h.event("b-rr-1")
	h.looks()
	h.wantStarts("app-a", 1)
	// It is not held any more.
	for _, err := range []error{second(h.e.AutoResolve.Set(h.ctx, r.ID, forRequest("b-rr-1"), "")), second(h.e.AutoResolve.Remove(h.ctx, r.ID))} {
		if statusOf(t, err) != http.StatusConflict {
			t.Fatal(err)
		}
		mustContain(t, err.Error(), "its gate already settled (MET, approved by carol)")
	}
	d := h.held("d", "d-rr-1")
	w.is("b-rr-1", "READY")
	h.set(d.ID, forRequest("b-rr-1"))
	if res, err = h.e.DeclineRequest(h.ctx, d.ID, "no", "bob"); err != nil || deref(res.DeploymentRequest.GateDetail) != "declined by bob: no" || res.DeploymentRequest.AutoResolve.State != AutoResolveNotUsed {
		t.Fatalf("declined %+v, %v", res.DeploymentRequest, err)
	}
}

func second[T any](_ T, err error) error { return err }

func TestASupersededRequestNeverStartsAndItsCriterionCanBeRemoved(t *testing.T) {
	h := newHarness(t)
	desk := newHoldDesk(h)
	w := newReleaseWorld(h)
	w.is("b-rr-1", "READY")
	r := h.held("a", "a-rr-1")
	h.set(r.ID, forRequest("b-rr-1"))
	h.seedRequest(reqSeed{app: "app-a", version: "1.0.1", repo: "repo-a", settled: true})
	w.is("b-rr-1", "WITHDRAWN")
	w.onRead(nil)
	h.event("b-rr-1")
	if h.looks() != 0 || w.readsOf("b-rr-1") != 0 {
		t.Fatal("it is not even read")
	}
	h.wantCriterion(r.ID, AutoResolveWaiting, "")
	h.wantStarts("app-a", 0)
	err := second(h.e.AutoResolve.Set(h.ctx, r.ID, forRequest("b-rr-1"), ""))
	if statusOf(t, err) != http.StatusConflict {
		t.Fatal(err)
	}
	mustContain(t, err.Error(), "is no longer the newest release")
	res, err := h.e.AutoResolve.Remove(h.ctx, r.ID)
	if err != nil || res.DeploymentRequest.AutoResolve != nil {
		t.Fatalf("removed: %+v, %v", res.DeploymentRequest.AutoResolve, err)
	}
	h.e.HoldIssues.Sweep(h.ctx)
	if len(desk.opened) != 0 {
		t.Fatalf("issues %v", desk.opened)
	}
}

// ---------------------------------------------------------------- the start of the process

// Run lists what a restart left QUEUED before any criterion may start something, so each is deployed once.
func TestTheStartOfTheProcessDeploysWhatIsMetAndWhatIsQueuedOnce(t *testing.T) {
	h := newHarness(t)
	newReleaseWorld(h).is("b-rr-1", "FINALIZED")
	a := h.held("a", "a-rr-1")
	if err := h.q.SetAutoResolve(h.ctx, store.SetAutoResolveParams{RequestID: a.ID, Revision: "r", ReleaseRequest: sp("b-rr-1"), SetBy: "bob", SetAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	dep := h.seedDeployment(depSeed{app: "app-q", status: "QUEUED", version: "1.0.0"})
	h.seedRequest(reqSeed{app: "app-q", version: "1.0.0", repo: "repo-q", settled: true, depID: dep.ID})
	starting := h.seedDeployment(depSeed{app: "app-s", status: "STARTING", version: "1.0.0", container: "dev-app-s"})
	h.seedRequest(reqSeed{app: "app-s", version: "1.0.0", repo: "repo-s", settled: true, depID: starting.ID})

	// The sweep asks docker about the STARTING one first. Nothing may start by then.
	var first sync.Once
	backThen := false
	h.docker.SetScript(func([]string) (swarmRes, bool) {
		first.Do(func() {
			h.e.AutoResolve.mu.Lock()
			backThen = h.e.AutoResolve.back
			h.e.AutoResolve.mu.Unlock()
		})
		return swarmRes{}, false
	})
	active := make(chan string, 10)
	h.events.mu.Lock()
	h.events.heard = func(e sentEvent) {
		if e.Name == "DeploymentActive" {
			active <- fmt.Sprint(e.Payload["applicationName"])
		}
	}
	h.events.mu.Unlock()

	ctx, cancel := contextWithCancel(h)
	defer cancel()
	h.e.Run(ctx)
	var deployed []string
	for len(deployed) < 3 {
		select {
		case app := <-active:
			deployed = append(deployed, app)
		case <-time.After(30 * time.Second):
			t.Fatalf("only %v were deployed", deployed)
		}
	}
	cancel()
	h.e.WaitStopped(10 * time.Second)
	slices.Sort(deployed)
	if !slices.Equal(deployed, []string{"app-a", "app-q", "app-s"}) || !backThen {
		t.Fatalf("deployed %v, held back during the sweep: %v", deployed, backThen)
	}
	h.wantCriterion(a.ID, AutoResolveMet, "")
	for _, app := range deployed {
		if rows := h.deployments(app); len(rows) != 1 || rows[0].Status != "ACTIVE" {
			t.Fatalf("%s: %+v", app, rows)
		}
		started := 0
		for _, e := range h.events.named("DeploymentStarted") {
			if e.Payload["applicationName"] == app {
				started++
			}
		}
		if started != 1 {
			t.Fatalf("%s was started %d times", app, started)
		}
	}
}

func TestASetBeforeTheStartupSweepStartsNothingUntilItIsOver(t *testing.T) {
	h := newHarness(t)
	w := newReleaseWorld(h)
	w.is("b-rr-1", "FINALIZED")
	r := h.held("a", "a-rr-1")
	h.e.AutoResolve.holdBack()
	if got := h.set(r.ID, forRequest("b-rr-1")); got.AutoResolve.State != AutoResolveWaiting || w.readsOf("b-rr-1") != 1 {
		t.Fatalf("criterion %+v", got.AutoResolve)
	}
	h.wantStarts("app-a", 0)
	// What begin leaves for the keeper to do.
	h.e.AutoResolve.back = false
	h.looks()
	h.wantStarts("app-a", 1)
}

func TestTheKeeperSleepsUntilItIsWokenOrSomethingIsDue(t *testing.T) {
	h := newHarness(t)
	w := newReleaseWorld(h)
	c := h.clocked()
	w.is("b-rr-1", "READY")
	r := h.held("a", "a-rr-1")
	h.set(r.ID, forRequest("b-rr-1"))
	sleeps, rings := make(chan time.Duration, 100), make(chan time.Time)
	h.e.AutoResolve.After = func(d time.Duration) <-chan time.Time { sleeps <- d; return rings }
	// It can be woken once more by what it planned itself, and then sleeps as long again.
	sleepsFor := func(want time.Duration) {
		for d := range sleeps {
			if d == want {
				return
			}
			if d > want {
				t.Fatalf("sleeps %s, not %s", d, want)
			}
		}
	}
	w.breaks("b-rr-1", jsonReply(500, nil))
	ctx, cancel := contextWithCancel(h)
	h.e.AutoResolve.begin(ctx)
	sleepsFor(5 * time.Second) // the read at the start failed
	c.add(5 * time.Second)
	rings <- c.now()
	sleepsFor(10 * time.Second)
	w.breaks("b-rr-1", nil)
	w.is("b-rr-1", "FINALIZED")
	ran, heard := make(chan struct{}), sync.Once{}
	h.events.mu.Lock()
	h.events.heard = func(sentEvent) { heard.Do(func() { close(ran) }) }
	h.events.mu.Unlock()
	h.event("b-rr-1") // wakes it
	<-ran
	cancel()
	<-h.e.AutoResolve.stopped()
	h.wantStarts("app-a", 1)
}

// ---------------------------------------------------------------- what cannot be read

func TestAnOwnerThatDoesNotAnswerIsAskedAgainWithGrowingPauses(t *testing.T) {
	for name, answer := range map[string]http.HandlerFunc{
		"500":                 jsonReply(500, nil),
		"403":                 jsonReply(403, nil),
		"a proxy's 404":       func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) },
		"a 404 of no request": jsonReply(404, map[string]string{"code": "NO_SUCH_REPOSITORY"}),
		"no release request":  jsonReply(200, map[string]any{}),
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			w := newReleaseWorld(h)
			c := h.clocked()
			w.is("b-rr-1", "READY")
			w.is("c-rr-1", "READY")
			r, other := h.held("a", "a-rr-1"), h.held("d", "d-rr-1")
			h.set(r.ID, forRequest("b-rr-1"))
			h.set(other.ID, forRequest("c-rr-1"))
			w.breaks("b-rr-1", answer)
			w.onRead(nil)
			h.event("b-rr-1")
			for i, want := range []int{5, 10, 20, 40, 80, 160, 300, 300, 300} {
				pause := h.looks()
				if pause != time.Duration(want)*time.Second || w.readsOf("b-rr-1") != i+1 {
					t.Fatalf("look %d: pause %s after %d reads", i, pause, w.readsOf("b-rr-1"))
				}
				c.add(pause - time.Second)
				if h.looks() != time.Second || w.readsOf("b-rr-1") != i+1 {
					t.Fatal("read before the pause was over")
				}
				c.add(time.Second)
			}
			got := h.request(r.ID)
			if got.AutoResolve.State != AutoResolveWaiting || got.GateSettledAt != nil {
				t.Fatalf("it stays held: %+v", got.AutoResolve)
			}
			mustContain(t, deref(got.AutoResolve.Detail), "release request b-rr-1 could not be read: ")
			// A read that works clears it, and the pauses start again.
			w.breaks("b-rr-1", nil)
			if h.looks() != 0 {
				t.Fatal("nothing is due any more")
			}
			h.wantCriterion(r.ID, AutoResolveWaiting, "")
			reads := w.readsOf("b-rr-1")
			c.add(24 * time.Hour)
			if h.looks() != 0 || w.readsOf("b-rr-1") != reads || w.readsOf("c-rr-1") != 0 {
				t.Fatal("something was read although nothing is due")
			}
			w.breaks("b-rr-1", answer)
			h.event("b-rr-1")
			if h.looks() != 5*time.Second {
				t.Fatal("the first pause again")
			}
			// An event looks at once.
			w.breaks("b-rr-1", nil)
			w.is("b-rr-1", "FINALIZED")
			h.event("b-rr-1")
			h.looks()
			h.wantStarts("app-a", 1)
		})
	}
}

func TestAToggleThatCannotBeReadKeepsTheDeploymentHeld(t *testing.T) {
	h := newHarness(t)
	h.clocked()
	r := h.held("a", "a-rr-1")
	answer := func(status int, body string) {
		h.toggles.handle(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status); _, _ = w.Write([]byte(body)) })
	}
	answer(503, "")
	if err := second(h.e.AutoResolve.Set(h.ctx, r.ID, forToggle("new-ui", true), "")); statusOf(t, err) != http.StatusServiceUnavailable {
		t.Fatal(err)
	}
	if h.request(r.ID).AutoResolve != nil {
		t.Fatal("nothing was written")
	}
	answer(200, "false")
	h.set(r.ID, forToggle("new-ui", true))
	answer(404, "")
	_ = h.e.AutoResolve.ToggleChanged(h.ctx, "new-ui")
	if h.looks() != 5*time.Second {
		t.Fatal("asked again")
	}
	h.wantCriterion(r.ID, AutoResolveWaiting, "toggle new-ui could not be read: toggles: qits-toggles answered 404 for new-ui")

	h.e.Toggles = nil
	if err := second(h.e.AutoResolve.Set(h.ctx, r.ID, forToggle("new-ui", true), "")); statusOf(t, err) != http.StatusServiceUnavailable {
		t.Fatal(err)
	}
	h.e.Release = nil
	if err := second(h.e.AutoResolve.Set(h.ctx, r.ID, forRequest("b-rr-1"), "")); statusOf(t, err) != http.StatusServiceUnavailable {
		t.Fatal(err)
	}
}

func TestWhatKeepsAMetDeploymentFromStarting(t *testing.T) {
	h := newHarness(t)
	c := h.clocked()
	newReleaseWorld(h).is("b-rr-1", "FINALIZED")
	r := h.held("a", "a-rr-1")
	h.git.answer("1.0.0", specPath, 500, "")
	got := h.set(r.ID, forRequest("b-rr-1"))
	if got.AutoResolve.State != AutoResolveWaiting || got.GateSettledAt != nil {
		t.Fatalf("criterion %+v", got.AutoResolve)
	}
	mustContain(t, deref(got.AutoResolve.Detail), "release request b-rr-1 is FINALIZED, but it could not be started: could not read the spec of app-a@1.0.0")
	h.wantStarts("app-a", 0)
	h.setByTheOneBefore(r.ID, sp("b-rr-1"), nil, nil)
	h.e.AutoResolve.look(h.ctx, r.ID)
	if project := h.request(r.ID).AutoResolve.ProjectSlug; deref(project) != "proj-1" {
		t.Fatalf("project %q: it was read, although the start failed", deref(project))
	}
	c.add(h.looks())
	h.spec("1.0.0", "routes: /x\n")
	h.looks()
	h.wantCriterion(r.ID, AutoResolveMet, "")
	h.wantStarts("app-a", 1)

	// What only a person can change ends the criterion.
	gone := h.held("g", "g-rr-1")
	if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment_request SET environment_id = NULL WHERE id = $1", gone.ID); err != nil {
		t.Fatal(err)
	}
	h.set(gone.ID, forRequest("b-rr-1"))
	h.wantCriterion(gone.ID, AutoResolveImpossible, "it names a tier that no longer exists")

	bound := h.held("x", "x-rr-1")
	dep := h.seedDeployment(depSeed{app: "app-x", status: "ACTIVE", version: "0.9.0", container: "dev-app-x"})
	h.seedRequest(reqSeed{app: "app-x", version: "0.9.0", repo: "repo-other", repoName: "other", project: "proj-1", settled: true, depID: dep.ID})
	h.set(bound.ID, forRequest("b-rr-1"))
	got = h.request(bound.ID)
	if got.AutoResolve.State != AutoResolveImpossible || got.AutoResolve.EndedAt == nil || got.GateSettledAt != nil {
		t.Fatalf("criterion %+v", got.AutoResolve)
	}
	mustContain(t, deref(got.AutoResolve.Detail), "it cannot be approved: .config/qits/deployments.yml of app-x@1.0.0: the application app-x belongs to")
	if h.looks() != 0 {
		t.Fatal("it is not tried again")
	}
}

func TestTheTablesFailing(t *testing.T) {
	h := newHarness(t)
	h.clocked()
	r := h.held("a", "a-rr-1")
	open := h.e.Pool
	h.e.Pool = closedPool(t)
	a := h.e.AutoResolve
	for name, call := range map[string]func() error{
		"set":           func() error { return second(a.Set(h.ctx, r.ID, forToggle("new-ui", true), "")) },
		"toggle claims": func() error { return second(a.ToggleClaims(h.ctx)) },
		"an event":      func() error { return a.ReleaseRequestChanged(h.ctx, "b-rr-1") },
	} {
		if err := call(); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	a.plan(everything, a.now())
	a.plan(r.ID, a.now())
	if h.looks() != 5*time.Second || len(a.due) != 2 {
		t.Fatalf("both are read again: %v", a.due)
	}
	h.e.Pool = open
}

// ---------------------------------------------------------------- what a release request says

func TestWhatAReleaseRequestSays(t *testing.T) {
	h := newHarness(t)
	w := newReleaseWorld(h)
	w.is("ready-rr-1", "READY")
	w.is("done-rr-1", "FINALIZED", "ticket/x-1", "ticket/x-2")
	w.is("withdrawn-rr-1", "WITHDRAWN")
	w.is("obsolete-rr-1", "OBSOLETE")
	w.replaced("lost-rr-1", "nobody-rr-1")
	w.replaced("whole-rr-1", "whole-rr-2", "ticket/x-1")
	w.replaced("whole-rr-2", "done-rr-1", "ticket/x-1")
	w.replaced("part-rr-1", "done-rr-1", "ticket/x-3")
	w.replaced("next-rr-1", "ready-rr-1")
	w.replaced("over-rr-1", "withdrawn-rr-1")
	for i := range 25 {
		w.replaced(fmt.Sprintf("long-rr-%d", i), fmt.Sprintf("long-rr-%d", i+1))
	}
	w.is("long-rr-25", "FINALIZED")
	for id, want := range map[string]sight{
		"ready-rr-1":     {},
		"done-rr-1":      {met: true},
		"withdrawn-rr-1": {impossible: "release request withdrawn-rr-1 was withdrawn"},
		"obsolete-rr-1":  {impossible: "release request obsolete-rr-1 is obsolete, and no other one took its place"},
		"lost-rr-1":      {impossible: "release request lost-rr-1 is obsolete, and no other one took its place"},
		"nobody-rr-1":    {unknown: true, impossible: "qits-release knows no release request nobody-rr-1 any more"},
		"whole-rr-1":     {met: true, follows: sp("done-rr-1")},
		"part-rr-1":      {follows: sp("done-rr-1"), impossible: "release request part-rr-1 was replaced by done-rr-1, which was released without its branch ticket/x-3"},
		"next-rr-1":      {follows: sp("ready-rr-1")},
		"over-rr-1":      {follows: sp("withdrawn-rr-1"), impossible: "release request over-rr-1 was replaced by withdrawn-rr-1, which was withdrawn"},
		"long-rr-5":      {met: true, follows: sp("long-rr-25")},
		"long-rr-4":      {follows: sp("long-rr-24"), impossible: "release request long-rr-4 was replaced more than 20 times"},
	} {
		got, err := h.e.AutoResolve.readRelease(h.ctx, id, map[string]requestFacts{})
		if err != nil || got.met != want.met || got.impossible != want.impossible || got.unknown != want.unknown || got.request != id || deref(got.follows) != deref(want.follows) {
			t.Errorf("%s: %+v, %v", id, got, err)
		}
	}
}

func TestASuccessorIsFollowedAndNamed(t *testing.T) {
	h := newHarness(t)
	w := newReleaseWorld(h)
	w.is("b-rr-1", "READY", "ticket/x-1")
	r := h.held("a", "a-rr-1")
	h.set(r.ID, forRequest("b-rr-1"))
	w.replaced("b-rr-1", "b-rr-2", "ticket/x-1")
	w.is("b-rr-2", "READY", "ticket/x-1")
	h.event("b-rr-1")
	h.looks()
	if got := h.wantCriterion(r.ID, AutoResolveWaiting, ""); deref(got.AutoResolve.Follows) != "b-rr-2" {
		t.Fatalf("follows %v", got.AutoResolve.Follows)
	}
	w.is("b-rr-2", "FINALIZED", "ticket/x-1")
	h.event("b-rr-2") // the successor's own event finds it
	h.looks()
	got := h.wantCriterion(r.ID, AutoResolveMet, "")
	if deref(got.GateDetail) != "started by itself: release request b-rr-1 was replaced by b-rr-2, which is FINALIZED" || deref(got.ApprovedBy) != "auto-resolve (release request b-rr-1)" {
		t.Fatalf("request %+v", got)
	}
}

func TestAnEventOfASuccessorBeforeItIsFollowedIsNotMissed(t *testing.T) {
	h := newHarness(t)
	w := newReleaseWorld(h)
	w.is("b-rr-1", "READY")
	r := h.held("a", "a-rr-1")
	h.set(r.ID, forRequest("b-rr-1"))
	w.replaced("b-rr-1", "b-rr-2")
	var once sync.Once
	w.breaks("b-rr-2", func(rw http.ResponseWriter, req *http.Request) {
		state := "FINALIZED"
		once.Do(func() { state = "RELEASED"; h.event("b-rr-2") })
		jsonReply(200, map[string]any{"request": map[string]any{"qualifiedId": "b-rr-2", "state": state, "sources": []map[string]string{{"name": "main"}}}})(rw, req)
	})
	h.event("b-rr-1")
	h.looks()
	h.wantCriterion(r.ID, AutoResolveMet, "")
	h.wantStarts("app-a", 1)
}

// ---------------------------------------------------------------- the project of a release request

// setByTheOneBefore writes a criterion with the statement of the deployer that did not store the project
// (V0014). It left such rows, and it writes them again when it is put back.
func (h *harness) setByTheOneBefore(id string, request, toggle *string, value *bool) {
	h.t.Helper()
	if _, err := h.pool.Exec(h.ctx, `INSERT INTO pd_auto_resolve (request_id, revision, release_request, follows, toggle, toggle_value, state, set_by, set_at)
VALUES ($1, $2, $3, $4, $5, $6, 'WAITING', $7, $8)
ON CONFLICT (request_id) DO UPDATE
SET revision = EXCLUDED.revision, release_request = EXCLUDED.release_request, follows = EXCLUDED.follows,
    toggle = EXCLUDED.toggle, toggle_value = EXCLUDED.toggle_value, state = EXCLUDED.state, detail = NULL,
    set_by = EXCLUDED.set_by, set_at = EXCLUDED.set_at, ended_at = NULL, issue = NULL`,
		id, ids.New().String(), request, nil, toggle, value, "bob", time.Now()); err != nil {
		h.t.Fatal(err)
	}
}

// inProject moves a release request to a project; "" is one that names none.
func (w *releaseWorld) inProject(id, slug string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.requests[id]["projectSlug"] = slug
}

func (h *harness) wantProject(id, state, detail, slug string) {
	h.t.Helper()
	if got := h.wantCriterion(id, state, detail).AutoResolve.ProjectSlug; deref(got) != slug || (got == nil) != (slug == "") {
		h.t.Fatalf("project %q, want %q", deref(got), slug)
	}
}

func TestTheProjectOfTheReleaseRequestIsShown(t *testing.T) {
	h := newHarness(t)
	w := newReleaseWorld(h)
	h.toggles.handle(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("false")) })
	w.is("b-rr-1", "READY")
	w.inProject("b-rr-1", "other")
	w.is("c-rr-1", "READY")
	w.inProject("c-rr-1", "")
	r := h.held("a", "a-rr-1")
	h.set(r.ID, forRequest("b-rr-1"))
	h.wantProject(r.ID, AutoResolveWaiting, "", "other")
	h.set(r.ID, forRequest("c-rr-1")) // what was known of the one before does not count
	h.wantProject(r.ID, AutoResolveWaiting, "", "")
	h.set(r.ID, forRequest("b-rr-1"))
	h.set(r.ID, forToggle("new-ui", true))
	h.wantProject(r.ID, AutoResolveWaiting, "", "")

	// The successor names it when the first one does not.
	w.is("c-rr-2", "READY")
	w.inProject("c-rr-2", "third")
	w.replaced("c-rr-1", "c-rr-2")
	w.inProject("c-rr-1", "")
	h.set(r.ID, forRequest("c-rr-1"))
	h.wantProject(r.ID, AutoResolveWaiting, "", "third")
	// It is kept when nobody names it any more.
	w.mu.Lock()
	delete(w.requests, "c-rr-1")
	w.mu.Unlock()
	h.event("c-rr-1")
	h.looks()
	h.wantProject(r.ID, AutoResolveImpossible, "qits-release knows no release request c-rr-1 any more", "third")
}

func TestACriterionFromBeforeGetsItsProjectWithTheFirstReadThatSucceeds(t *testing.T) {
	h := newHarness(t)
	h.clocked()
	w := newReleaseWorld(h)
	atTheStart := func() { h.e.AutoResolve.plan(everything, h.e.AutoResolve.now()); h.looks() }
	waits, met, gone := h.held("a", "a-rr-1"), h.held("m", "m-rr-1"), h.held("g", "g-rr-1")
	w.is("b-rr-1", "READY")
	w.is("f-rr-1", "FINALIZED")
	w.is("w-rr-1", "WITHDRAWN")
	h.setByTheOneBefore(waits.ID, sp("b-rr-1"), nil, nil)
	h.setByTheOneBefore(met.ID, sp("f-rr-1"), nil, nil)
	h.setByTheOneBefore(gone.ID, sp("w-rr-1"), nil, nil)
	h.wantProject(waits.ID, AutoResolveWaiting, "", "")

	w.breaks("b-rr-1", jsonReply(503, map[string]string{}))
	atTheStart()
	h.wantProject(waits.ID, AutoResolveWaiting, "release request b-rr-1 could not be read: qits-release answered 503", "")
	h.wantProject(met.ID, AutoResolveMet, "", "proj-1")
	h.wantProject(gone.ID, AutoResolveImpossible, "release request w-rr-1 was withdrawn", "proj-1")

	// Without an error on it before, nothing but the project changes.
	h.setByTheOneBefore(waits.ID, sp("b-rr-1"), nil, nil)
	w.breaks("b-rr-1", nil)
	w.onRead(nil)
	atTheStart()
	h.wantProject(waits.ID, AutoResolveWaiting, "", "proj-1")
	if n := w.readsOf("b-rr-1"); n != 2 {
		t.Fatalf("%d reads: the one that writes it, and the one after that write", n)
	}
	atTheStart()
	if n := w.readsOf("b-rr-1"); n != 3 {
		t.Fatalf("%d reads: once it is known nothing is written", n)
	}

	// The deployer before this one is put back, and somebody sets a toggle there: the project stays in
	// the row, and is not shown.
	yes := true
	h.setByTheOneBefore(waits.ID, nil, sp("new-ui"), &yes)
	h.wantProject(waits.ID, AutoResolveWaiting, "", "")
}

// ---------------------------------------------------------------- what is refused

func TestWhatASetRefuses(t *testing.T) {
	h := newHarness(t)
	w := newReleaseWorld(h)
	w.is("b-rr-1", "WITHDRAWN")
	w.is("c-rr-1", "OBSOLETE")
	w.is("d-rr-1", "READY")
	w.breaks("e-rr-1", func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) })
	r := h.held("a", "a-rr-1")
	free := h.seedRequest(reqSeed{app: "free", version: "1", repo: "r", settled: true})
	yes := true
	for name, c := range map[string]struct {
		id     string
		c      AutoResolveCriterion
		status int
		says   string
	}{
		"nothing":              {r.ID, AutoResolveCriterion{}, 400, "either a release request or a toggle"},
		"both":                 {r.ID, AutoResolveCriterion{ReleaseRequest: "d-rr-1", Toggle: "new-ui", Value: &yes}, 400, "either a release request or a toggle"},
		"a value alone":        {r.ID, AutoResolveCriterion{ReleaseRequest: "d-rr-1", Value: &yes}, 400, "only a toggle has a value"},
		"a toggle alone":       {r.ID, AutoResolveCriterion{Toggle: "new-ui"}, 400, "true or false"},
		"no slug":              {r.ID, forToggle("New UI", true), 400, "Invalid toggle slug"},
		"no request id":        {r.ID, forRequest("../d-rr-1"), 400, "Invalid release request id"},
		"an unknown request":   {r.ID, forRequest("x-rr-1"), 400, "qits-release knows no release request x-rr-1"},
		"a withdrawn one":      {r.ID, forRequest("b-rr-1"), 409, "app-a@1.0.0 cannot wait for b-rr-1: release request b-rr-1 was withdrawn"},
		"an obsolete one":      {r.ID, forRequest("c-rr-1"), 409, "no other one took its place"},
		"the own one":          {r.ID, forRequest("A-rr-1"), 409, "cannot wait for a-rr-1: a-rr-1 is the release request of this deployment"},
		"a proxy's 404":        {r.ID, forRequest("e-rr-1"), 503, "nothing was changed"},
		"no such deployment":   {"nope", forRequest("d-rr-1"), 404, "No deployment request nope"},
		"one that is not held": {free.ID, forRequest("d-rr-1"), 409, "was not held, so there is nothing to start by itself"},
	} {
		w.is("a-rr-1", "RELEASED")
		err := second(h.e.AutoResolve.Set(h.ctx, c.id, c.c, ""))
		if statusOf(t, err) != c.status || !strings.Contains(err.Error(), c.says) {
			t.Errorf("%s: %d %v", name, statusOf(t, err), err)
		}
	}
	if h.request(r.ID).AutoResolve != nil {
		t.Fatal("nothing was written")
	}
	if err := second(h.e.AutoResolve.Remove(h.ctx, "nope")); statusOf(t, err) != 404 {
		t.Fatal(err)
	}
	if err := second(h.e.AutoResolve.Remove(h.ctx, free.ID)); statusOf(t, err) != 409 {
		t.Fatal(err)
	}
	if err := second(h.e.AutoResolve.Remove(h.ctx, r.ID)); err != nil {
		t.Fatal("there is nothing to remove, which is fine", err)
	}
	// A refused change leaves the criterion as it was.
	h.set(r.ID, forRequest("d-rr-1"))
	if err := second(h.e.AutoResolve.Set(h.ctx, r.ID, forRequest("b-rr-1"), "")); err == nil {
		t.Fatal("refused")
	}
	if got := h.wantCriterion(r.ID, AutoResolveWaiting, ""); deref(got.AutoResolve.ReleaseRequest) != "d-rr-1" {
		t.Fatalf("criterion %+v", got.AutoResolve)
	}
}

func (h *harness) refused(id, target, says string) {
	h.t.Helper()
	err := second(h.e.AutoResolve.Set(h.ctx, id, forRequest(target), "alice"))
	if statusOf(h.t, err) != http.StatusConflict {
		h.t.Fatal(err)
	}
	mustContain(h.t, err.Error(), says)
}

func TestACircleIsRefusedAndSaidInWords(t *testing.T) {
	h := newHarness(t)
	w := newReleaseWorld(h)
	for _, id := range []string{"a-rr-1", "b-rr-1", "c-rr-1"} {
		w.is(id, "RELEASED")
	}
	w.is("a-rr-2", "READY")
	a, b, c := h.held("a", "a-rr-1"), h.held("b", "b-rr-1"), h.held("c", "c-rr-1")
	// Another application than the repository's, of the same request: one node.
	b2 := h.seedRequest(reqSeed{app: "else", version: "1.0.0", repo: "repo-b", repoName: "b", project: "proj-1", gate: "UNMET", hold: true, qid: "b-rr-1"})

	h.set(b2.ID, forRequest("a-rr-1"))
	h.refused(a.ID, "b-rr-1", "app-a@1.0.0 cannot wait for b-rr-1: they would wait for each other. b-rr-1 waits for this deployment")
	h.set(c.ID, forRequest("b-rr-1"))
	h.refused(a.ID, "c-rr-1", "c-rr-1 waits for b-rr-1, which waits for this deployment")
	h.refused(a.ID, "a-rr-2", "a-rr-2 is released only after a-rr-1, whose deployment is held here")
	h.refused(b.ID, "c-rr-1", "c-rr-1 waits for this deployment")

	// What it needs of a request on the way cannot be read: nothing is decided.
	w.breaks("b-rr-1", jsonReply(500, nil))
	if err := second(h.e.AutoResolve.Set(h.ctx, a.ID, forRequest("c-rr-1"), "")); statusOf(t, err) != http.StatusServiceUnavailable {
		t.Fatal(err)
	}
	w.breaks("b-rr-1", nil)

	// Once a link is gone there is no circle.
	if _, err := h.e.AutoResolve.Remove(h.ctx, b2.ID); err != nil {
		t.Fatal(err)
	}
	h.set(a.ID, forRequest("c-rr-1"))

	// A deployment that no release request released is in no circle, nor is one of another project.
	h.set(h.held("n", "").ID, forRequest("a-rr-2"))
	h.seedProject("proj-2", "proj-2", false)
	other := h.seedRequest(reqSeed{app: "app-o", version: "1.0.0", repo: "repo-o", repoName: "d", project: "proj-2", gate: "UNMET", hold: true, qid: "od-rr-1"})
	w.is("d-rr-2", "READY")
	h.set(other.ID, forRequest("d-rr-2"))
}

func TestOfTwoSetsThatCloseACircleTogetherOneIsRefused(t *testing.T) {
	h := newHarness(t)
	w := newReleaseWorld(h)
	for round := range 40 {
		x, y := fmt.Sprintf("x%d", round), fmt.Sprintf("y%d", round)
		w.is(x+"-rr-1", "RELEASED")
		w.is(y+"-rr-1", "RELEASED")
		rows := []store.PdDeploymentRequest{h.held(x, x+"-rr-1"), h.held(y, y+"-rr-1")}
		errs := make([]error, 2)
		ready := make(chan struct{})
		var wg sync.WaitGroup
		for i, target := range []string{y + "-rr-1", x + "-rr-1"} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-ready
				_, errs[i] = h.e.AutoResolve.Set(h.ctx, rows[i].ID, forRequest(target), "")
			}()
		}
		close(ready)
		wg.Wait()
		refused := errors.Join(errs...)
		if (errs[0] == nil) == (errs[1] == nil) || statusOf(t, refused) != http.StatusConflict {
			t.Fatalf("round %d: %v", round, errs)
		}
		mustContain(t, refused.Error(), "they would wait for each other")
	}
}

func TestASuccessorThatClosesACircleEndsOnlyThatCriterion(t *testing.T) {
	h := newHarness(t)
	desk := newHoldDesk(h)
	w := newReleaseWorld(h)
	w.is("a-rr-1", "RELEASED")
	w.is("b-rr-1", "RELEASED")
	w.is("c-rr-1", "READY")
	a, b := h.held("a", "a-rr-1"), h.held("b", "b-rr-1")
	h.set(a.ID, forRequest("c-rr-1"))
	h.set(b.ID, forRequest("a-rr-1"))
	w.replaced("c-rr-1", "b-rr-1")
	w.breaks("b-rr-1", jsonReply(500, nil))
	h.event("c-rr-1")
	h.looks()
	if got := h.request(a.ID).AutoResolve; got.State != AutoResolveWaiting || got.Follows != nil {
		t.Fatalf("not decided: %+v", got)
	}
	w.breaks("b-rr-1", nil)
	h.event("c-rr-1")
	h.event("a-rr-1")
	h.looks()
	h.wantCriterion(a.ID, AutoResolveImpossible, "release request c-rr-1 was replaced by b-rr-1, and they would wait for each other. b-rr-1 waits for this deployment")
	h.wantCriterion(b.ID, AutoResolveWaiting, "")
	h.e.HoldIssues.Sweep(h.ctx)
	if len(desk.opened) != 1 || !strings.Contains(desk.opened[0]["title"].(string), "app-a@") {
		t.Fatalf("issues %v", desk.opened)
	}

	// The successor can be the own request.
	w.is("d-rr-1", "READY")
	w.is("e-rr-1", "RELEASED")
	e := h.held("e", "e-rr-1")
	h.set(e.ID, forRequest("d-rr-1"))
	w.replaced("d-rr-1", "e-rr-1")
	h.event("d-rr-1")
	h.looks()
	got := h.request(e.ID).AutoResolve
	if got.State != AutoResolveImpossible {
		t.Fatalf("criterion %+v", got)
	}
	mustContain(t, deref(got.Detail), "e-rr-1 is the release request of this deployment")
}

func TestToggleClaims(t *testing.T) {
	h := newHarness(t)
	newReleaseWorld(h).is("b-rr-1", "READY")
	h.toggles.handle(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("false")) })
	waits, over, declined, request := h.held("a", "a-rr-1"), h.held("o", "o-rr-1"), h.held("d", "d-rr-1"), h.held("r", "r-rr-1")
	for _, r := range []store.PdDeploymentRequest{waits, over, declined} {
		h.set(r.ID, forToggle("new-ui", true))
	}
	h.set(request.ID, forRequest("b-rr-1"))
	h.seedRequest(reqSeed{app: "app-o", version: "1.0.1", repo: "repo-o", settled: true})
	if _, err := h.e.DeclineRequest(h.ctx, declined.ID, "", ""); err != nil {
		t.Fatal(err)
	}
	claims, err := h.e.AutoResolve.ToggleClaims(h.ctx)
	if err != nil || len(claims) != 1 || claims[0].Slug != "new-ui" || !claims[0].Value || claims[0].ApplicationName != "app-a" || claims[0].Version != "1.0.0" || deref(claims[0].EnvironmentName) != "dev" {
		t.Fatalf("claims %+v, %v", claims, err)
	}
	if _, err := h.e.AutoResolve.Remove(h.ctx, waits.ID); err != nil {
		t.Fatal(err)
	}
	if claims, err := h.e.AutoResolve.ToggleClaims(h.ctx); err != nil || claims == nil || len(claims) != 0 {
		t.Fatalf("an empty list: %v, %v", claims, err)
	}
}

var _ ToggleReader = (*peers.Toggles)(nil)
