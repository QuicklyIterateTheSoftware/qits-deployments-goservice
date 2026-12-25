package deploy

// Ported from PdHoldIssuesTest. The Java issue text ("<qid> was held by <who> for a
// person's approval; ...") and the supersede sentence naming the newer version are
// worded differently in the Go port (see the qits-4297 report), so these tests pin
// the structure Go keeps: one issue per held tip, the approve command whole, the
// 280-character limit, and one resolution per settlement.

import (
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"
)

type holdDesk struct {
	mu       sync.Mutex
	opened   []map[string]any
	resolved map[string]string
	nextQID  atomic.Int32
	down     atomic.Bool
}

func newHoldDesk(h *harness) *holdDesk {
	d := &holdDesk{resolved: map[string]string{}}
	h.projects.handle(func(w http.ResponseWriter, r *http.Request) {
		if d.down.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/projects/api/work":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			d.mu.Lock()
			d.opened = append(d.opened, body)
			d.mu.Unlock()
			qid := "qits-" + string(rune('0'+d.nextQID.Add(1)))
			jsonReply(http.StatusCreated, map[string]string{"qualifiedId": qid})(w, r)
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/status"):
			var body map[string]string
			_ = json.NewDecoder(r.Body).Decode(&body)
			qid := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/projects/api/work/"), "/status")
			d.mu.Lock()
			d.resolved[qid] = body["reason"]
			d.mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	})
	return d
}

func releaseDesk(h *harness, holder, reason, source string) {
	h.release.handle(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/release/api/repositories/") {
			http.NotFound(w, r)
			return
		}
		jsonReply(200, map[string]any{"request": map[string]any{
			"deployHoldBy": holder, "deployHoldReason": reason, "sources": []map[string]string{{"name": "main"}, {"name": source}},
		}})(w, r)
	})
}

func TestAHeldDeployFilesOneIssueNamingTheRequestTheHolderAndTheApproveCommand(t *testing.T) {
	h := newHarness(t)
	desk := newHoldDesk(h)
	releaseDesk(h, "developer", "waiting for the migration.", "ticket/qits-2725")
	h.spec("1.0.0", "routes: /x\n")
	heldBusRelease(h, "qits-x", "1.0.0", "qits-x-rr-3")
	held := h.requests("qits-x")[0]

	h.e.HoldIssues.Sweep(h.ctx)
	if len(desk.opened) != 1 {
		t.Fatalf("opened %v", desk.opened)
	}
	issue := desk.opened[0]
	if issue["project"] != "proj-1" || issue["title"] != "Deploy held: qits-x@1.0.0 in dev" || issue["relatedTo"] != "qits-2725" || issue["archetype"] != "ISSUE" {
		t.Fatalf("issue %v", issue)
	}
	desc := issue["description"].(string)
	mustContain(t, desc, "Held by developer: waiting for the migration.")
	if !strings.HasSuffix(desc, "approve --request "+held.ID+" (or decline).") || utf8.RuneCountInString(desc) > 280 {
		t.Fatalf("description %q", desc)
	}
	row, _ := h.q.GetDeploymentRequestByID(h.ctx, held.ID)
	if deref(row.HoldIssue) != "qits-1" {
		t.Fatalf("hold issue %v", row.HoldIssue)
	}
	h.e.HoldIssues.Sweep(h.ctx)
	if len(desk.opened) != 1 {
		t.Fatal("one issue, however many passes")
	}

	// An approval resolves the issue.
	if _, err := h.e.ApproveRequest(h.ctx, held.ID, "alice"); err != nil {
		t.Fatal(err)
	}
	h.e.HoldIssues.Sweep(h.ctx)
	if desk.resolved["qits-1"] != "Approved by alice; qits-x@1.0.0 deploys in dev." {
		t.Fatalf("resolution %q", desk.resolved["qits-1"])
	}
	row, _ = h.q.GetDeploymentRequestByID(h.ctx, held.ID)
	if row.HoldIssueResolvedAt == nil {
		t.Fatal("resolution recorded")
	}
}

func TestAnUnknownReleaseRequestStillFilesTheIssueWithoutAHolderOrItem(t *testing.T) {
	h := newHarness(t)
	desk := newHoldDesk(h)
	h.spec("1.0.0", "routes: /x\n")
	heldBusRelease(h, "qits-x", "1.0.0", "qits-x-rr-4")
	h.e.HoldIssues.Sweep(h.ctx)
	if len(desk.opened) != 1 {
		t.Fatal("filed")
	}
	if _, ok := desk.opened[0]["relatedTo"]; ok {
		t.Fatal("no related item")
	}
	if !strings.HasPrefix(desk.opened[0]["description"].(string), "Deployment request held for manual deployment.") {
		t.Fatalf("description %q", desk.opened[0]["description"])
	}
}

func TestADeclineResolvesTheIssueWithTheNote(t *testing.T) {
	h := newHarness(t)
	desk := newHoldDesk(h)
	h.spec("1.0.0", "routes: /x\n")
	heldBusRelease(h, "qits-x", "1.0.0", "")
	h.e.HoldIssues.Sweep(h.ctx)
	if _, err := h.e.DeclineRequest(h.ctx, h.requests("qits-x")[0].ID, "not now", "bob"); err != nil {
		t.Fatal(err)
	}
	h.e.HoldIssues.Sweep(h.ctx)
	if desk.resolved["qits-1"] != "Declined by bob: not now; qits-x@1.0.0 does not deploy." {
		t.Fatalf("resolution %q", desk.resolved["qits-1"])
	}
}

func TestANewerReleaseSupersedesTheHeldOneAndAnOvertakenHoldFilesNothing(t *testing.T) {
	h := newHarness(t)
	desk := newHoldDesk(h)
	h.spec("1.0.0", "routes: /x\n")
	h.spec("1.0.1", "routes: /x\n")
	heldBusRelease(h, "qits-x", "1.0.0", "")
	h.e.HoldIssues.Sweep(h.ctx)
	h.busRelease("01a295e7-0000-7000-8000-000000000001", busPayload("qits-x", "1.0.1"))
	h.e.HoldIssues.Sweep(h.ctx)
	mustContain(t, desk.resolved["qits-1"], "Superseded by qits-x's newer release, a later release; 1.0.0 will not deploy.")

	// A held request already overtaken when the sweep first sees it asks nobody anything.
	h.seedRequest(reqSeed{app: "qits-y", version: "1.0.0", repo: "r", project: "p", gate: "UNMET", hold: true})
	h.seedRequest(reqSeed{app: "qits-y", version: "1.0.1", repo: "r", project: "p", settled: true})
	// ...and neither does one without a project.
	h.seedRequest(reqSeed{app: "qits-z", version: "1.0.0", repo: "r", noProject: true, gate: "UNMET", hold: true})
	h.e.HoldIssues.Sweep(h.ctx)
	if len(desk.opened) != 1 {
		t.Fatalf("opened %v", desk.opened)
	}
}

func TestAGateThatSettledOtherwiseResolvesTheIssue(t *testing.T) {
	h := newHarness(t)
	desk := newHoldDesk(h)
	r := h.seedRequest(reqSeed{app: "qits-x", version: "1", repo: "r", project: "p", gate: "UNMET", hold: true})
	h.e.HoldIssues.Sweep(h.ctx)
	if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment_request SET gate_settled_at = now() WHERE id = $1", r.ID); err != nil {
		t.Fatal(err)
	}
	h.e.HoldIssues.Sweep(h.ctx)
	if desk.resolved["qits-1"] != "The gate settled (UNMET); qits-x@1 no longer waits." {
		t.Fatalf("resolution %q", desk.resolved["qits-1"])
	}
}

func TestAProjectsOutageFilesNothingAndTheNextPassCatchesUp(t *testing.T) {
	h := newHarness(t)
	desk := newHoldDesk(h)
	desk.down.Store(true)
	r := h.seedRequest(reqSeed{app: "qits-x", version: "1", repo: "r", project: "p", gate: "UNMET", hold: true})
	h.e.HoldIssues.Sweep(h.ctx)
	if len(desk.opened) != 0 {
		t.Fatal("nothing filed")
	}
	desk.down.Store(false)
	h.e.HoldIssues.Sweep(h.ctx)
	if len(desk.opened) != 1 {
		t.Fatal("caught up")
	}
	// A resolution the desk cannot take is tried again on the next pass.
	if _, err := h.e.DeclineRequest(h.ctx, r.ID, "", "bob"); err != nil {
		t.Fatal(err)
	}
	desk.down.Store(true)
	h.e.HoldIssues.Sweep(h.ctx)
	row, _ := h.q.GetDeploymentRequestByID(h.ctx, r.ID)
	if row.HoldIssueResolvedAt != nil {
		t.Fatal("not resolved while the desk is down")
	}
	desk.down.Store(false)
	h.e.HoldIssues.Sweep(h.ctx)
	if desk.resolved["qits-1"] == "" {
		t.Fatal("resolved on the next pass")
	}
}

func TestHoldIssuesWithoutAProjectsClientDoNothing(t *testing.T) {
	h := newHarness(t)
	h.e.Projects = nil
	h.seedRequest(reqSeed{app: "qits-x", version: "1", repo: "r", project: "p", gate: "UNMET", hold: true})
	h.e.HoldIssues.Sweep(h.ctx)
	if len(h.projects.recorded()) != 0 {
		t.Fatal()
	}
}

func TestHoldIssuesRunSweepsOnANudgeAndOnTheTick(t *testing.T) {
	h := newHarness(t)
	desk := newHoldDesk(h)
	h.seedRequest(reqSeed{app: "qits-x", version: "1", repo: "r", project: "p", gate: "UNMET", hold: true})
	ctx, cancel := contextWithCancel(h)
	done := make(chan struct{})
	go func() { h.e.HoldIssues.Run(ctx, time.Hour); close(done) }()
	h.e.HoldIssues.Nudge()
	h.e.HoldIssues.Nudge() // a second nudge while one is pending is dropped, not blocked on
	waitFor(t, func() bool { return len(h.projects.recorded()) > 0 })
	cancel()
	<-done
	if len(desk.opened) != 1 {
		t.Fatalf("opened %v", desk.opened)
	}
	// The ticker arm.
	h.seedRequest(reqSeed{app: "qits-y", version: "1", repo: "r", project: "p", gate: "UNMET", hold: true})
	ctx2, cancel2 := contextWithCancel(h)
	done2 := make(chan struct{})
	go func() { h.e.HoldIssues.Run(ctx2, 5*time.Millisecond); close(done2) }()
	waitFor(t, func() bool { return len(h.projects.recorded()) > 1 })
	cancel2()
	<-done2
}

func TestFormatHoldDescription(t *testing.T) {
	id := "01a295e7-0000-7000-8000-000000000000"
	tail := " Approve: qits deployments requests approve --request " + id + " (or decline)."
	cases := map[[2]string]string{
		{"dev", "migration first."}: "Held by dev: migration first." + tail,
		{"", "migration first"}:     "Held: migration first." + tail,
		{"dev", ""}:                 "Held by dev." + tail,
		{"", ""}:                    "Deployment request held for manual deployment." + tail,
	}
	for in, want := range cases {
		if got := formatHoldDescription(id, in[0], in[1]); got != want {
			t.Errorf("formatHoldDescription(%q, %q) = %q", in[0], in[1], got)
		}
	}
	// A long reason keeps the approve command whole and the description within the limit.
	long := formatHoldDescription(id, "tok-project-agent-qits-developer", strings.Repeat("r", 300))
	if !strings.HasSuffix(long, tail) || utf8.RuneCountInString(long) != 280 || !strings.Contains(long, "r…") {
		t.Fatalf("long description (%d runes) %q", utf8.RuneCountInString(long), long)
	}
	// A request id longer than the whole limit leaves only the command.
	huge := strings.Repeat("x", 300)
	if got := formatHoldDescription(huge, "", ""); !strings.HasPrefix(got, "Approve: qits deployments requests approve --request x") {
		t.Fatalf("huge %q", got)
	}
	if capitalize("") != "" || capitalize("declined by x") != "Declined by x" {
		t.Fatal("capitalize")
	}
}

// ---------------------------------------------------------------- one that starts by itself

// openIssues are the ids of the issues that were filed and not resolved.
func (d *holdDesk) openIssues() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.opened) - len(d.resolved)
}

func TestACriterionResolvesTheIssueAndItsRemovalFilesOneAgain(t *testing.T) {
	h := newHarness(t)
	desk := newHoldDesk(h)
	w := newReleaseWorld(h)
	w.is("b-rr-1", "READY")
	r := h.held("a", "a-rr-1")
	h.e.HoldIssues.Sweep(h.ctx)
	h.set(r.ID, forRequest("b-rr-1"))
	for range 2 {
		h.e.HoldIssues.Sweep(h.ctx)
		if len(desk.opened) != 1 || desk.resolved["qits-1"] != "Starts by itself when release request b-rr-1 is FINALIZED." {
			t.Fatalf("opened %v, resolved %v", desk.opened, desk.resolved)
		}
	}
	remove := func() {
		if _, err := h.e.AutoResolve.Remove(h.ctx, r.ID); err != nil {
			t.Fatal(err)
		}
	}
	remove()
	h.e.HoldIssues.Sweep(h.ctx)
	h.e.HoldIssues.Sweep(h.ctx)
	if len(desk.opened) != 2 || desk.openIssues() != 1 || desk.opened[1]["title"] != desk.opened[0]["title"] || desk.opened[1]["description"] != desk.opened[0]["description"] {
		t.Fatalf("opened %v, resolved %v", desk.opened, desk.resolved)
	}
	// Set and removed before a sweep sees it: the issue stays as it is.
	h.set(r.ID, forRequest("b-rr-1"))
	remove()
	h.e.HoldIssues.Sweep(h.ctx)
	if len(desk.opened) != 2 || desk.openIssues() != 1 {
		t.Fatalf("opened %v, resolved %v", desk.opened, desk.resolved)
	}
	// While qits-projects is away nothing is lost.
	h.set(r.ID, forRequest("b-rr-1"))
	desk.down.Store(true)
	h.e.HoldIssues.Sweep(h.ctx)
	desk.down.Store(false)
	h.e.HoldIssues.Sweep(h.ctx)
	if len(desk.opened) != 2 || desk.openIssues() != 0 {
		t.Fatalf("opened %v, resolved %v", desk.opened, desk.resolved)
	}
	// Started by itself: there is no issue.
	w.is("b-rr-1", "FINALIZED")
	h.event("b-rr-1")
	h.looks()
	h.e.HoldIssues.Sweep(h.ctx)
	if len(desk.opened) != 2 || desk.openIssues() != 0 {
		t.Fatalf("opened %v, resolved %v", desk.opened, desk.resolved)
	}
}

func TestAStartBeforeTheSweepSaysWhatStartedIt(t *testing.T) {
	h := newHarness(t)
	desk := newHoldDesk(h)
	newReleaseWorld(h).is("b-rr-1", "FINALIZED")
	r := h.held("a", "a-rr-1")
	h.e.HoldIssues.Sweep(h.ctx)
	h.set(r.ID, forRequest("b-rr-1"))
	h.e.HoldIssues.Sweep(h.ctx)
	if desk.resolved["qits-1"] != "Started by itself: release request b-rr-1 is FINALIZED; app-a@1.0.0 deploys in dev." || len(desk.opened) != 1 {
		t.Fatalf("opened %v, resolved %v", desk.opened, desk.resolved)
	}
}

func TestACriterionThatCanNoLongerBeMetFilesOneIssueWithItsCause(t *testing.T) {
	for name, swept := range map[string]bool{"after the first issue was resolved": true, "while the first issue is open": false} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			desk := newHoldDesk(h)
			w := newReleaseWorld(h)
			w.is("b-rr-1", "READY")
			r := h.held("a", "a-rr-1")
			h.e.HoldIssues.Sweep(h.ctx)
			h.set(r.ID, forRequest("b-rr-1"))
			if swept {
				h.e.HoldIssues.Sweep(h.ctx)
			}
			w.is("b-rr-1", "WITHDRAWN")
			h.event("b-rr-1")
			h.looks()
			for range 3 {
				h.e.HoldIssues.Sweep(h.ctx)
			}
			want := "Does not start by itself any more: release request b-rr-1 was withdrawn. Approve: qits deployments requests approve --request " + r.ID + " (or decline)."
			if len(desk.opened) != 2 || desk.openIssues() != 1 || desk.resolved["qits-2"] != "" || desk.opened[1]["title"] != "Deploy held: app-a@1.0.0 in dev" || desk.opened[1]["description"] != want {
				t.Fatalf("opened %v, resolved %v", desk.opened, desk.resolved)
			}
			// Removing the criterion leaves that issue: somebody still has to act.
			if _, err := h.e.AutoResolve.Remove(h.ctx, r.ID); err != nil {
				t.Fatal(err)
			}
			h.e.HoldIssues.Sweep(h.ctx)
			if len(desk.opened) != 2 || desk.openIssues() != 1 {
				t.Fatalf("opened %v, resolved %v", desk.opened, desk.resolved)
			}
			if _, err := h.e.ApproveRequest(h.ctx, r.ID, "carol"); err != nil {
				t.Fatal(err)
			}
			h.e.HoldIssues.Sweep(h.ctx)
			if desk.openIssues() != 0 || desk.resolved["qits-2"] != "Approved by carol; app-a@1.0.0 deploys in dev." {
				t.Fatalf("resolved %v", desk.resolved)
			}
		})
	}
}

func TestASupersededRequestGetsNoIssueAgain(t *testing.T) {
	h := newHarness(t)
	desk := newHoldDesk(h)
	w := newReleaseWorld(h)
	w.is("b-rr-1", "READY")
	open, waits := h.held("a", "a-rr-1"), h.held("c", "c-rr-1")
	h.e.HoldIssues.Sweep(h.ctx)
	h.set(waits.ID, forRequest("b-rr-1"))
	for _, app := range []string{"app-a", "app-c"} {
		h.seedRequest(reqSeed{app: app, version: "1.0.1", repo: "r", settled: true})
	}
	h.e.HoldIssues.Sweep(h.ctx)
	for _, issue := range []string{"qits-1", "qits-2"} {
		mustContain(t, desk.resolved[issue], "Superseded by ")
	}
	w.is("b-rr-1", "WITHDRAWN")
	h.event("b-rr-1")
	h.looks()
	if _, err := h.e.AutoResolve.Remove(h.ctx, waits.ID); err != nil {
		t.Fatal(err)
	}
	h.e.HoldIssues.Sweep(h.ctx)
	if len(desk.opened) != 2 || desk.openIssues() != 0 {
		t.Fatalf("opened %v", desk.opened)
	}
	if row, _ := h.q.GetDeploymentRequestByID(h.ctx, open.ID); deref(row.HoldIssue) != "qits-1" || row.HoldIssueResolvedAt == nil {
		t.Fatalf("a request without a criterion keeps its record: %+v", row)
	}
}

func TestADescriptionIsNotCutInsideACharacter(t *testing.T) {
	id := "01a295e7-0000-7000-8000-000000000000"
	for n := range 4 {
		got := withApproveCommand(id, strings.Repeat("r", n)+strings.Repeat("ü", 300))
		if !utf8.ValidString(got) || !strings.Contains(got, "ü… Approve: ") || len(got) > 283 {
			t.Fatalf("description %q", got)
		}
	}
}
