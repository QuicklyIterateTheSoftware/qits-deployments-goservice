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
	if _, err := h.e.ApproveRequest(h.ctx, held.ID, Decider{Name: "alice"}); err != nil {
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
	if !strings.HasPrefix(desk.opened[0]["description"].(string), "Deployment request held for manual approval.") {
		t.Fatalf("description %q", desk.opened[0]["description"])
	}
}

func TestADeclineResolvesTheIssueWithTheNote(t *testing.T) {
	h := newHarness(t)
	desk := newHoldDesk(h)
	h.spec("1.0.0", "routes: /x\n")
	heldBusRelease(h, "qits-x", "1.0.0", "")
	h.e.HoldIssues.Sweep(h.ctx)
	if _, err := h.e.DeclineRequest(h.ctx, h.requests("qits-x")[0].ID, "not now", Decider{Name: "bob"}); err != nil {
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
	if _, err := h.e.DeclineRequest(h.ctx, r.ID, "", Decider{Name: "bob"}); err != nil {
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
		{"", ""}:                    "Deployment request held for manual approval." + tail,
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
