package deploy

// qits-5003: a person approves each new public endpoint.

import (
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

const (
	portEntry = "  - port: 27812/udp\n"
	opens     = "publishes: 27812:51820/udp\n"
)

var alice = Decider{Name: "alice", Person: true}

func (h *harness) endpoint(app, target string) endpoints.Shown {
	h.t.Helper()
	list := h.listed().Endpoints
	i := slices.IndexFunc(list, func(e endpoints.Shown) bool { return e.ApplicationName == app && e.Target == target })
	if i < 0 {
		h.t.Fatalf("%s has no endpoint %s: %+v", app, target, list)
	}
	return list[i]
}

func (h *harness) wantState(app, target, state string) {
	h.t.Helper()
	if e := h.endpoint(app, target); e.State != state {
		h.t.Fatalf("%s %s is %s, want %s", app, target, e.State, state)
	}
}

// answer is a person's answer to an endpoint, as its route gives it, and what the worker makes of it.
func (h *harness) answer(app, target string, approve bool) {
	h.t.Helper()
	if _, err := h.e.Endpoints.Decide(h.ctx, h.endpoint(app, target).ID, approve, alice.Name); err != nil {
		h.t.Fatal(err)
	}
	h.e.Enqueue(h.e.SettlePortHolds)
	h.drain()
}

func (h *harness) exposable() string {
	h.t.Helper()
	list, err := h.e.Endpoints.Served(h.ctx)
	if err != nil {
		h.t.Fatal(err)
	}
	var out []string
	for _, e := range list {
		out = append(out, e.ApplicationName+" "+e.Target)
	}
	return strings.Join(out, ", ")
}

// opened is how often a service was created or updated with a published port.
func (h *harness) opened(port string) int {
	n := 0
	for _, verb := range []string{"create", "update"} {
		for _, c := range h.docker.callsLike("service", verb) {
			if strings.Contains(strings.Join(c, " "), "published="+port+",") {
				n++
			}
		}
	}
	return n
}

// heldRequest is the newest request of app, which must wait for a port.
func (h *harness) heldRequest(app string) DeploymentRequestDTO {
	h.t.Helper()
	r := h.requests(app)[0]
	if r.QualityGate != "UNMET" || r.GateSettledAt != nil || !r.DeployHold || len(r.WaitingEndpoints) == 0 || r.DeploymentID != nil ||
		!strings.Contains(deref(r.GateDetail), "held until a person approves the published port") {
		h.t.Fatalf("not held for a port: %+v (%s)", r, deref(r.GateDetail))
	}
	return r
}

func TestAWaitingPathIsServedByNothingAndItsServiceRuns(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", joinPath)
	h.wantActive("one", "[endpoints waiting for a person's approval, not public until then: /join]")
	h.wantState("one", "/join", endpoints.Waiting)
	if got := h.exposable(); got != "" {
		t.Fatalf("served: %s", got)
	}
	h.answer("one", "/join", true)
	if e := h.endpoint("one", "/join"); e.State != endpoints.Approved || deref(e.DecidedBy) != "alice" || e.DecidedAt == nil || h.exposable() != "one /join" {
		t.Fatalf("%+v, served %q", e, h.exposable())
	}

	// The same endpoint in a new version needs no approval.
	h.ships("one", "1.0.1", "proj-1", "", joinPath)
	if d := h.deployments("one")[0]; d.Status != "ACTIVE" || d.Detail != nil || h.exposable() != "one /join" {
		t.Fatalf("%s %s, served %q", d.Status, deref(d.Detail), h.exposable())
	}
	// Other cookies, and another path, do.
	h.ships("one", "1.0.2", "proj-1", "", joinPath+"    cookies: [state]\n  - https: /new\n")
	h.wantState("one", "/join", endpoints.Waiting)
	h.wantState("one", "/new", endpoints.Waiting)
	// An endpoint that was not deployed for a version has lost its approval.
	h.ships("one", "1.0.3", "proj-1", "", joinPath)
	h.wantState("one", "/join", endpoints.Waiting)
	if got := h.exposable(); got != "" {
		t.Fatalf("served: %s", got)
	}
}

func TestADeploymentWithAWaitingPortIsHeldAndOpensNothing(t *testing.T) {
	for name, entries := range map[string]string{"declared": portEntry, "left out of the file": joinPath, "without the file": "", "invalid file": "  - nothing: 1\n"} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.ships("one", "1.0.0", "proj-1", opens, entries)
			if n := len(h.deployments("one")); n != 0 || len(h.docker.callsLike("service", "create")) != 0 || len(h.docker.callsLike("pull")) != 0 {
				t.Fatalf("%d deployments, %v", n, h.docker.callsLike("service", "create"))
			}
			r := h.heldRequest("one")
			if len(h.events.named("DeploymentQueued")) != 0 {
				t.Fatal("a held deployment is announced as queued")
			}
			h.e.SettlePortHolds(h.ctx) // an observation changes nothing
			h.drain()
			h.heldRequest("one")

			h.answer("one", "27812/udp", true)
			if d := h.deployments("one"); len(d) != 1 || d[0].Status != "ACTIVE" || h.opened("27812") != 1 {
				t.Fatalf("%+v", d)
			}
			if got := h.requests("one"); len(got) != 1 || got[0].ID != r.ID || got[0].QualityGate != "MET" || deref(got[0].ApprovedBy) != "alice" {
				t.Fatalf("%+v", got)
			}

			// The next version deploys at once. Another port does not, and the running version stays.
			h.ships("one", "1.0.1", "proj-1", opens, entries)
			if d := h.deployments("one"); len(d) != 2 || d[0].Status != "ACTIVE" {
				t.Fatalf("%+v", d)
			}
			h.ships("one", "1.0.2", "proj-1", "publishes: 27812:51820/udp, 27813:1/tcp\n", entries)
			h.heldRequest("one")
			if d := h.deployments("one"); len(d) != 2 || d[0].Status != "ACTIVE" || h.opened("27813") != 0 {
				t.Fatalf("%+v", d)
			}
		})
	}
}

func TestOnlyAPersonEndsAHoldForAPort(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", opens, portEntry)
	id := h.heldRequest("one").ID
	_, err := h.e.ApproveRequest(h.ctx, id, Decider{Name: "an agent"})
	if statusOf(t, err) != http.StatusForbidden {
		t.Fatal(err)
	}
	_, err = h.e.DeclineRequest(h.ctx, id, "", Decider{Name: "an agent"})
	if statusOf(t, err) != http.StatusForbidden {
		t.Fatal(err)
	}
	h.drain()
	h.heldRequest("one")
	h.wantState("one", "27812/udp", endpoints.Waiting)

	// A person's approval of the deployment is one of its ports.
	if _, err := h.e.ApproveRequest(h.ctx, id, alice); err != nil {
		t.Fatal(err)
	}
	h.drain()
	h.wantState("one", "27812/udp", endpoints.Approved)
	if d := h.deployments("one"); len(d) != 1 || d[0].Status != "ACTIVE" {
		t.Fatalf("%+v", d)
	}
}

// A release that is held for approval too needs both answers, and an agent can give only the one.
func TestAHeldReleaseWithAWaitingPortWaitsForBoth(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", opens)
	h.announce(rel{app: "one", version: "1.0.0", hold: true, qid: sp("qits-rr-1")})
	r := h.heldRequest("one")
	mustContain(t, deref(r.GateDetail), "held for manual approval on qits-rr-1, and held until a person approves the published port 27812/udp")
	if _, err := h.e.ApproveRequest(h.ctx, r.ID, Decider{Name: "an agent"}); statusOf(t, err) != http.StatusForbidden {
		t.Fatal(err)
	}
	h.answer("one", "27812/udp", true)
	if len(h.deployments("one")) != 0 {
		t.Fatal("the port's approval approved the release")
	}
	if _, err := h.e.ApproveRequest(h.ctx, r.ID, Decider{Name: "an agent"}); err != nil {
		t.Fatal(err)
	}
	h.drain()
	if d := h.deployments("one"); len(d) != 1 || d[0].Status != "ACTIVE" {
		t.Fatalf("%+v", d)
	}

	// The approval of an earlier announcement of the release is none of a port that is waiting.
	if _, err := h.pool.Exec(h.ctx, "DELETE FROM pd_endpoint_decision"); err != nil {
		t.Fatal(err)
	}
	h.announce(rel{app: "one", version: "1.0.0", hold: true, qid: sp("qits-rr-1")})
	h.heldRequest("one")
	if len(h.deployments("one")) != 1 {
		t.Fatal("deployed on the earlier approval")
	}
	h.answer("one", "27812/udp", true)
	if len(h.deployments("one")) != 2 {
		t.Fatal("not deployed although both are approved")
	}
}

// Without its approval a port stops everything that deploys what is already live, or was.
func TestARedeployAndARollbackAreHeld(t *testing.T) {
	h := newHarness(t)
	h.declares("one", "1.0.0", "proj-1", opens, "")
	h.ships("one", "1.0.1", "proj-1", "", "")
	h.docker.resetCalls()
	rollback := func() {
		t.Helper()
		if _, err := h.e.Rollback(h.ctx, h.env.ID+":one", &RollbackRequest{Version: "1.0.0", Reason: "test"}, "an agent"); err != nil {
			t.Fatal(err)
		}
		h.drain()
	}
	rollback()
	d := h.deployments("one")[0]
	r := h.heldRequest("one")
	if d.Status != "FAILED" || !strings.Contains(deref(d.Detail), "the deployment request "+r.ID+" waits for that; nothing was changed") || h.opened("27812") != 0 {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
	n := len(h.requests("one"))
	rollback()
	if got := h.requests("one"); len(got) != n {
		t.Fatalf("asked for again, it is held twice: %+v", got)
	}
	// The older version is deployed all the same: it was asked for.
	if _, err := h.e.ApproveRequest(h.ctx, r.ID, alice); err != nil {
		t.Fatal(err)
	}
	h.drain()
	if d := h.deployments("one")[0]; d.Status != "ACTIVE" || deref(d.Version) != "1.0.0" {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}

	// A redeploy, of a service whose port was never approved. What is live stays.
	if _, err := h.pool.Exec(h.ctx, "DELETE FROM pd_endpoint_decision"); err != nil {
		t.Fatal(err)
	}
	if _, err := h.e.Redeploy(h.ctx, h.env.ID+":one"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	r = h.heldRequest("one")
	if d := h.deployments("one"); d[0].Status != "FAILED" || d[1].Status != "ACTIVE" {
		t.Fatalf("%+v", d[0])
	}
	// It ends once something else is live.
	h.ships("one", "1.0.2", "proj-1", "", "")
	h.e.SettlePortHolds(h.ctx)
	if got, err := h.e.GetRequest(h.ctx, r.ID); err != nil || got.DeploymentRequest.GateSettledAt == nil || !strings.Contains(deref(got.DeploymentRequest.GateDetail), "which it was to replace, is DECOMMISSIONED by now") {
		t.Fatalf("%+v, %v", got.DeploymentRequest, err)
	}
	if _, err := h.e.ApproveRequest(h.ctx, r.ID, alice); statusOf(t, err) != http.StatusConflict {
		t.Fatal(err)
	}
}

func TestWhatARestartLeftIsHeld(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", opens)
	dep := h.seedDeployment(depSeed{app: "one", status: "QUEUED", version: "1.0.0"})
	h.seedRequest(reqSeed{app: "one", version: "1.0.0", repo: "repo-one", settled: true, depID: dep.ID})
	h.e.SweepInFlight(h.ctx)
	h.drain()
	if d := h.deployment(dep.ID); d.Status != "FAILED" || h.opened("27812") != 0 {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
	h.heldRequest("one")
	h.answer("one", "27812/udp", true)
	if d := h.deployments("one")[0]; d.Status != "ACTIVE" {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
}

func TestAnApprovedRollbackSurvivesARestart(t *testing.T) {
	h := newHarness(t)
	h.declares("one", "1.0.0", "proj-1", opens, "")
	h.ships("one", "1.0.1", "proj-1", "", "")
	if _, err := h.e.Rollback(h.ctx, h.env.ID+":one", &RollbackRequest{Version: "1.0.0", Reason: "test"}, "somebody"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	res, err := h.e.ApproveRequest(h.ctx, h.heldRequest("one").ID, alice)
	if err != nil {
		t.Fatal(err)
	}
	<-h.e.workCh // stopped before it ran, but after it had begun
	service := "dev-one"
	for _, err := range []error{
		h.q.UpdateDeploymentStatus(h.ctx, store.UpdateDeploymentStatusParams{ID: res.Deployment.ID, Status: "STARTING"}),
		h.q.UpdateDeploymentContainerName(h.ctx, store.UpdateDeploymentContainerNameParams{ID: res.Deployment.ID, ContainerName: &service}),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	h.e.SweepInFlight(h.ctx)
	h.drain()
	if d := h.deployment(res.Deployment.ID); d.Status != "ACTIVE" {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
}

func TestARenameWithAPortIsHeldAndThePredecessorStays(t *testing.T) {
	h := newHarness(t)
	h.declares("one", "1.0.0", "proj-1", opens, portEntry)
	h.docker.resetCalls()
	h.spec("1.0.1", "application: successor\nrenamed_from: one\n"+opens)
	h.git.file("1.0.1", endpointsPath, "version: 1\nendpoints:\n"+portEntry, "")
	h.announce(rel{app: "one", version: "1.0.1", project: "proj-1"})
	h.heldRequest("successor")
	if d := h.deployments("one")[0]; d.Status != "ACTIVE" || h.opened("27812") != 0 || len(h.docker.callsLike("service", "scale")) != 0 || len(h.deployments("successor")) != 0 {
		t.Fatalf("%+v", d)
	}
	h.wantState("one", "27812/udp", endpoints.Approved)
	h.answer("successor", "27812/udp", true)
	if d := h.deployments("successor")[0]; d.Status != "ACTIVE" {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
	h.wantHas("successor 27812/udp")
}

func TestAVariantWithAPortIsHeldAlone(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /edge\nvariants: private\n")
	h.git.file("1.0.0", ".config/qits/deployments.private.yml", opens, "")
	h.announce(rel{app: "edge", version: "1.0.0", qid: sp("qits-rr-1")})
	if d := h.deployments("edge"); len(d) != 1 || d[0].Status != "ACTIVE" {
		t.Fatalf("%+v", d)
	}
	held := h.heldRequest("edge-private")
	// Declining it says nothing of the main application, which is deployed.
	if _, err := h.e.DeclineRequest(h.ctx, held.ID, "", alice); err != nil {
		t.Fatal(err)
	}
	h.wantState("edge-private", "27812/udp", endpoints.Waiting)
	h.announce(rel{app: "edge", version: "1.0.0", qid: sp("qits-rr-1")})
	h.answer("edge-private", "27812/udp", true)
	if d := h.deployments("edge-private"); len(d) != 1 || d[0].Status != "ACTIVE" {
		t.Fatalf("%+v", d)
	}
}

func TestARefusedPortEndsWhatWaitsForIt(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", opens, portEntry)
	id := h.heldRequest("one").ID
	h.answer("one", "27812/udp", false)
	got, err := h.e.GetRequest(h.ctx, id)
	if err != nil || got.DeploymentRequest.GateSettledAt == nil || deref(got.DeploymentRequest.DeclinedBy) != "alice" || got.Deployment != nil {
		t.Fatalf("%+v, %v", got.DeploymentRequest, err)
	}
	if len(h.events.named("DeploymentRequestDeclined")) != 1 {
		t.Fatal("the refusal is not announced")
	}
	// A release that still publishes it is told at once.
	h.ships("one", "1.0.1", "proj-1", opens, portEntry)
	if d := h.deployments("one"); len(d) != 1 || d[0].Status != "FAILED" || !strings.Contains(deref(d[0].Detail), "27812/udp was refused by alice") || h.opened("27812") != 0 {
		t.Fatalf("%+v", d)
	}
	// Another application gets it.
	h.declares("two", "1.0.2", "proj-1", opens, portEntry)
	h.wantHas("two 27812/udp")
	// And one that runs with it is not refused: that would close nothing.
	if _, err := h.e.Endpoints.Decide(h.ctx, h.endpoint("two", "27812/udp").ID, false, "alice"); statusOf(t, err) != http.StatusConflict {
		t.Fatal(err)
	}
}

func TestARefusedPathIsFreeForOthers(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", joinPath)
	h.ships("two", "1.0.1", "proj-1", "", joinPath)
	h.answer("two", "/join", true) // approved, but not free
	h.wantHas("one /join")
	if got := h.exposable(); got != "" {
		t.Fatalf("served: %s", got)
	}
	h.answer("one", "/join", false)
	h.wantState("one", "/join", endpoints.Refused)
	h.wantHas("two /join")
	if got := h.exposable(); got != "two /join" {
		t.Fatalf("served: %s", got)
	}
	// A change of mind does not take it back.
	h.answer("one", "/join", true)
	h.wantHas("two /join")
	// A refusal holds for the next version as well.
	h.answer("one", "/join", false)
	h.ships("one", "1.0.2", "proj-1", "", joinPath)
	h.wantActive("one", "/join was refused by alice")
	h.wantState("one", "/join", endpoints.Refused)
	h.wantHas("two /join")
	// A path that was approved can be refused later.
	h.answer("two", "/join", false)
	if got := h.exposable() + h.has(); got != "" {
		t.Fatalf("served: %s", got)
	}
}

func TestAFileThatSaysNothingEndsNoApproval(t *testing.T) {
	h := newHarness(t)
	h.declares("one", "1.0.0", "proj-1", opens, joinPath+portEntry)
	h.answer("one", "/join", true)
	kept := func(what string) {
		t.Helper()
		h.e.Endpoints.Reconcile(h.ctx)
		h.wantHas("one /join, one 27812/udp")
		h.wantState("one", "27812/udp", endpoints.Approved)
		if got := h.exposable(); got != "one /join" {
			t.Fatalf("%s: served %q", what, got)
		}
		if files := h.listed().Refused; len(files) != 1 {
			t.Fatalf("%s is not reported: %+v", what, files)
		}
	}
	h.ships("one", "1.0.1", "proj-1", opens, "  - nothing: 1\n")
	h.wantActive("one", "[endpoints refused: ")
	kept("an invalid file")

	h.spec("1.0.2", "routes: /one\n"+opens)
	for _, status := range []int{503, 403} {
		h.git.answer("1.0.2", endpointsPath, status, "")
		h.announce(rel{app: "one", version: "1.0.2", project: "proj-1"})
		h.wantActive("one", "could not be read")
		kept("a file that cannot be read")
	}

	h.ships("one", "1.0.3", "proj-1", opens, "") // a valid release that no longer names the path
	h.wantHas("one 27812/udp")
	h.ships("one", "1.0.4", "proj-1", opens, joinPath)
	h.wantState("one", "/join", endpoints.Waiting)

	if _, err := h.e.Retire(h.ctx, h.env.ID+":one", "somebody"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	h.e.Endpoints.Reconcile(h.ctx)
	if list := h.listed().Endpoints; len(list) != 0 {
		t.Fatalf("%+v", list)
	}
	h.ships("one", "1.0.5", "proj-1", opens, "")
	h.heldRequest("one")
}

// The two services that published a port before, with the deployments.yml they have today.
func TestTheGatewayAndQitsPublicKeepDeploying(t *testing.T) {
	for app, port := range map[string]string{"qits-gateway": "47812/udp", "qits-public": "443/tcp"} {
		t.Run(app, func(t *testing.T) {
			raw, err := os.ReadFile("testdata/" + app + ".deployments.yml")
			if err != nil {
				t.Fatal(err)
			}
			h := newRenameHarness(t) // it has an idp; nothing is stored, as on a new platform
			h.certificates()
			deploys := func(version string) {
				t.Helper()
				h.spec(version, string(raw))
				h.announce(rel{app: app + "-service", version: version})
				d := h.deployments(app)
				if len(d) == 0 || d[0].Status != "ACTIVE" || deref(d[0].Version) != version || d[0].Detail != nil {
					t.Fatalf("%s@%s is not deployed: %+v %+v", app, version, d, h.requests(app))
				}
				if e := h.endpoint(app, port); e.State != endpoints.Approved || !e.Deployed || deref(e.DecidedBy) != "qits-5003" {
					t.Fatalf("%+v", e)
				}
			}
			deploys("1.0.0")
			if _, err := h.pool.Exec(h.ctx, "DELETE FROM pd_endpoint"); err != nil { // as an older deployer would
				t.Fatal(err)
			}
			h.e.Endpoints.Reconcile(h.ctx)
			deploys("1.0.1")
			if _, err := h.e.Redeploy(h.ctx, h.env.ID+":"+app); err != nil {
				t.Fatal(err)
			}
			h.drain()
			if d := h.deployments(app)[0]; d.Status != "ACTIVE" {
				t.Fatalf("%s %s", d.Status, deref(d.Detail))
			}
		})
	}
}

func TestTheRuleCoversExactlyTwoPorts(t *testing.T) {
	for _, c := range []struct{ app, project, publishes string }{
		{"qits-public", "proj-1", "443:1"},      // the name in another project
		{"qits-gateway", "qits", "443:1"},       // the port of the other
		{"qits-gateway", "qits", "47812:1/tcp"}, // another protocol
		{"qits-other", "qits", "47812:1/udp"},
	} {
		h := newHarness(t)
		h.ships(c.app, "1.0.0", c.project, "publishes: "+c.publishes+"\n", "")
		h.heldRequest(c.app)
	}
}

func TestAnUnknownApprovalOpensNothing(t *testing.T) {
	h := newHarness(t)
	if _, err := h.pool.Exec(h.ctx, "ALTER TABLE pd_endpoint_decision RENAME TO gone"); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = h.pool.Exec(h.ctx, "ALTER TABLE gone RENAME TO pd_endpoint_decision") }()
	h.ships("one", "1.0.0", "proj-1", opens, "")
	if d := h.deployments("one"); len(d) != 1 || d[0].Status != "FAILED" || !strings.Contains(deref(d[0].Detail), "could not be read") || h.opened("27812") != 0 {
		t.Fatalf("%+v", d)
	}
	h.ships("two", "1.0.1", "proj-1", "", joinPath) // publishes nothing, so nothing stops it
	h.wantActive("two", "")
}

func TestAHeldPortOpensAnIssueThatSaysSo(t *testing.T) {
	h := newHarness(t)
	h.projects.handle(jsonReply(200, map[string]any{"qualifiedId": "qits-9"}))
	h.ships("one", "1.0.0", "proj-1", opens, "")
	h.e.HoldIssues.Sweep(h.ctx)
	var bodies string
	for _, c := range h.projects.recorded() {
		bodies += c.Body
	}
	mustContain(t, bodies, "a person approves the published port 27812/udp")
}

func TestARequestForAnEndpointThatIsGoneIsNotApproved(t *testing.T) {
	h := newHarness(t)
	now := time.Now().UTC()
	row, err := h.q.InsertDeploymentRequest(h.ctx, store.InsertDeploymentRequestParams{
		ID: ids.New().String(), ApplicationName: "one", Version: "1.0.0", EnvironmentID: &h.env.ID, RepoID: sp("repo-one"),
		QualityGate: "UNMET", CreatedAt: now, WaitingEndpoints: []string{"gone"},
	})
	if err != nil {
		t.Fatal(err)
	}
	h.spec("1.0.0", opens)
	h.e.SettlePortHolds(h.ctx)
	if _, err := h.e.ApproveRequest(h.ctx, row.ID, Decider{Name: "an agent"}); statusOf(t, err) != http.StatusForbidden {
		t.Fatal(err)
	}
	if _, err := h.e.ApproveRequest(h.ctx, row.ID, alice); statusOf(t, err) != http.StatusConflict {
		t.Fatal(err)
	}
	if len(h.deployments("one")) != 0 {
		t.Fatal("deployed")
	}
}
