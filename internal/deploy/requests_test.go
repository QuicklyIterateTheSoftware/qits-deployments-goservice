package deploy

// Ported from PdDeployHoldTest, PdDeployDeclineTest and PdDeploymentRequestApiTest.

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/bus"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

func heldBusRelease(h *harness, app, version, qid string) {
	h.busRelease(ids.New().String(), bus.SoftwareReleasePayload{
		RepoID: "repo-" + app, ProjectID: sp("proj-1"), Version: version, PackageName: "qits/" + app,
		DeployHold: bp(true), ReleaseRequestQualifiedID: strPtrOrNil(qid),
	})
}

func TestAHeldReleaseOffTheBusIsRecordedUnsettledAndQueuesNothing(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /demo\n")
	heldBusRelease(h, "qits-demo", "1.0.0", "qits-rr-9")
	if len(h.deployments("qits-demo")) != 0 {
		t.Fatal("a held release queues nothing")
	}
	reqs := h.requests("qits-demo")
	if len(reqs) != 1 {
		t.Fatalf("requests %+v", reqs)
	}
	r := reqs[0]
	if r.QualityGate != "UNMET" || r.GateSettledAt != nil || !r.DeployHold || deref(r.ReleaseRequestQualifiedID) != "qits-rr-9" {
		t.Fatalf("request %+v", r)
	}
	if deref(r.GateDetail) != "held for manual deployment on qits-rr-9" {
		t.Fatalf("detail %q", deref(r.GateDetail))
	}
	// A held release announces nothing until its approval queues it.
	if len(h.events.all()) != 0 {
		t.Fatalf("events %v", h.events.names())
	}
}

func TestAReleaseWithoutTheHoldKeysOrWithFalseIsNotHeld(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /demo\n")
	h.spec("1.0.1", "routes: /demo\n")
	h.busRelease(ids.New().String(), bus.SoftwareReleasePayload{RepoID: "r", Version: "1.0.0", PackageName: "qits/qits-demo"})
	h.busRelease(ids.New().String(), bus.SoftwareReleasePayload{RepoID: "r", Version: "1.0.1", PackageName: "qits/qits-demo", DeployHold: bp(false)})
	for _, r := range h.requests("qits-demo") {
		if r.DeployHold || r.QualityGate != "MET" {
			t.Fatalf("not held expected: %+v", r)
		}
	}
	if len(h.deployments("qits-demo")) != 2 {
		t.Fatal("both deploy")
	}
}

func TestTheHttpIntakeHoldsTooAndSaysSoWithoutAQualifiedID(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /demo\n")
	h.announce(rel{app: "qits-demo", version: "1.0.0", hold: true})
	r := h.requests("qits-demo")[0]
	if deref(r.GateDetail) != "held for manual deployment" || r.QualityGate != "UNMET" {
		t.Fatalf("request %+v", r)
	}
}

func TestAnApprovalQueuesTheDeploymentAndTheWorkerRunsIt(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /demo\n")
	heldBusRelease(h, "qits-demo", "1.0.0", "qits-rr-1")
	id := h.requests("qits-demo")[0].ID

	res, err := h.e.ApproveRequest(h.ctx, id, "alice")
	if err != nil {
		t.Fatal(err)
	}
	if res.DeploymentRequest.QualityGate != "MET" || deref(res.DeploymentRequest.ApprovedBy) != "alice" || deref(res.DeploymentRequest.GateDetail) != "approved by alice" {
		t.Fatalf("approve response %+v", res.DeploymentRequest)
	}
	if res.Deployment == nil || res.Deployment.Status != "QUEUED" || deref(res.Deployment.CommitSha) != "sha-1.0.0" {
		t.Fatalf("deployment %+v", res.Deployment)
	}
	if got := h.events.names(); !slices.Equal(got, []string{"DeploymentQueued"}) {
		t.Fatalf("events before the worker ran: %v", got)
	}
	h.drain()
	d := h.deployment(res.Deployment.ID)
	if d.Status != "ACTIVE" {
		t.Fatalf("row %+v", d)
	}
	// A second approval is refused: the gate already settled.
	if _, err := h.e.ApproveRequest(h.ctx, id, "alice"); statusOf(t, err) != http.StatusConflict {
		t.Fatal("double approve should conflict")
	}
}

// approvesInTheMiddle approves a request at one point of the retired-database sweep.
type approvesInTheMiddle struct{ list, drop func() }

func (a approvesInTheMiddle) Databases(context.Context, string) ([]string, error) {
	a.list()
	return []string{"qits_demo"}, nil
}
func (a approvesInTheMiddle) Exec(context.Context, string, []string) error { a.drop(); return nil }

// qits-5690: an approval is recorded beside the worker, so also while the sweep drops the database of
// the retired application that it brings back, or of the one that this was called before.
func TestAnApprovalDuringTheSweepNeverLosesTheDatabaseUnseen(t *testing.T) {
	for _, owner := range []string{"qits-demo", "qits-old"} {
		for _, late := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s late=%v", owner, late), func(t *testing.T) {
				h := newHarness(t)
				file := "routes: /demo\n"
				if owner == "qits-old" {
					file += "renamed_from: qits-old\n"
				}
				h.spec("1.0.0", file)
				h.seedDeployment(depSeed{app: owner, status: "DECOMMISSIONED", version: "0.9"})
				heldBusRelease(h, "qits-demo", "1.0.0", "qits-rr-1")
				id := h.requests("qits-demo")[0].ID
				db, resID := "qits_demo", ids.New().String()
				if _, err := h.q.InsertResource(h.ctx, store.InsertResourceParams{ID: resID, ApplicationName: owner, EnvironmentName: &h.env.Name, ResourceName: "db",
					ResourceType: "postgresql", DatabaseName: &db, RoleName: &db, Password: "pw", CreatedAt: time.Now(), Server: "private"}); err != nil {
					t.Fatal(err)
				}
				if _, err := h.pool.Exec(h.ctx, `INSERT INTO pd_resource_drop VALUES ($1, now() - interval '1 hour', now() - interval '8 days', 'retired')`, resID); err != nil {
					t.Fatal(err)
				}
				var approval error
				dropped := false
				approve := sync.OnceFunc(func() { _, approval = h.e.ApproveRequest(h.ctx, id, "alice") })
				sql := approvesInTheMiddle{list: approve, drop: func() { dropped = true }}
				if late {
					sql = approvesInTheMiddle{list: func() {}, drop: func() { dropped = true; approve() }}
				}
				h.e.DBDrops.ServerSQL = sql
				h.e.DBDrops.SweepRetiredDatabases(h.ctx)
				if !late && (approval != nil || dropped) {
					t.Fatalf("approved before the drop, so the database stays: %v, dropped %v", approval, dropped)
				}
				if late {
					if !dropped || approval == nil || statusOf(t, approval) != http.StatusConflict {
						t.Fatalf("dropped %v, approval %v", dropped, approval)
					}
					mustContain(t, approval.Error(), "its database in dev is being deleted right now")
					if _, err := h.e.ApproveRequest(h.ctx, id, "alice"); err != nil {
						t.Fatalf("the request stays held, and starts afterwards: %v", err)
					}
				}
			})
		}
	}
}

func TestAnApprovalWithoutAnActorIsAnOperatorsAndReadsAVariantFile(t *testing.T) {
	h := newHarness(t)
	h.git.file("1.0.0", ".config/qits/deployments.private.yml", "exposure: private\n", "sha-v")
	h.spec("1.0.0", "routes: /edge\nvariants: private\n")
	h.seedRequest(reqSeed{app: "qits-edge", version: "1.0.0", repo: "repo-edge", settled: true})
	req := h.seedRequest(reqSeed{app: "qits-edge-private", version: "1.0.0", repo: "repo-edge", variant: "private", gate: "UNMET", hold: true})
	res, err := h.e.ApproveRequest(h.ctx, req.ID, "  ")
	if err != nil {
		t.Fatal(err)
	}
	if deref(res.DeploymentRequest.ApprovedBy) != "an operator" || deref(res.Deployment.CommitSha) != "sha-v" {
		t.Fatalf("response %+v / %+v", res.DeploymentRequest, res.Deployment)
	}
	h.drain()
	if d := h.deployment(res.Deployment.ID); d.Status != "ACTIVE" {
		t.Fatalf("row %+v", d)
	}
	// Neither file names the application, so the main one's own request does.
	if pulls := h.docker.CallsLike("pull"); len(pulls) != 1 || !strings.HasSuffix(pulls[0][1], "/qits/qits-edge:1.0.0") {
		t.Fatalf("pulls %v", pulls)
	}
}

func TestApprovalRefusals(t *testing.T) {
	h := newHarness(t)
	t.Run("an unknown request is 404", func(t *testing.T) {
		if _, err := h.e.ApproveRequest(h.ctx, "nope", "a"); statusOf(t, err) != http.StatusNotFound {
			t.Fatal()
		}
		if _, err := h.e.GetRequest(h.ctx, "nope"); statusOf(t, err) != http.StatusNotFound {
			t.Fatal()
		}
	})
	t.Run("a request that was not held cannot be approved", func(t *testing.T) {
		r := h.seedRequest(reqSeed{app: "qits-a", version: "1.0.0", repo: "r", gate: "MET", settled: true})
		_, err := h.e.ApproveRequest(h.ctx, r.ID, "a")
		if statusOf(t, err) != http.StatusConflict {
			t.Fatal()
		}
		mustContain(t, err.Error(), "was not held")
	})
	t.Run("a settled held request is not waiting for an answer", func(t *testing.T) {
		r := h.seedRequest(reqSeed{app: "qits-b", version: "1.0.0", repo: "r", gate: "UNMET", hold: true, settled: true})
		_, err := h.e.ApproveRequest(h.ctx, r.ID, "a")
		mustContain(t, err.Error(), "its gate already settled (UNMET)")
	})
	t.Run("a held version a newer release overtook cannot be approved", func(t *testing.T) {
		r := h.seedRequest(reqSeed{app: "qits-c", version: "1.0.0", repo: "r", gate: "UNMET", hold: true})
		h.seedRequest(reqSeed{app: "qits-c", version: "1.0.1", repo: "r", gate: "MET", settled: true})
		_, err := h.e.ApproveRequest(h.ctx, r.ID, "a")
		if statusOf(t, err) != http.StatusConflict {
			t.Fatal()
		}
		mustContain(t, err.Error(), "would be a rollback")
	})
	t.Run("a request that names no repository cannot be approved", func(t *testing.T) {
		r := h.seedRequest(reqSeed{app: "qits-d", version: "1.0.0", gate: "UNMET", hold: true})
		_, err := h.e.ApproveRequest(h.ctx, r.ID, "a")
		mustContain(t, err.Error(), "names no repository")
	})
	t.Run("a request whose tier is gone cannot be approved", func(t *testing.T) {
		r := h.seedRequest(reqSeed{app: "qits-e", version: "1.0.0", repo: "r", gate: "UNMET", hold: true})
		if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment_request SET environment_id = NULL WHERE id = $1", r.ID); err != nil {
			t.Fatal(err)
		}
		_, err := h.e.ApproveRequest(h.ctx, r.ID, "a")
		mustContain(t, err.Error(), "names a tier that no longer exists")
	})
	t.Run("a spec the githost will not serve is a bad gateway", func(t *testing.T) {
		h.git.answer("2.0.0", specPath, http.StatusInternalServerError, "")
		r := h.seedRequest(reqSeed{app: "qits-f", version: "2.0.0", repo: "r", gate: "UNMET", hold: true})
		_, err := h.e.ApproveRequest(h.ctx, r.ID, "a")
		if statusOf(t, err) != http.StatusBadGateway {
			t.Fatal()
		}
	})
	t.Run("a spec that cannot be parsed is a bad gateway", func(t *testing.T) {
		h.spec("3.0.0", "bogus\n")
		r := h.seedRequest(reqSeed{app: "qits-g", version: "3.0.0", repo: "r", gate: "UNMET", hold: true})
		_, err := h.e.ApproveRequest(h.ctx, r.ID, "a")
		if statusOf(t, err) != http.StatusBadGateway {
			t.Fatal()
		}
		mustContain(t, err.Error(), "could not read the spec of qits-g@3.0.0")
	})
}

func TestAnApprovedVersionReAnnouncedWithTheHoldIsNotHeldAgain(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /demo\n")
	h.announce(rel{app: "qits-demo", version: "1.0.0", hold: true})
	id := h.requests("qits-demo")[0].ID
	if _, err := h.e.ApproveRequest(h.ctx, id, "alice"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	h.announce(rel{app: "qits-demo", version: "1.0.0", hold: true})
	reqs := h.requests("qits-demo")
	if len(reqs) != 2 {
		t.Fatalf("requests %+v", reqs)
	}
	newest := reqs[0]
	if newest.ID == id {
		newest = reqs[1]
	}
	if newest.QualityGate != "MET" || newest.DeploymentID == nil {
		t.Fatalf("re-announced request %+v", newest)
	}
	mustContain(t, deref(newest.GateDetail), "approved by alice on the earlier request "+id)
}

func TestADeclineSettlesUnmetWithWhoAndWhenAndQueuesNothing(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /demo\n")
	heldBusRelease(h, "qits-demo", "1.0.0", "qits-rr-2")
	id := h.requests("qits-demo")[0].ID
	res, err := h.e.DeclineRequest(h.ctx, id, " not today ", "bob")
	if err != nil {
		t.Fatal(err)
	}
	r := res.DeploymentRequest
	if r.QualityGate != "UNMET" || r.GateSettledAt == nil || deref(r.DeclinedBy) != "bob" || r.DeclinedAt == nil || deref(r.GateDetail) != "declined by bob: not today" {
		t.Fatalf("declined %+v", r)
	}
	if res.Deployment != nil || len(h.deployments("qits-demo")) != 0 {
		t.Fatal("a decline queues nothing")
	}
	ev := h.events.named("DeploymentRequestDeclined")
	if len(ev) != 1 || ev[0].Payload["note"] != "not today" || ev[0].Payload["environment"] != "dev" || ev[0].Payload["releaseRequestQualifiedId"] != "qits-rr-2" {
		t.Fatalf("declined events %v", ev)
	}
	// A second decline is refused, and so is declining a request that was not held.
	if _, err := h.e.DeclineRequest(h.ctx, id, "", "bob"); statusOf(t, err) != http.StatusConflict {
		t.Fatal()
	}
	plain := h.seedRequest(reqSeed{app: "qits-x", version: "1", repo: "r", settled: true})
	if _, err := h.e.DeclineRequest(h.ctx, plain.ID, "", ""); statusOf(t, err) != http.StatusConflict {
		t.Fatal()
	}
	if _, err := h.e.DeclineRequest(h.ctx, "missing", "", ""); statusOf(t, err) != http.StatusNotFound {
		t.Fatal()
	}
}

func TestAnEmptyNoteIsADeclineWithoutANote(t *testing.T) {
	h := newHarness(t)
	r := h.seedRequest(reqSeed{app: "qits-demo", version: "1.0.0", repo: "r", gate: "UNMET", hold: true})
	res, err := h.e.DeclineRequest(h.ctx, r.ID, "", "")
	if err != nil {
		t.Fatal(err)
	}
	if deref(res.DeploymentRequest.GateDetail) != "declined by an operator" {
		t.Fatalf("detail %q", deref(res.DeploymentRequest.GateDetail))
	}
	if _, ok := h.events.named("DeploymentRequestDeclined")[0].Payload["note"]; ok {
		t.Fatal("no note expected")
	}
}

func TestASupersededHeldRequestCanStillBeDeclined(t *testing.T) {
	h := newHarness(t)
	r := h.seedRequest(reqSeed{app: "qits-demo", version: "1.0.0", repo: "r", gate: "UNMET", hold: true})
	h.seedRequest(reqSeed{app: "qits-demo", version: "1.0.1", repo: "r", settled: true})
	if _, err := h.e.DeclineRequest(h.ctx, r.ID, "", "bob"); err != nil {
		t.Fatal(err)
	}
}

func TestHeldSiblingsOfTheReleaseRequestAreSettledTooAndEachIsAnnounced(t *testing.T) {
	h := newHarness(t)
	a := h.seedRequest(reqSeed{app: "qits-a", version: "1", repo: "r", gate: "UNMET", hold: true, qid: "qits-rr-5", project: "p"})
	b := h.seedRequest(reqSeed{app: "qits-b", version: "1", repo: "r", gate: "UNMET", hold: true, qid: "qits-rr-5"})
	if _, err := h.e.DeclineRequest(h.ctx, a.ID, "nope", "bob"); err != nil {
		t.Fatal(err)
	}
	got, _ := h.e.GetRequest(h.ctx, b.ID)
	if deref(got.DeploymentRequest.DeclinedBy) != "bob" || got.DeploymentRequest.GateSettledAt == nil {
		t.Fatalf("sibling not settled: %+v", got.DeploymentRequest)
	}
	if n := len(h.events.named("DeploymentRequestDeclined")); n != 2 {
		t.Fatalf("expected two declined events, got %d", n)
	}
}

func TestAReleaseRequestWithAnApprovedSiblingCannotBeDeclined(t *testing.T) {
	h := newHarness(t)
	h.spec("1", "routes: /a\n")
	a := h.seedRequest(reqSeed{app: "qits-a", version: "1", repo: "r", gate: "UNMET", hold: true, qid: "qits-rr-6"})
	b := h.seedRequest(reqSeed{app: "qits-b", version: "1", repo: "r", gate: "UNMET", hold: true, qid: "qits-rr-6"})
	if _, err := h.e.ApproveRequest(h.ctx, a.ID, ""); err != nil {
		t.Fatal(err)
	}
	_, err := h.e.DeclineRequest(h.ctx, b.ID, "", "bob")
	if statusOf(t, err) != http.StatusConflict {
		t.Fatal()
	}
	mustContain(t, err.Error(), "was already approved by an operator")
}

func TestADeclinedVersionAnnouncedAgainIsHeldAgainAndNeverDeployed(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /demo\n")
	h.announce(rel{app: "qits-demo", version: "1.0.0", hold: true})
	if _, err := h.e.DeclineRequest(h.ctx, h.requests("qits-demo")[0].ID, "", "bob"); err != nil {
		t.Fatal(err)
	}
	h.announce(rel{app: "qits-demo", version: "1.0.0", hold: true})
	reqs := h.requests("qits-demo")
	if len(reqs) != 2 || reqs[0].QualityGate != "UNMET" || reqs[0].GateSettledAt != nil {
		t.Fatalf("requests %+v", reqs)
	}
	if len(h.deployments("qits-demo")) != 0 {
		t.Fatal("never deployed")
	}
}

func TestListRequests(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /demo\n")
	h.spec("1.0.1", "routes: /demo\n")
	h.announce(rel{app: "qits-demo", version: "1.0.0", priority: sp("HIGH"), project: "proj-1", repo: "repo-1"})
	h.announce(rel{app: "qits-demo", version: "1.0.1", project: "proj-1", repo: "repo-1"})
	h.announce(rel{app: "qits-other", version: "1.0.0", repo: "repo-2"})

	t.Run("the requests of one tier come back newest first", func(t *testing.T) {
		all, err := h.e.ListRequests(h.ctx, h.env.ID, "", "", "", "", false, false)
		if err != nil || len(all) != 3 {
			t.Fatalf("%v %+v", err, all)
		}
		if !all[0].CreatedAt.After(all[2].CreatedAt) && all[0].CreatedAt != all[2].CreatedAt {
			t.Fatal("not newest first")
		}
	})
	t.Run("one application's history is asked for with applicationName", func(t *testing.T) {
		got := h.requests("qits-demo")
		if len(got) != 2 || got[0].Version != "1.0.1" {
			t.Fatalf("%+v", got)
		}
		// The priority the release declared, and null when it declared none.
		if got[1].Priority == nil || *got[1].Priority != "HIGH" || got[0].Priority != nil {
			t.Fatalf("priorities %v %v", got[1].Priority, got[0].Priority)
		}
		if deref(got[0].DeploymentStatus) != "ACTIVE" || deref(got[1].DeploymentStatus) != "DECOMMISSIONED" {
			t.Fatalf("statuses %v %v", deref(got[0].DeploymentStatus), deref(got[1].DeploymentStatus))
		}
	})
	t.Run("an unknown environment is 404 and nothing asked is 400", func(t *testing.T) {
		if _, err := h.e.ListRequests(h.ctx, "platform", "", "", "", "", false, false); statusOf(t, err) != http.StatusNotFound {
			t.Fatal()
		}
		if _, err := h.e.ListRequests(h.ctx, "", "", "", "", "", false, false); statusOf(t, err) != http.StatusBadRequest {
			t.Fatal()
		}
		_, err := h.e.ListRequests(h.ctx, "", "", "", "repo-1", "", false, false)
		if statusOf(t, err) != http.StatusBadRequest {
			t.Fatal()
		}
		mustContain(t, err.Error(), "asked together")
	})
	t.Run("a release is found by the repository and version it was cut from", func(t *testing.T) {
		got, err := h.e.ListRequests(h.ctx, "", "", "", "repo-1", "1.0.0", true, false)
		if err != nil || len(got) != 1 || got[0].ApplicationName != "qits-demo" {
			t.Fatalf("%v %+v", err, got)
		}
	})
	t.Run("a project listing carries its requests", func(t *testing.T) {
		got, err := h.e.ListRequests(h.ctx, "", "", "proj-1", "", "", false, false)
		if err != nil || len(got) != 2 {
			t.Fatalf("%v %+v", err, got)
		}
	})
	t.Run("a request is readable by its own id with the deployment it produced", func(t *testing.T) {
		r := h.requests("qits-other")[0]
		got, err := h.e.GetRequest(h.ctx, r.ID)
		if err != nil || got.Deployment == nil || got.Deployment.ID != deref(r.DeploymentID) || got.Deployment.ApplicationName != "qits-other" {
			t.Fatalf("%v %+v", err, got)
		}
	})
}

func TestTheHeldRequestsOfEveryProjectAreListed(t *testing.T) {
	h := newHarness(t)
	prod := h.seedEnv("prod", false)
	seed := func(s reqSeed) string { s.version = cmp.Or(s.version, "1.0.0"); return h.seedRequest(s).ID }
	names := map[string]string{
		seed(reqSeed{app: "qits-one", repo: "repo-1", project: "proj-1", gate: "UNMET", hold: true}):                       "one",
		seed(reqSeed{app: "qits-two", repo: "repo-2", project: "proj-2", gate: "UNMET", hold: true, env: &prod.ID}):        "two",
		seed(reqSeed{app: "qits-two-blue", variant: "blue", repo: "repo-2", project: "proj-2", gate: "UNMET", hold: true}): "variant",
		seed(reqSeed{app: "qits-old", repo: "repo-3", project: "proj-1", gate: "UNMET", hold: true}):                       "superseded",
		seed(reqSeed{app: "qits-old", version: "1.0.1", repo: "repo-3", project: "proj-1"}):                                "its successor",
		seed(reqSeed{app: "qits-met", repo: "repo-4", project: "proj-1", gate: "MET", hold: true}):                         "met",
		seed(reqSeed{app: "qits-settled", repo: "repo-5", project: "proj-1", gate: "UNMET", hold: true, settled: true}):    "settled",
		seed(reqSeed{app: "qits-waits", repo: "repo-6", project: "proj-1", gate: "UNMET"}):                                 "not held",
	}
	for app, answer := range map[string]func(id string) error{
		"approved": func(id string) error { _, err := h.e.ApproveRequest(h.ctx, id, "alice"); return err },
		"declined": func(id string) error { _, err := h.e.DeclineRequest(h.ctx, id, "", "bob"); return err },
	} {
		h.spec("1.0.0", "routes: /x\n")
		id := seed(reqSeed{app: "qits-" + app, repo: "repo-" + app, project: "proj-1", gate: "UNMET", hold: true})
		if err := answer(id); err != nil {
			t.Fatal(err)
		}
		names[id] = app
	}
	h.drain()
	list := func(env, app, project, repo, version string, variants bool) string {
		t.Helper()
		got, err := h.e.ListRequests(h.ctx, env, app, project, repo, version, variants, true)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, r := range got {
			out = append(out, names[r.ID])
		}
		return strings.Join(out, ", ")
	}
	for _, c := range []struct {
		name, env, app, project, repo, version string
		variants                               bool
		want                                   string
	}{
		{name: "alone, newest first", want: "variant, two, one"},
		{name: "an application", app: "qits-two", want: "two"},
		{name: "an environment", env: h.env.ID, want: "variant, one"},
		{name: "an application in an environment", env: h.env.ID, app: "qits-one", want: "one"},
		{name: "a project", project: "proj-1", want: "one"},
		{name: "a release", repo: "repo-2", version: "1.0.0", want: "two"},
		{name: "a release with its variants", repo: "repo-2", version: "1.0.0", variants: true, want: "variant, two"},
		{name: "a superseded release", repo: "repo-3", version: "1.0.0", want: ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := list(c.env, c.app, c.project, c.repo, c.version, c.variants); got != c.want {
				t.Errorf("%q, want %q", got, c.want)
			}
		})
	}
	t.Run("half a release is refused", func(t *testing.T) {
		if _, err := h.e.ListRequests(h.ctx, "", "", "", "repo-1", "", false, true); statusOf(t, err) != http.StatusBadRequest {
			t.Error(err)
		}
	})
	t.Run("a release known only from its announcement supersedes too", func(t *testing.T) {
		if claimed, err := h.e.Tips.Claim(h.ctx, "qits-one", "1.0.1"); err != nil || !claimed {
			t.Fatal(claimed, err)
		}
		if got := list("", "", "", "", "", false); got != "variant, two" {
			t.Error(got)
		}
	})
	t.Run("one whose newest release cannot be read stays listed", func(t *testing.T) {
		var log bytes.Buffer
		h.e.Tips, h.e.Log = &ReleaseTips{Pool: closedPool(t)}, slog.New(slog.NewTextHandler(&log, nil))
		if got := list("", "", "", "", "", false); got != "superseded, variant, two, one" {
			t.Error(got)
		}
		mustContain(t, log.String(), "application=qits-old")
	})
}

func TestAProjectListingCarriesEveryPendingRequestAndCapsTheSettledOnesAtTen(t *testing.T) {
	h := newHarness(t)
	for i := 0; i < 12; i++ {
		h.seedRequest(reqSeed{app: "qits-demo", version: "1.0." + strings.Repeat("1", i+1), repo: "r", project: "proj-9", settled: true})
	}
	for i := 0; i < 3; i++ {
		h.seedRequest(reqSeed{app: "qits-held", version: "2.0." + strings.Repeat("1", i+1), repo: "r", project: "proj-9", gate: "UNMET", hold: true})
	}
	// A request whose deployment is still in flight counts as pending although its gate settled.
	dep := h.seedDeployment(depSeed{app: "qits-flight", status: "QUEUED", version: "1"})
	h.seedRequest(reqSeed{app: "qits-flight", version: "1", repo: "r", project: "proj-9", settled: true, depID: dep.ID})
	got, err := h.e.ListRequests(h.ctx, "", "", "proj-9", "", "", false, false)
	if err != nil {
		t.Fatal(err)
	}
	pending, settled := 0, 0
	for _, r := range got {
		if r.GateSettledAt == nil || deref(r.DeploymentStatus) == "QUEUED" {
			pending++
		} else {
			settled++
		}
	}
	if pending != 4 || settled != ProjectCompletedLimit {
		t.Fatalf("pending %d settled %d", pending, settled)
	}
}

func TestARequestWhoseDeploymentIsGoneCarriesNoStatus(t *testing.T) {
	h := newHarness(t)
	r := h.seedRequest(reqSeed{app: "qits-demo", version: "1", repo: "r", settled: true, depID: ids.New().String()})
	got := h.requests("qits-demo")
	if len(got) != 1 || got[0].DeploymentStatus != nil {
		t.Fatalf("%+v", got)
	}
	one, err := h.e.GetRequest(h.ctx, r.ID)
	if err != nil || one.Deployment != nil {
		t.Fatalf("%v %+v", err, one)
	}
	_ = time.Now
}

func TestToRequestDTOListsDeclaredVariantsOnlyOnTheMainRequest(t *testing.T) {
	r := store.PdDeploymentRequest{ID: "r1", ApplicationName: "qits-a", Version: "1", QualityGate: "MET"}
	r.DeclaredVariants = sp("a, ,b")
	if dto := toRequestDTO(r, nil); !slices.Equal(dto.Variants, []string{"a", "b"}) {
		t.Fatalf("%+v", dto.Variants)
	}
	r.Variant = sp("a")
	if dto := toRequestDTO(r, nil); len(dto.Variants) != 0 {
		t.Fatalf("%+v", dto.Variants)
	}
}
