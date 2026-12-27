package deploy

// A release that is held for so long that the git host deletes its tag (qits-5523).

import (
	"net/http"
	"slices"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

const (
	heldSettings = "routes: /shop\nexposure: private\nupdate_order: stop-first\nhealth_path: /shop/alive\n"
)

// heldShop holds 1.0.0 of qits-shop, off the bus, with heldSettings.
func heldShop(h *harness) (id string) {
	h.t.Helper()
	h.spec("1.0.0", heldSettings)
	heldBusRelease(h, shop, "1.0.0", "shop-rr-1")
	return h.requests(shop)[0].ID
}

func (h *harness) commitOf(id string) string {
	h.t.Helper()
	r, err := h.q.GetDeploymentRequestByID(h.ctx, id)
	if err != nil {
		h.t.Fatal(err)
	}
	return deref(r.CommitSha)
}

// withoutCommit makes a held request one that the deployer before this one stored.
func (h *harness) withoutCommit(id string) {
	h.t.Helper()
	if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment_request SET commit_sha = NULL WHERE id = $1", id); err != nil {
		h.t.Fatal(err)
	}
}

// wantRealSettings wants the shop live with heldSettings.
func (h *harness) wantRealSettings() {
	h.t.Helper()
	d := h.deployments(shop)[0]
	if d.Status != "ACTIVE" || deref(d.Routes) != "/shop" || deref(d.CommitSha) != "sha-1.0.0" {
		h.t.Fatalf("row %s, routes %q, commit %q: %s", d.Status, deref(d.Routes), deref(d.CommitSha), deref(d.Detail))
	}
	creates := h.docker.CallsLike("service", "create")
	if len(creates) != 1 {
		h.t.Fatalf("creates %v", creates)
	}
	argv := strings.Join(creates[0], " ")
	for _, want := range []string{"exposure=private", "--update-order stop-first", "/shop/alive"} {
		if !strings.Contains(argv, want) {
			h.t.Errorf("the service was not created with %q: %s", want, argv)
		}
	}
}

// wantHeld wants the request as it was before somebody tried to start it.
func (h *harness) wantHeld(id, app string) {
	h.t.Helper()
	r := h.request(id)
	if r.GateSettledAt != nil || r.QualityGate != "UNMET" || r.DeploymentID != nil || r.ApprovedBy != nil {
		h.t.Fatalf("the request is not held any more: %+v", r)
	}
	h.wantStarts(app, 0)
}

func TestAHeldReleaseWhoseTagIsGoneIsDeployedWithItsSettings(t *testing.T) {
	h := newHarness(t)
	id := heldShop(h)
	h.git.lose("refs/tags/1.0.0")
	if _, err := h.e.ApproveRequest(h.ctx, id, "alice"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	h.wantRealSettings()
}

func TestAHeldReleaseThatCannotBeFoundIsRefusedAndStaysHeld(t *testing.T) {
	for name, lose := range map[string]func(h *harness, id string){
		"no commit was noted":    func(h *harness, id string) { h.withoutCommit(id); h.git.lose("refs/tags/1.0.0") },
		"the commit is gone too": func(h *harness, _ string) { h.git.lose("refs/tags/1.0.0", "sha-1.0.0") },
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			id := heldShop(h)
			lose(h, id)
			_, err := h.e.ApproveRequest(h.ctx, id, "alice")
			if statusOf(t, err) != http.StatusConflict {
				t.Fatal(err)
			}
			mustContain(t, err.Error(), "cannot be approved: the git host does not have qits-shop@1.0.0 any more")
			mustContain(t, err.Error(), "Release the application again")
			h.wantHeld(id, shop)
			if _, err := h.e.DeclineRequest(h.ctx, id, "", "alice"); err != nil {
				t.Fatalf("it can be declined: %v", err)
			}
		})
	}
}

func TestAGitHostThatDoesNotAnswerIsNoMissingFile(t *testing.T) {
	h := newHarness(t)
	id := heldShop(h)
	refused := func() {
		t.Helper()
		_, err := h.e.ApproveRequest(h.ctx, id, "alice")
		if statusOf(t, err) != http.StatusBadGateway {
			t.Fatal(err)
		}
		mustContain(t, err.Error(), "could not read the spec of qits-shop@1.0.0")
		h.wantHeld(id, shop)
	}
	h.git.atCommit("sha-1.0.0", specPath, http.StatusBadGateway, "")
	refused()
	// The file is not there, and whether its commit is, is not known.
	h.git.atCommit("sha-1.0.0", specPath, http.StatusNotFound, "")
	h.git.treeFails = http.StatusBadGateway
	refused()

	h.git.treeFails = 0
	h.spec("1.0.0", heldSettings)
	if _, err := h.e.ApproveRequest(h.ctx, id, "alice"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	h.wantRealSettings()
}

func TestAHeldReleaseThatNeverHadAFileIsDeployed(t *testing.T) {
	for name, before := range map[string]func(h *harness, id string){
		"with its tag":           func(*harness, string) {},
		"without its tag":        func(h *harness, _ string) { h.git.lose("refs/tags/1.0.0") },
		"of the deployer before": func(h *harness, id string) { h.withoutCommit(id) },
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.announce(rel{app: "qits-plain", version: "1.0.0", hold: true})
			id := h.requests("qits-plain")[0].ID
			before(h, id)
			if _, err := h.e.ApproveRequest(h.ctx, id, "alice"); err != nil {
				t.Fatal(err)
			}
			h.wantStarts("qits-plain", 1)
			if d := h.deployments("qits-plain")[0]; d.Status != "ACTIVE" || deref(d.CommitSha) != "sha-1.0.0" {
				t.Fatalf("row %+v", d)
			}
		})
	}
}

func TestTheCriterionOfAHeldReleaseWhoseTagIsGone(t *testing.T) {
	h := newHarness(t)
	h.clocked()
	newReleaseWorld(h).is("b-rr-1", "FINALIZED")
	id := heldShop(h)
	h.git.lose("refs/tags/1.0.0")
	h.set(id, forRequest("b-rr-1"))
	h.wantCriterion(id, AutoResolveMet, "")
	h.wantStarts(shop, 1)
	h.wantRealSettings()
}

func TestTheCriterionOfAHeldReleaseThatCannotBeFoundEndsWithTheReason(t *testing.T) {
	h := newHarness(t)
	h.clocked()
	desk := newHoldDesk(h)
	newReleaseWorld(h).is("b-rr-1", "FINALIZED")
	id := heldShop(h)
	h.withoutCommit(id)
	h.git.lose("refs/tags/1.0.0")
	h.set(id, forRequest("b-rr-1"))
	got := h.request(id).AutoResolve
	if got == nil || got.State != AutoResolveImpossible {
		t.Fatalf("criterion %+v", got)
	}
	mustContain(t, deref(got.Detail), "it cannot be approved: the git host does not have qits-shop@1.0.0 any more")
	if h.looks() != 0 {
		t.Fatal("it is not tried again")
	}
	h.wantHeld(id, shop)
	h.e.HoldIssues.Sweep(h.ctx)
	if len(desk.opened) != 1 {
		t.Fatalf("issues %v", desk.opened)
	}
}

func TestAHeldVariantWhoseFileCannotBeFoundIsRefused(t *testing.T) {
	const variantPath = ".config/qits/deployments.private.yml"
	seed := func(t *testing.T) (*harness, store.PdDeploymentRequest) {
		h := newHarness(t)
		h.spec("1.0.0", "routes: /edge\nvariants: private\n")
		h.git.file("1.0.0", variantPath, "exposure: private\n", "sha-1.0.0")
		h.seedRequest(reqSeed{app: "qits-edge", version: "1.0.0", repo: "repo-edge", settled: true})
		return h, h.seedRequest(reqSeed{app: "qits-edge-private", version: "1.0.0", repo: "repo-edge", variant: "private", gate: "UNMET", hold: true})
	}
	refused := func(t *testing.T, h *harness, id, why string) {
		t.Helper()
		_, err := h.e.ApproveRequest(h.ctx, id, "alice")
		if statusOf(t, err) != http.StatusConflict {
			t.Fatal(err)
		}
		mustContain(t, err.Error(), why)
		h.wantHeld(id, "qits-edge-private")
	}
	t.Run("the tag is gone", func(t *testing.T) {
		h, r := seed(t)
		h.git.lose("refs/tags/1.0.0")
		refused(t, h, r.ID, "the git host does not have qits-edge-private@1.0.0 any more")
	})
	t.Run("the tag is gone and the commit is noted", func(t *testing.T) {
		h, r := seed(t)
		h.e.noteHeldCommits(h.ctx)
		h.git.lose("refs/tags/1.0.0")
		if _, err := h.e.ApproveRequest(h.ctx, r.ID, "alice"); err != nil {
			t.Fatal(err)
		}
		h.wantStarts("qits-edge-private", 1)
		if pulls := h.docker.CallsLike("pull"); len(pulls) != 1 || !strings.HasSuffix(pulls[0][1], "/qits/qits-edge:1.0.0") {
			t.Fatalf("pulls %v: the main file names the image", pulls)
		}
	})
	t.Run("the release has no such file", func(t *testing.T) {
		h, r := seed(t)
		h.git.forget("1.0.0", variantPath)
		refused(t, h, r.ID, "its release has no "+variantPath)
	})
	t.Run("the release has no main file", func(t *testing.T) {
		h, r := seed(t)
		h.git.forget("1.0.0", specPath)
		refused(t, h, r.ID, "its release has no "+specPath+", which names the image of its variants")
	})
}

// The commit of what the deployer before this one held is noted while the tag is there.
func TestTheCommitOfAHeldRequestIsNoted(t *testing.T) {
	h := newHarness(t)
	id := heldShop(h)
	if got := h.commitOf(id); got != "sha-1.0.0" {
		t.Fatalf("a release is held with the commit %q", got)
	}
	h.withoutCommit(id)
	h.git.treeFails = http.StatusBadGateway
	h.e.noteHeldCommits(h.ctx)
	if got := h.commitOf(id); got != "" {
		t.Fatalf("commit %q", got)
	}
	h.git.treeFails = 0
	h.e.noteHeldCommits(h.ctx)
	if got := h.commitOf(id); got != "sha-1.0.0" {
		t.Fatalf("commit %q", got)
	}

	lost := h.held("lost", "lost-rr-1")
	h.git.lose("refs/tags/1.0.0")
	before := h.git.hitCount("1.0.0", "")
	h.e.noteHeldCommits(h.ctx)
	h.e.noteHeldCommits(h.ctx)
	if asked := h.git.hitCount("1.0.0", "") - before; asked != 1 || h.commitOf(lost.ID) != "" {
		t.Fatalf("asked %d times for a tag that is gone, commit %q", asked, h.commitOf(lost.ID))
	}
}

// The endpoints are read once more when a held release starts.
func TestAHeldReleaseWhoseTagIsGoneKeepsItsEndpoints(t *testing.T) {
	h := newHarness(t)
	h.git.file("1.0.0", endpointsPath, "version: 1\nendpoints:\n"+joinPath, "sha-1.0.0")
	id := heldShop(h)
	h.git.lose("refs/tags/1.0.0")
	if _, err := h.e.ApproveRequest(h.ctx, id, "alice"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	if got := h.has(); got != shop+" /join" {
		t.Fatalf("has %q, %+v", got, h.listed())
	}
}

// A restart between the approval and the deployment reads the row's commit.
func TestAnApprovedReleaseWhoseTagIsGoneSurvivesARestart(t *testing.T) {
	h := newHarness(t)
	id := heldShop(h)
	h.git.lose("refs/tags/1.0.0")
	if _, _, err := h.e.start(h.ctx, id, starter{by: "alice", detail: "approved by alice"}); err != nil {
		t.Fatal(err)
	}
	h.e.SweepInFlight(h.ctx)
	h.drain()
	h.wantRealSettings()
}

// An older version that somebody asks for by hand is not deployed with the defaults either.
func TestAReleaseByHandWhoseTagIsGoneIsRefused(t *testing.T) {
	h := newHarness(t)
	h.git.lose("refs/tags/1.0.0")
	h.announce(rel{app: "qits-old", version: "1.0.0"})
	r := h.requests("qits-old")[0]
	if r.QualityGate != "UNMET" || r.GateSettledAt == nil || len(h.deployments("qits-old")) != 0 {
		t.Fatalf("request %+v", r)
	}
	mustContain(t, deref(r.GateDetail), "the git host has no tag 1.0.0 of the repository")
	if got := h.events.names(); !slices.Equal(got, []string{"DeploymentFailed"}) {
		t.Fatalf("events %v", got)
	}

	// While the git host does not say whether the tag is there, the release waits.
	h.git.treeFails = http.StatusBadGateway
	h.announce(rel{app: "qits-new", version: "2.0.0"})
	if len(h.holdsOf("qits-new")) != 1 {
		t.Fatal("it waits")
	}
	h.git.treeFails = 0
	h.e.RetrySpecReads(h.ctx)
	h.drain()
	if d := h.deployments("qits-new")[0]; d.Status != "ACTIVE" {
		t.Fatalf("row %+v", d)
	}
}
