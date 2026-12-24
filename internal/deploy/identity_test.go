package deploy

// qits-4310 slice 2, project identity. Ported from PdDeploymentRequestApiTest
// (the qits-3081 slug cases) and PdSwarmDeployFlowTest (the qits-3259 binding
// cases).

import (
	"net/http"
	"slices"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/bus"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

// serveProjects answers GET /projects/api/projects with id -> slug pairs.
func (h *harness) serveProjects(pairs ...string) {
	var entries []map[string]any
	for i := 0; i+1 < len(pairs); i += 2 {
		entries = append(entries, map[string]any{"project": map[string]string{"id": pairs[i], "slug": pairs[i+1]}})
	}
	h.projects.handle(jsonReply(http.StatusOK, map[string]any{"entries": entries}))
	h.e.ProjectSlugs.Reset()
}

func (h *harness) requestsOfProject(project string) []DeploymentRequestDTO {
	h.t.Helper()
	rows, err := h.e.ListRequests(h.ctx, "", "", project, "", "", false)
	if err != nil {
		h.t.Fatal(err)
	}
	return rows
}

func versionsOf(rows []DeploymentRequestDTO) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = r.Version
	}
	return out
}

func TestAReleaseNamingItsProjectByUuidOrSlugStoresTheUuidAndTheProjectListsBoth(t *testing.T) {
	// qits-3081: the publishers name SoftwareRelease's project by its slug, and
	// the project's Requests page asks by the UUID. Both forms are stored as the
	// UUID, so the page finds every request whichever form the release carried.
	h := newHarness(t)
	uuid := "0e1a6c4e-3081-4d5b-9c1e-0f0f0f0f3081"
	h.serveProjects(uuid, "proj-3081")
	h.spec("2026.903.201", "routes: /slug\n")
	h.spec("2026.903.202", "routes: /slug\n")

	h.announce(rel{app: "repo-req-slug", version: "2026.903.201", project: uuid})
	h.announce(rel{app: "repo-req-slug", version: "2026.903.202", project: "proj-3081"})

	byUUID := h.requestsOfProject(uuid)
	if got := versionsOf(byUUID); !slices.Equal(got, []string{"2026.903.202", "2026.903.201"}) {
		t.Fatalf("the slug-named release lists under the UUID beside the UUID-named one: %v", got)
	}
	for _, r := range byUUID {
		if deref(r.ProjectID) != uuid {
			t.Fatalf("stored as the UUID: %+v", r)
		}
	}
	if n := len(h.requestsOfProject("proj-3081")); n != 2 {
		t.Fatalf("asking by the slug finds the same requests: %d", n)
	}
}

func TestASlugTheDirectoryCouldNotResolveIsKeptAndStillListsUnderTheUuid(t *testing.T) {
	// qits-3081: qits-projects unreachable at write time keeps the slug the
	// release carried rather than losing the request; once the listing answers,
	// the UUID query finds that row too: the same path every row stored under
	// the slug before qits-4310 takes.
	h := newHarness(t)
	uuid := "0e1a6c4e-3081-4d5b-9c1e-0f0f0f0f3082"
	h.projects.handle(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "qits-projects is down", http.StatusBadGateway)
	})
	h.spec("2026.903.301", "routes: /slug\n")
	h.seedProject(uuid, "proj-3082", true) // its ProjectCreated was read, so the listing is not needed

	h.announce(rel{app: "repo-req-slug-down", version: "2026.903.301", project: "proj-3082"})
	reqs := h.requests("repo-req-slug-down")
	if len(reqs) != 1 || deref(reqs[0].ProjectID) != "proj-3082" {
		t.Fatalf("an unresolvable project is stored as the release named it: %+v", reqs)
	}
	if d := h.deployments("repo-req-slug-down"); len(d) != 1 || d[0].Status != "ACTIVE" {
		t.Fatalf("an unreachable directory never stops a deployment: %+v", d)
	}

	h.serveProjects(uuid, "proj-3082")
	byUUID := h.requestsOfProject(uuid)
	if len(byUUID) != 1 || byUUID[0].Version != "2026.903.301" {
		t.Fatalf("the slug-stored row lists under the UUID: %+v", byUUID)
	}
}

func TestAnApplicationIsBoundToTheRepositoryThatReleasedItFirst(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "application: swarm-bound-app\n")
	h.spec("2.0.0", "application: swarm-bound-app\n")
	h.spec("3.0.0", "application: swarm-bound-other\nvariants: private\n")
	h.git.file("3.0.0", ".config/qits/deployments.private.yml", "application: swarm-bound-app\n", "sha-v")

	h.announce(rel{app: "bound-a", version: "1.0.0", repo: "repo-swarm-bound-a", project: "qits", repoName: "bound-a"})
	// A main file of another repository naming the bound application is refused.
	h.announce(rel{app: "bound-c", version: "2.0.0", repo: "repo-swarm-bound-c", project: "qits", repoName: "bound-c"})
	// So is a variant file of another repository naming it: the refused release
	// did not take the name over.
	h.announce(rel{app: "bound-b", version: "3.0.0", repo: "repo-swarm-bound-b", project: "qits", repoName: "bound-b"})

	bound := h.deployments("swarm-bound-app")
	if len(bound) != 3 {
		t.Fatalf("rows %+v", bound)
	}
	active, refused := 0, 0
	for _, d := range bound {
		switch {
		case d.Status == "ACTIVE":
			active++
			if deref(d.Version) != "1.0.0" {
				t.Fatalf("only the first repository's deployment runs: %+v", d)
			}
		case d.Status == "FAILED" && strings.Contains(deref(d.Detail), "belongs to the repository qits/bound-a"):
			refused++
		}
	}
	if active != 1 || refused != 2 {
		t.Fatalf("active %d refused %d: %+v", active, refused, bound)
	}
	if other := h.deployments("swarm-bound-other"); len(other) != 1 || other[0].Status != "ACTIVE" {
		t.Fatalf("the refused variant never stops its main deployment: %+v", other)
	}
	if got := h.docker.callsLike("pull"); len(got) != 2 {
		t.Fatalf("a refused application pulls nothing: %v", got)
	}
}

func TestRowsWrittenBeforeTheRepositoryNameBindNothing(t *testing.T) {
	// qits-3259 review: a row from before V30 has no repo_name, and its repo_id
	// may be the repository NAME pre-identity releases stored. Such a row must
	// not refuse the next release.
	h := newHarness(t)
	for _, v := range []string{"1.0.0", "2.0.0", "3.0.0"} {
		h.spec(v, "application: swarm-legacy-app\n")
	}
	h.announce(rel{app: "legacy-a", version: "1.0.0", repo: "repo-legacy-a", project: "qits", repoName: "legacy-a", runID: sp("run-legacy-a")})
	if _, err := h.pool.Exec(h.ctx, `UPDATE pd_deployment_request SET repo_name = NULL, repo_id = 'qits-legacy-name' WHERE application_name = 'swarm-legacy-app'`); err != nil {
		t.Fatal(err)
	}

	h.announce(rel{app: "legacy-b", version: "2.0.0", repo: "repo-legacy-b", project: "qits", repoName: "legacy-b", runID: sp("run-legacy-b")})
	byRun := func(run string) store.PdDeployment {
		for _, d := range h.deployments("swarm-legacy-app") {
			if deref(d.RunID) == run {
				return d
			}
		}
		t.Fatalf("no row of %s", run)
		return store.PdDeployment{}
	}
	if d := byRun("run-legacy-b"); d.Status != "ACTIVE" {
		t.Fatalf("a legacy row refuses nothing: %+v", d)
	}

	// ...and the release after this version binds the application.
	h.announce(rel{app: "legacy-c", version: "3.0.0", repo: "repo-legacy-c", project: "qits", repoName: "legacy-c", runID: sp("run-legacy-c")})
	refused := byRun("run-legacy-c")
	if refused.Status != "FAILED" || !strings.Contains(deref(refused.Detail), "belongs to the repository qits/legacy-b") {
		t.Fatalf("refused %+v", refused)
	}
}

func TestAVariantOfAnotherRepositoryIsRefusedTheTunnelKey(t *testing.T) {
	// qits-3259: a variant reading the tunnel key that is neither its reader nor
	// a variant of its owner is refused, and its main deploys.
	h := newHarness(t)
	h.spec("1.0.0", "application: squat-edge\nvariants: private\n")
	h.git.file("1.0.0", ".config/qits/deployments.private.yml",
		"application: squat-edge-private\nvolumes: shared:qits-edge-private-wireguard:/k:ro\n", "sha-v")
	h.announce(rel{app: "squat-service", version: "1.0.0", repo: "repo-swarm-squat", project: "qits", repoName: "squat-service"})

	variant := h.deployments("squat-edge-private")
	if len(variant) != 1 || variant[0].Status != "FAILED" || !strings.Contains(deref(variant[0].Detail), "qits-edge-private-wireguard") {
		t.Fatalf("variant %+v", variant)
	}
	if main := h.deployments("squat-edge"); len(main) != 1 || main[0].Status != "ACTIVE" {
		t.Fatalf("main %+v", main)
	}
}

func TestTheGatewayReadsTheTunnelKeyOnlyFromItsOwnRepository(t *testing.T) {
	// qits-3259: the repository pin, checked where the release's repository is
	// known; the project may be named by its UUID.
	h := newHarness(t)
	uuid := "8273c743-e0bb-4d93-90d4-391aa10d9151"
	h.serveProjects(uuid, "qits")
	h.spec("1.0.0", "application: qits-gateway\nvolumes: shared:qits-edge-private-wireguard:/k:ro\n")
	h.spec("2.0.0", "application: qits-gateway\nvolumes: shared:qits-edge-private-wireguard:/k:ro\n")

	h.announce(rel{app: "qits-gateway-service", version: "1.0.0", repo: "repo-evil", project: "qits", repoName: "evil-service"})
	d := h.deployments("qits-gateway")
	if len(d) != 1 || d[0].Status != "FAILED" || !strings.Contains(deref(d[0].Detail), "only the repository qits/qits-gateway-service may release") {
		t.Fatalf("squat %+v", d)
	}

	h.announce(rel{app: "qits-gateway-service", version: "2.0.0", repo: "repo-gateway", project: uuid, repoName: "qits-gateway-service"})
	d = h.deployments("qits-gateway")
	if len(d) != 2 || d[0].Status != "ACTIVE" {
		t.Fatalf("the gateway's own repository %+v", d)
	}
}

func TestAnApprovalOfARequestFromAnotherRepositoryIsRefused(t *testing.T) {
	// qits-3259: the binding is checked again on approval, since it may have
	// moved while the request was held.
	h := newHarness(t)
	h.spec("1.0.0", "application: swarm-held-app\n")
	h.spec("2.0.0", "application: swarm-held-app\n")
	h.announce(rel{app: "held-a", version: "1.0.0", repo: "repo-held-a", project: "qits", repoName: "held-a"})
	req := h.seedRequest(reqSeed{app: "swarm-held-app", version: "2.0.0", repo: "repo-held-c", project: "qits", repoName: "held-c", gate: "UNMET", hold: true})

	_, err := h.e.ApproveRequest(h.ctx, req.ID, Decider{Name: "alice"})
	if statusOf(t, err) != http.StatusConflict || !strings.Contains(err.Error(), "belongs to the repository qits/held-a") {
		t.Fatalf("approval %v", err)
	}
}

func TestADecommissionLetsTheNameGo(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "application: swarm-moved-app\n")
	h.spec("2.0.0", "application: swarm-moved-app\n")
	h.announce(rel{app: "moved-a", version: "1.0.0", repo: "repo-moved-a", project: "qits", repoName: "moved-a"})
	if _, err := h.pool.Exec(h.ctx, `INSERT INTO pd_decommission (id, application_name, environment_id, decommissioned_at, repositories, purge_outcome)
		VALUES (gen_random_uuid(), 'swarm-moved-app', $1, now(), '[]', 'DONE')`, h.env.ID); err != nil {
		t.Fatal(err)
	}
	h.announce(rel{app: "moved-b", version: "2.0.0", repo: "repo-moved-b", project: "qits", repoName: "moved-b"})
	if d := h.deployments("swarm-moved-app"); len(d) != 2 || d[0].Status != "ACTIVE" {
		t.Fatalf("rows %+v", d)
	}
}

// qits-4897: a request names its repository as it is called now, and its project also when
// qits-projects does not answer.
func TestARequestNamesItsRepositoryAndProjectAsTheyAreNow(t *testing.T) {
	h := newHarness(t)
	const project, repo, unnamed = "0e1a6c4e-4897-4d5b-9c1e-0f0f0f0f4897", "0e1a6c4e-4897-4d5b-9c1e-0f0f0f0f4898", "0e1a6c4e-4897-4d5b-9c1e-0f0f0f0f4899"
	h.projects.handle(jsonReply(http.StatusBadGateway, nil))
	h.seedProject(project, "alpha", false)
	h.spec("1", "routes: /demo\n")
	h.busRelease("01a295e7-0000-7000-8000-000000004897", bus.SoftwareReleasePayload{
		RepoID: repo, Version: "1", PackageName: "qits/qits-demo", RepoName: sp("old"), ProjectID: sp("alpha"),
	})
	if err := h.q.RenameOwedReleaseRepository(h.ctx, store.RenameOwedReleaseRepositoryParams{RepoID: sp(repo), RepoName: sp("new")}); err != nil {
		t.Fatal(err)
	}
	h.seedRequest(reqSeed{app: "qits-unnamed", version: "1", repo: unnamed, noProject: true})
	// An environment that was deleted since has no name any more.
	h.seedRequest(reqSeed{app: "qits-homeless", version: "1", repo: repo, repoName: "old", noProject: true, env: sp("gone")})

	shown := func(r DeploymentRequestDTO) string {
		return deref(r.RepositoryName) + " " + deref(r.ProjectSlug) + " " + deref(r.EnvironmentName)
	}
	for app, want := range map[string]string{"qits-demo": "new alpha " + h.env.Name, "qits-unnamed": "  " + h.env.Name} {
		r := h.requests(app)[0]
		if got := shown(r); got != want {
			t.Errorf("%s: %q, want %q", app, got, want)
		}
		one, err := h.e.GetRequest(h.ctx, r.ID)
		if err != nil || shown(one.DeploymentRequest) != want {
			t.Errorf("%s by id: %q, %v", app, shown(one.DeploymentRequest), err)
		}
	}
	rows, err := h.e.ListRequests(h.ctx, "", "", "", "new", "1", false)
	if err != nil || len(rows) != 2 || shown(rows[0]) != "new alpha " {
		t.Errorf("by the new name: %+v, %v", rows, err)
	}
	if rows, err = h.e.ListRequests(h.ctx, "", "", "", "old", "1", false); err != nil || len(rows) != 0 {
		t.Errorf("the old name is free for another repository: %+v, %v", rows, err)
	}
}
