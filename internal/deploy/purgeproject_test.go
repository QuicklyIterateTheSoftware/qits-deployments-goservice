package deploy

import (
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

const (
	alphaID   = "00000000-0000-4000-8000-00000000000a"
	betaID    = "00000000-0000-4000-8000-00000000000b"
	unknownID = "00000000-0000-4000-8000-00000000000c"
	lateID    = "00000000-0000-4000-8000-00000000000d" // only qits-projects' listing has it
)

// newPurgeHarness has the projects alpha and beta, and an artifacts service that removes nothing.
func newPurgeHarness(t *testing.T) *harness {
	h := newHarness(t)
	h.seedProject(alphaID, "alpha", false)
	h.seedProject(betaID, "beta", false)
	h.projects.handle(jsonReply(200, map[string]any{"entries": []any{map[string]any{"project": map[string]string{"id": lateID, "slug": "late"}}}}))
	h.artifact.handle(jsonReply(200, map[string]any{"removed": []any{}}))
	return h
}

// published puts a release of the application x in the ledger; an empty project or repository is none.
func (h *harness) published(project, repo string) {
	h.t.Helper()
	if _, err := h.q.UpsertOwedRelease(h.ctx, store.UpsertOwedReleaseParams{
		ID: ids.New().String(), EventID: ids.New().String(), ApplicationName: "x", Version: "1", PackageName: sp("qits/x"),
		RepoID: sp("id-" + repo), ProjectID: strPtrOrNil(project), RepoName: strPtrOrNil(repo), AcceptedAt: time.Now().UTC(),
	}); err != nil {
		h.t.Fatal(err)
	}
}

// ranFor seeds a deployment of x that reached the orchestrator, and its request when project is not "".
func (h *harness) ranFor(project, version, status string) store.PdDeployment {
	d := h.seedDeployment(depSeed{app: "x", status: status, version: version, container: "dev-x"})
	if project != "" {
		h.seedRequest(reqSeed{app: "x", version: version, project: project, settled: true, depID: d.ID})
	}
	return d
}

// refusedFor seeds a deployment of x that was refused before it reached the orchestrator.
func (h *harness) refusedFor(project, version string) {
	d := h.seedDeployment(depSeed{app: "x", status: "FAILED", version: version})
	h.seedRequest(reqSeed{app: "x", version: version, project: project, settled: true, depID: d.ID})
}

func (h *harness) decommissionedAt(app string, at time.Time) {
	h.t.Helper()
	if err := h.q.InsertDecommission(h.ctx, store.InsertDecommissionParams{
		ID: ids.New().String(), ApplicationName: app, EnvironmentID: &h.env.ID, DecommissionedAt: at,
		Repositories: []byte(`[]`), PurgeOutcome: "PURGED",
	}); err != nil {
		h.t.Fatal(err)
	}
}

func TestADecommissionPurgesOnlyWhatTheApplicationsOwnProjectPublished(t *testing.T) {
	both := func(h *harness) {
		h.published(alphaID, "alpha-service")
		h.published("beta", "beta-service")
	}
	hour := func(n int) time.Time { return time.Now().UTC().Add(time.Duration(n) * time.Hour) }
	for _, c := range []struct {
		name    string
		seed    func(h *harness)
		asked   *string
		repos   []string
		project string // the one that is purged; "" for a 409
		sent    []string
		says    string
	}{
		{name: "the ledger holds two projects' releases of the name", seed: func(h *harness) {
			both(h)
			h.refusedFor("alpha", "1")
		}, project: "alpha", sent: []string{"alpha-service"}},
		{name: "a project is recorded by its id", seed: func(h *harness) {
			both(h)
			h.ranFor(betaID, "1", "GONE")
		}, project: "beta", sent: []string{"beta-service"}},
		{name: "another project's refused release is on top", seed: func(h *harness) {
			both(h)
			h.ranFor(alphaID, "1", "GONE")
			h.refusedFor(betaID, "2")
		}, project: "alpha", sent: []string{"alpha-service"}},
		{name: "another project's refused release is on top of a redeploy, with the same version", seed: func(h *harness) {
			both(h)
			h.ranFor(alphaID, "1", "SUPERSEDED")
			h.ranFor("", "1", "GONE")
			h.refusedFor(betaID, "1")
		}, project: "alpha", sent: []string{"alpha-service"}},
		{name: "a retirement marked another project's refused release as the retired row", seed: func(h *harness) {
			both(h)
			h.ranFor("", "1", "DECOMMISSIONED")
			d := h.seedDeployment(depSeed{app: "x", status: "DECOMMISSIONED", version: "2"})
			h.seedRequest(reqSeed{app: "x", version: "2", project: "beta", settled: true, depID: d.ID})
		}, says: "alpha, beta"},
		{name: "a rollback repeats an older deployment", seed: func(h *harness) {
			both(h)
			h.ranFor("alpha", "1", "SUPERSEDED")
			h.ranFor("alpha", "2", "SUPERSEDED")
			h.ranFor("", "1", "GONE")
		}, project: "alpha", sent: []string{"alpha-service"}},
		{name: "the name was another project's before a decommission", seed: func(h *harness) {
			both(h)
			old := h.seedDeployment(depSeed{app: "x", status: "DECOMMISSIONED", version: "1", container: "dev-x", created: hour(-3)})
			h.seedRequest(reqSeed{app: "x", version: "1", project: "beta", settled: true, depID: old.ID})
			h.decommissionedAt("x", hour(-2))
			h.seedDeployment(depSeed{app: "x", status: "GONE", version: "2", container: "dev-x", created: hour(-1)})
		}, says: "alpha, beta"},
		{name: "a decommission is run again to retry its purge", seed: func(h *harness) {
			both(h)
			first := h.seedDeployment(depSeed{app: "x", status: "SUPERSEDED", version: "1", container: "dev-x", created: hour(-3)})
			h.seedRequest(reqSeed{app: "x", version: "1", project: "alpha", settled: true, depID: first.ID})
			h.seedDeployment(depSeed{app: "x", status: "DECOMMISSIONED", version: "1", container: "dev-x", created: hour(-2)})
			h.decommissionedAt("x", hour(-1))
		}, project: "alpha", sent: []string{"alpha-service"}},
		{name: "two projects released the version of a row without a request", seed: func(h *harness) {
			h.published("alpha", "alpha-service")
			h.seedRequest(reqSeed{app: "x", version: "1", project: "alpha", settled: true})
			h.seedRequest(reqSeed{app: "x", version: "1", project: "beta", settled: true})
			h.seedDeployment(depSeed{app: "x", status: "FAILED", version: "1"})
		}, says: "alpha, beta"},
		{name: "one project released the version of a row without a request", seed: func(h *harness) {
			both(h)
			h.seedRequest(reqSeed{app: "x", version: "1", project: "beta", settled: true})
			h.seedDeployment(depSeed{app: "x", status: "FAILED", version: "1"})
		}, project: "beta", sent: []string{"beta-service"}},
		{name: "a refused request is no proof for a row that ran", seed: func(h *harness) {
			both(h)
			h.ranFor("", "1", "GONE")
			h.seedRequest(reqSeed{app: "x", version: "1", project: "beta", gate: "UNMET", settled: true})
		}, says: "alpha, beta"},
		{name: "the rows name no project and the ledger names one", seed: func(h *harness) {
			h.published(alphaID, "alpha-service")
			h.published("alpha", "alpha-other")
			h.published("", "old-service")
			h.ranFor("", "1", "GONE")
		}, project: "alpha", sent: []string{"alpha-other", "alpha-service", "old-service"}},
		{name: "the project was deleted", seed: func(h *harness) {
			both(h)
			if _, err := h.pool.Exec(h.ctx, "UPDATE pd_project SET present = false WHERE slug = 'alpha'"); err != nil {
				h.t.Fatal(err)
			}
			h.ranFor(alphaID, "1", "GONE")
		}, project: "alpha", sent: []string{"alpha-service"}},
		{name: "only the listing of qits-projects knows the project", seed: func(h *harness) {
			h.published("late", "late-service")
			h.ranFor(lateID, "1", "GONE")
		}, project: "late", sent: []string{"late-service"}},
		{name: "the named repositories stay beside the project's own", seed: func(h *harness) {
			both(h)
			h.ranFor("alpha", "1", "GONE")
		}, asked: sp("alpha"), repos: []string{"extra", "alpha-service"}, project: "alpha", sent: []string{"alpha-service", "extra"}},
		{name: "the caller names another project than the one on record", seed: func(h *harness) {
			both(h)
			h.ranFor("alpha", "1", "GONE")
		}, asked: sp("beta"), says: "is of the project alpha, not of beta"},
		{name: "no record names a project", seed: func(h *harness) {
			h.published("", "old-service")
			h.ranFor("", "1", "GONE")
		}, says: "no record names its project"},
		{name: "no record names a project, but the caller does", seed: func(h *harness) {
			h.published("", "old-service")
			h.ranFor("", "1", "GONE")
		}, asked: sp("alpha"), project: "alpha", sent: []string{"old-service"}},
		{name: "nobody knows the recorded id", seed: func(h *harness) {
			h.published("beta", "beta-service")
			h.ranFor(unknownID, "1", "GONE")
		}, says: unknownID},
		{name: "nobody knows the recorded id, but the caller names the project", seed: func(h *harness) {
			h.published("beta", "beta-service")
			h.published("alpha", "alpha-service")
			h.ranFor(unknownID, "1", "GONE")
		}, asked: sp("alpha"), project: "alpha", sent: []string{"alpha-service"}},
		{name: "never deployed, and one project released it", seed: func(h *harness) { h.published(alphaID, "alpha-service") },
			repos: []string{"extra"}, project: "alpha", sent: []string{"alpha-service", "extra"}},
		{name: "never deployed, and two projects released it", seed: both, repos: []string{"extra"}, says: "alpha, beta"},
		{name: "never deployed, and a release without a repository names a second project", seed: func(h *harness) {
			h.published("alpha", "alpha-service")
			h.published("beta", "")
		}, repos: []string{"extra"}, says: "alpha, beta"},
		{name: "never deployed, and the caller picks one of two projects", seed: both,
			asked: sp("beta"), repos: []string{"extra"}, project: "beta", sent: []string{"beta-service", "extra"}},
		{name: "never deployed, and the caller names neither of two projects", seed: both,
			asked: sp("gamma"), repos: []string{"extra"}, says: "alpha or beta, not of gamma"},
		{name: "never deployed, and the caller contradicts the one project", seed: func(h *harness) { h.published("alpha", "alpha-service") },
			asked: sp("beta"), repos: []string{"extra"}, says: "is of the project alpha, not of beta"},
		{name: "never deployed or released", seed: func(*harness) {}, repos: []string{"extra"}, says: "with --project"},
		{name: "never deployed or released, but the caller names the project", seed: func(*harness) {},
			asked: sp("alpha"), repos: []string{"extra"}, project: "alpha", sent: []string{"extra"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newPurgeHarness(t)
			c.seed(h)
			before, runs := h.deployments("x"), len(decommissions(h, "x"))
			_, err := h.e.Decommission(h.ctx, h.appID("x"), c.asked, c.repos, "alice")
			if c.project == "" {
				if statusOf(t, err) != http.StatusConflict {
					t.Fatal(err)
				}
				mustContain(t, err.Error(), c.says)
				mustContain(t, err.Error(), "nothing was retired or purged")
				h.wantUntouched("x", before, runs)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			want := `{"project":"` + c.project + `","repositories":["` + strings.Join(c.sent, `","`) + `"]}`
			if calls := h.artifact.recorded(); len(calls) != 1 || calls[0].Body != want {
				t.Fatalf("purge calls %+v, want %s", calls, want)
			}
			recs := decommissions(h, "x")
			if len(recs) != runs+1 || !slices.Equal(recs[runs].repos, c.sent) {
				t.Fatalf("records %+v, want %v", recs, c.sent)
			}
		})
	}
}

func (h *harness) wantUntouched(app string, before []store.PdDeployment, runs int) {
	h.t.Helper()
	after := h.deployments(app)
	if !slices.EqualFunc(before, after, func(a, b store.PdDeployment) bool {
		return a.ID == b.ID && a.Status == b.Status && deref(a.Detail) == deref(b.Detail)
	}) {
		h.t.Fatalf("rows %+v, before %+v", after, before)
	}
	if calls, recs := h.artifact.recorded(), decommissions(h, app); len(calls) != 0 || len(recs) != runs {
		h.t.Fatalf("purge calls %+v, records %+v", calls, recs)
	}
}

func TestADecommissionWhoseProjectCannotBeReadChangesAndPurgesNothing(t *testing.T) {
	for _, table := range []string{"pd_deployment_request", "pd_project", "pd_decommission", "pd_owed_release", "the project listing"} {
		t.Run(table, func(t *testing.T) {
			h := newPurgeHarness(t)
			h.published(alphaID, "alpha-service")
			var repair func()
			if table == "the project listing" {
				// No event named this project, and qits-projects does not answer.
				h.ranFor(lateID, "1", "GONE")
				answer := h.projects.handler
				h.projects.handle(jsonReply(503, nil))
				repair = func() {
					h.projects.handle(answer)
					h.e.ProjectSlugs.Reset()
				}
			} else {
				h.ranFor(alphaID, "1", "GONE")
				repair = h.hides(table)
			}
			before := h.deployments("x")
			// The caller's project does not replace what could not be read.
			for _, asked := range []*string{nil, sp("alpha")} {
				_, err := h.e.Decommission(h.ctx, h.appID("x"), asked, nil, "alice")
				var he *domain.HTTPError
				if err == nil || errors.As(err, &he) {
					t.Fatalf("a failed read is a plain error (a 500), got %v", err)
				}
				mustContain(t, err.Error(), "so nothing was retired or purged; call decommission again")
			}
			repair()
			h.wantUntouched("x", before, 0)
			if _, err := h.e.Decommission(h.ctx, h.appID("x"), nil, nil, "alice"); err != nil {
				t.Fatalf("the same call goes through once it can be read: %v", err)
			}
		})
	}
}

func TestADecommissionTakesOnlyAProjectsSlug(t *testing.T) {
	h := newPurgeHarness(t)
	h.ranFor(alphaID, "1", "GONE")
	before := h.deployments("x")
	for _, project := range []string{"", "Alpha", "al pha", "alpha-", alphaID} {
		if _, err := h.e.Decommission(h.ctx, h.appID("x"), &project, nil, "alice"); statusOf(t, err) != http.StatusBadRequest {
			t.Errorf("%q: %v", project, err)
		}
	}
	h.wantUntouched("x", before, 0)
}
