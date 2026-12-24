package reads

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/projectslugs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// Ported from PdRepositoryActiveApiTest. The rows a release would write are inserted directly.

func request(t *testing.T, s *Service, app string, envID, repoID, repoName, deploymentID *string, hold bool, settled bool) string {
	t.Helper()
	id := ids.New().String()
	var settledAt *time.Time
	if settled {
		now := time.Now().UTC()
		settledAt = &now
	}
	if _, err := s.Pool.Exec(context.Background(), `
		INSERT INTO pd_deployment_request (id, application_name, version, environment_id, repo_id, repo_name, quality_gate,
			deployment_id, created_at, gate_settled_at, deploy_hold)
		VALUES ($1, $2, '2026.1220.100000', $3, $4, $5, 'MET', $6, now(), $7, $8)`,
		id, app, envID, repoID, repoName, deploymentID, settledAt, hold); err != nil {
		t.Fatal(err)
	}
	return id
}

func owed(t *testing.T, s *Service, app string, repoID, repoName *string) {
	t.Helper()
	if _, err := s.Pool.Exec(context.Background(), `
		INSERT INTO pd_owed_release (id, event_id, application_name, version, repo_id, repo_name, accepted_at)
		VALUES ($1, $2, $3, '2026.1220.100000', $4, $5, now())`,
		ids.New().String(), ids.New().String(), app, repoID, repoName); err != nil {
		t.Fatal(err)
	}
}

func active(t *testing.T, s *Service, repo string) RepositoryActiveDTO {
	t.Helper()
	got, err := s.GetRepositoryActiveDeployments(context.Background(), repo, nil)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestARepositoryWithNoDeploymentsIsNotActive(t *testing.T) {
	s := newReads(t)
	got := active(t, s, "repo-never-deployed")
	if got.Repository != "repo-never-deployed" || got.Active || got.Applications == nil || len(got.Applications) != 0 ||
		got.PendingRequests == nil || len(got.PendingRequests) != 0 {
		t.Fatalf("got %#v", got)
	}
}

func TestABlankRepositoryNameIsABadRequest(t *testing.T) {
	_, err := newReads(t).GetRepositoryActiveDeployments(context.Background(), "  ", nil)
	wantStatus(t, err, http.StatusBadRequest)
}

func TestARepositoryWithAnActiveDeploymentReportsApplicationEnvironmentAndStatus(t *testing.T) {
	s := newReads(t)
	e := env(t, s, "act-live")
	deploy(t, s, dep{app: "repo-active", status: "ACTIVE", envID: &e})
	got := active(t, s, "repo-active")
	if !got.Active || len(got.Applications) != 1 || len(got.PendingRequests) != 0 {
		t.Fatalf("got %+v", got)
	}
	a := got.Applications[0]
	if a.ApplicationName != "repo-active" || a.EnvironmentName == nil || *a.EnvironmentName != "act-live" || a.Status != "ACTIVE" {
		t.Fatalf("application = %+v", a)
	}
}

func TestARepositoryRetiredToDecommissionedIsNotActive(t *testing.T) {
	s := newReads(t)
	e := env(t, s, "act-retired")
	deploy(t, s, dep{app: "repo-retired", status: "ACTIVE", envID: &e})
	deploy(t, s, dep{app: "repo-retired", status: "DECOMMISSIONED", envID: &e})
	if got := active(t, s, "repo-retired"); got.Active || len(got.Applications) != 0 {
		t.Fatalf("got %+v", got)
	}
}

func TestADecommissionedRowOverAnUnreadableSpecStillReportsSpecUnreadable(t *testing.T) {
	s := newReads(t)
	e := env(t, s, "act-unreadable")
	deploy(t, s, dep{app: "repo-unreadable", status: "SPEC_UNREADABLE", envID: &e})
	deploy(t, s, dep{app: "repo-unreadable", status: "DECOMMISSIONED", envID: &e})
	got := active(t, s, "repo-unreadable")
	if !got.Active || len(got.Applications) != 1 || got.Applications[0].Status != "SPEC_UNREADABLE" {
		t.Fatalf("got %+v", got)
	}
}

func TestQueuedStartingSpecUnreadableAndScaledToZeroAreActive(t *testing.T) {
	s := newReads(t)
	e := env(t, s, "act-states")
	repos := map[string]string{"QUEUED": "repo-queued", "STARTING": "repo-starting", "SPEC_UNREADABLE": "repo-spec-unreadable", "SCALED_TO_ZERO": "repo-scaled-to-zero"}
	for _, st := range []string{"QUEUED", "STARTING", "SPEC_UNREADABLE", "SCALED_TO_ZERO"} {
		repo := repos[st]
		deploy(t, s, dep{app: repo, status: st, envID: &e})
		got := active(t, s, repo)
		if !got.Active || len(got.Applications) != 1 || got.Applications[0].Status != st || *got.Applications[0].EnvironmentName != "act-states" {
			t.Fatalf("%s: got %+v", st, got)
		}
	}
}

func TestAFailedAttemptAfterAnActiveDeploymentStillReportsActive(t *testing.T) {
	s := newReads(t)
	e := env(t, s, "act-failed-after")
	deploy(t, s, dep{app: "repo-failed-after", status: "ACTIVE", envID: &e})
	deploy(t, s, dep{app: "repo-failed-after", status: "FAILED", envID: &e})
	got := active(t, s, "repo-failed-after")
	if !got.Active || len(got.Applications) != 1 || got.Applications[0].Status != "ACTIVE" {
		t.Fatalf("got %+v", got)
	}
	// Only failures: not active.
	deploy(t, s, dep{app: "repo-only-failed", status: "FAILED", envID: &e})
	if got := active(t, s, "repo-only-failed"); got.Active {
		t.Fatalf("got %+v", got)
	}
}

func TestAnUnsettledHeldRequestIsActiveAndSettlingItIsNot(t *testing.T) {
	s := newReads(t)
	e := env(t, s, "act-held")
	repo := "repo-held"
	id := request(t, s, repo, &e, &repo, &repo, nil, true, false)
	got := active(t, s, repo)
	if !got.Active || len(got.Applications) != 0 || len(got.PendingRequests) != 1 {
		t.Fatalf("got %+v", got)
	}
	p := got.PendingRequests[0]
	if p.ID != id || p.ApplicationName != repo || *p.EnvironmentName != "act-held" || p.Status != "HELD" {
		t.Fatalf("pending = %+v", p)
	}
	if _, err := s.Pool.Exec(context.Background(), `UPDATE pd_deployment_request SET gate_settled_at = now() WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	if got := active(t, s, repo); got.Active || len(got.PendingRequests) != 0 {
		t.Fatalf("a declined (settled) request is no longer active: %+v", got)
	}
}

func TestAnUnsettledUnheldRequestIsPendingAndASettledOneShowsItsDeployment(t *testing.T) {
	s := newReads(t)
	e := env(t, s, "act-pending")
	repo := "repo-pending"
	request(t, s, repo, &e, &repo, &repo, nil, false, false)
	starting := deploy(t, s, dep{app: "other-app", status: "STARTING", envID: &e})
	request(t, s, "other-app", &e, &repo, nil, &starting, false, true)
	got := active(t, s, repo)
	statuses := map[string]string{}
	for _, p := range got.PendingRequests {
		statuses[p.ApplicationName] = p.Status
	}
	if statuses[repo] != "PENDING" || statuses["other-app"] != "STARTING" {
		t.Fatalf("pending = %+v", got.PendingRequests)
	}
	// The deployment behind the settled request is active too, found through the repo id.
	if len(got.Applications) != 1 || got.Applications[0].ApplicationName != "other-app" {
		t.Fatalf("applications = %+v", got.Applications)
	}
}

func TestARequestWithNoEnvironmentAndAnUnknownEnvironmentResolveAsTheyCan(t *testing.T) {
	s := newReads(t)
	repo := "repo-envless"
	gone := "env-gone"
	request(t, s, repo, nil, &repo, &repo, nil, false, false)
	deploy(t, s, dep{app: repo, status: "ACTIVE", envID: &gone})
	deploy(t, s, dep{app: repo, status: "ACTIVE"})
	got := active(t, s, repo)
	if len(got.PendingRequests) != 1 || got.PendingRequests[0].EnvironmentName != nil {
		t.Fatalf("pending = %+v", got.PendingRequests)
	}
	if len(got.Applications) != 2 {
		t.Fatalf("applications = %+v", got.Applications)
	}
	// Sorted by application name, then environment name with nil first.
	if got.Applications[0].EnvironmentName != nil || *got.Applications[1].EnvironmentName != gone {
		t.Fatalf("an unknown environment id is shown as itself, nil sorts first: %+v", got.Applications)
	}
}

func TestActiveApplicationsAreSortedByNameThenEnvironment(t *testing.T) {
	s := newReads(t)
	b := env(t, s, "zz-env")
	a := env(t, s, "aa-env")
	repo := "repo-sorted"
	repoID := ids.New().String()
	request(t, s, "app-b", &a, &repoID, &repo, nil, false, true)
	request(t, s, "app-a", &a, &repoID, &repo, nil, false, true)
	for _, app := range []string{"app-b", "app-a"} {
		deploy(t, s, dep{app: app, status: "ACTIVE", envID: &b})
		deploy(t, s, dep{app: app, status: "ACTIVE", envID: &a})
	}
	deploy(t, s, dep{app: "app-a", status: "ACTIVE"})
	got := active(t, s, repo)
	var order []string
	for _, x := range got.Applications {
		en := "<nil>"
		if x.EnvironmentName != nil {
			en = *x.EnvironmentName
		}
		order = append(order, x.ApplicationName+"/"+en)
	}
	want := []string{"app-a/<nil>", "app-a/aa-env", "app-a/zz-env", "app-b/aa-env", "app-b/zz-env"}
	if len(order) != len(want) {
		t.Fatalf("order = %v", order)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("order = %v, want %v", order, want)
		}
	}
}

func TestARepositoryDeployingUnderAnotherApplicationNameIsResolvedViaOwedReleaseAndRequests(t *testing.T) {
	s := newReads(t)
	e := env(t, s, "act-override")
	repoID := ids.New().String()
	repoName := "custom-repo"
	request(t, s, "custom-app", &e, &repoID, &repoName, nil, false, true)
	owed(t, s, "custom-app", &repoID, &repoName)
	deploy(t, s, dep{app: "custom-app", status: "ACTIVE", envID: &e})

	got := active(t, s, repoName)
	if !got.Active || len(got.Applications) != 1 || got.Applications[0].ApplicationName != "custom-app" || *got.Applications[0].EnvironmentName != "act-override" {
		t.Fatalf("got %+v", got)
	}

	owedOnly := "owed-repo"
	owed(t, s, "owed-app", nil, &owedOnly)
	deploy(t, s, dep{app: "owed-app", status: "ACTIVE", envID: &e})
	got = active(t, s, owedOnly)
	if !got.Active || len(got.Applications) != 1 || got.Applications[0].ApplicationName != "owed-app" {
		t.Fatalf("a repository linked only through pd_owed_release: %+v", got)
	}
}

// inProject names the project of a request, by its id or its slug.
func inProject(t *testing.T, s *Service, requestID, project string) {
	t.Helper()
	if _, err := s.Pool.Exec(context.Background(), `UPDATE pd_deployment_request SET project_id = $2 WHERE id = $1`, requestID, project); err != nil {
		t.Fatal(err)
	}
}

// project records a project as its lifecycle event does.
func project(t *testing.T, s *Service, slug, id string, present bool) {
	t.Helper()
	if _, err := store.New(s.Pool).UpsertProject(context.Background(), store.UpsertProjectParams{
		Slug: slug, ProjectID: id, Present: present, EventID: ids.New().String(), OccurredAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
}

// activeIn asks for one project and answers the names of the active applications and pending requests.
func activeIn(t *testing.T, s *Service, repo, project string) string {
	t.Helper()
	got, err := s.GetRepositoryActiveDeployments(context.Background(), repo, &project)
	if err != nil {
		t.Fatal(err)
	}
	names := []string{}
	for _, a := range got.Applications {
		names = append(names, a.ApplicationName)
	}
	for _, p := range got.PendingRequests {
		names = append(names, "pending "+p.ApplicationName)
	}
	if got.Active != (len(names) > 0) {
		t.Fatalf("active = %v with %v", got.Active, names)
	}
	slices.Sort(names)
	return strings.Join(names, ", ")
}

const oneID, twoID = "01a2a4a0-0000-7000-8000-000000000001", "01a2a4a0-0000-7000-8000-000000000002"

// Two projects each have a repository of one name: the one of project one is deployed as first-app and
// has a release pending, the one of project two is decommissioned.
func namesakes(t *testing.T) (*Service, string) {
	t.Helper()
	s := newReads(t)
	project(t, s, "one", oneID, true)
	project(t, s, "two", twoID, true)
	e, name := env(t, s, "act-namesakes"), "namesake"
	first, second := ids.New().String(), ids.New().String()
	live := deploy(t, s, dep{app: "first-app", status: "ACTIVE", envID: &e})
	gone := deploy(t, s, dep{app: "second-app", status: "DECOMMISSIONED", envID: &e})
	inProject(t, s, request(t, s, "first-app", &e, &first, &name, &live, false, true), oneID)
	inProject(t, s, request(t, s, "first-app", &e, &first, &name, nil, false, false), "one") // stored by its slug
	inProject(t, s, request(t, s, "second-app", &e, &second, &name, &gone, false, true), twoID)
	return s, name
}

func TestAProjectTellsRepositoriesOfOneNameApart(t *testing.T) {
	s, name := namesakes(t)
	if got := activeIn(t, s, name, "one"); got != "first-app, pending first-app" {
		t.Fatalf("one: %s", got)
	}
	if got := activeIn(t, s, name, "two"); got != "" {
		t.Fatalf("two: %s", got)
	}
}

// As before qits-5104: a repository without any deployment looks deployed, and none is hidden.
func TestWithoutAProjectRepositoriesOfOneNameAreAnsweredAsOne(t *testing.T) {
	s, name := namesakes(t)
	got := active(t, s, name)
	if !got.Active || len(got.Applications) != 1 || got.Applications[0].ApplicationName != "first-app" || len(got.PendingRequests) != 1 {
		t.Fatalf("got %+v", got)
	}
}

func TestWhatNamesNoKnownProjectCountsForEveryProject(t *testing.T) {
	s, name := namesakes(t)
	e := env(t, s, "act-undetermined")
	project(t, s, "deleted", "p-deleted", false)
	repoID := ids.New().String()
	for app, named := range map[string]string{"old-app": "", "stranger-app": ids.New().String(), "deleted-app": "p-deleted"} {
		d := deploy(t, s, dep{app: app, status: "ACTIVE", envID: &e})
		id := request(t, s, app, &e, &repoID, &name, &d, false, true)
		if named != "" {
			inProject(t, s, id, named)
		}
	}
	request(t, s, "old-pending", &e, &repoID, &name, nil, false, false)
	// Deployed under the repository's own name, and no request tells of it.
	deploy(t, s, dep{app: name, status: "ACTIVE", envID: &e})
	if got := activeIn(t, s, name, "two"); got != "deleted-app, namesake, old-app, pending old-pending, stranger-app" {
		t.Fatalf("two: %s", got)
	}
}

func TestARedeployBelongsToTheProjectOfItsVersion(t *testing.T) {
	s, name := namesakes(t)
	e, repoID, version := env(t, s, "act-redeploy"), ids.New().String(), "2026.1220.100000"
	inProject(t, s, request(t, s, "again-app", &e, &repoID, &name, nil, false, true), oneID)
	deploy(t, s, dep{app: "again-app", status: "ACTIVE", envID: &e, version: &version})
	if got := activeIn(t, s, name, "two"); got != "" {
		t.Fatalf("two: %s", got)
	}
	if got := activeIn(t, s, name, "one"); got != "again-app, first-app, pending first-app" {
		t.Fatalf("one: %s", got)
	}
	// One request of the version that names no project is enough to count.
	request(t, s, "again-app", &e, &repoID, &name, nil, false, true)
	if got := activeIn(t, s, name, "two"); got != "again-app" {
		t.Fatalf("two: %s", got)
	}
}

func TestAnotherProjectsNewerAttemptDoesNotHideADeployment(t *testing.T) {
	s, name := namesakes(t)
	e, repoID := env(t, s, "act-attempt"), ids.New().String()
	for _, d := range []struct{ status, project string }{{"ACTIVE", twoID}, {"STARTING", oneID}} {
		id := deploy(t, s, dep{app: "shared-app", status: d.status, envID: &e})
		inProject(t, s, request(t, s, "shared-app", &e, &repoID, &name, &id, false, true), d.project)
	}
	if got := activeIn(t, s, name, "two"); got != "shared-app" {
		t.Fatalf("two: %s", got)
	}
}

func TestAProjectNotNamedByASlugIsABadRequest(t *testing.T) {
	s, name := namesakes(t)
	for _, named := range []string{"", " ", oneID} {
		_, err := s.GetRepositoryActiveDeployments(context.Background(), name, &named)
		wantStatus(t, err, http.StatusBadRequest)
	}
}

// qits-projects does not answer and no event told of the project: then everything counts.
// An error here would keep the repositories of a deleted project from ever being archived.
func TestAProjectThatIsNoneHidesNothing(t *testing.T) {
	s, name := namesakes(t)
	project(t, s, "deleted", "p-deleted", false)
	s.Projects.Slugs = &projectslugs.Slugs{Directory: listing{}}
	for _, named := range []string{"nobody", "deleted"} {
		if got := activeIn(t, s, name, named); got != "first-app, pending first-app" {
			t.Errorf("%s: %s", named, got)
		}
	}
}

func TestAProjectThatCannotBeLookedUpHidesNothing(t *testing.T) {
	s, name := namesakes(t)
	s.Projects.Slugs = &projectslugs.Slugs{Directory: listing{err: errors.New("down")}}
	if got := activeIn(t, s, name, "late"); got != "first-app, pending first-app" {
		t.Fatalf("late: %s", got)
	}
}

type listing struct{ err error }

func (l listing) ListProjects(context.Context) ([]peers.ProjectSummary, error) { return nil, l.err }

func TestAFailedReadOfTheProjectsSurfaces(t *testing.T) {
	s, name := namesakes(t)
	hideTable(t, s, "pd_project")
	for _, named := range []string{"one", "qits"} { // qits is known without the table, the requests' projects are not
		_, err := s.GetRepositoryActiveDeployments(context.Background(), name, &named)
		wantPlainError(t, err)
	}
}

func TestRepositoryActiveDatabaseErrorsSurface(t *testing.T) {
	ctx := context.Background()
	_, err := closedReads(t).GetRepositoryActiveDeployments(ctx, "repo", nil)
	wantPlainError(t, err)

	for _, table := range []string{"pd_owed_release", "pd_deployment_request", "pd_deployment"} {
		t.Run(table, func(t *testing.T) {
			s := newReads(t)
			hideTable(t, s, table)
			_, err := s.GetRepositoryActiveDeployments(ctx, "repo", nil)
			wantPlainError(t, err)
		})
	}
}
