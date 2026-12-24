package reads

import (
	"context"
	"net/http"
	"testing"
	"time"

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
	got, err := s.GetRepositoryActiveDeployments(context.Background(), repo)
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
	_, err := newReads(t).GetRepositoryActiveDeployments(context.Background(), "  ")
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

// A known fault: the answer has no project, so repositories of one name count as one. It errs on the
// side of "active": it never hides a deployment, but a repository without any looks deployed.
func TestRepositoriesOfOneNameInTwoProjectsAreAnsweredAsOne(t *testing.T) {
	s := newReads(t)
	e := env(t, s, "act-namesakes")
	name := "namesake"
	first, second := ids.New().String(), ids.New().String()
	live := request(t, s, "first-app", &e, &first, &name, nil, false, true)
	idle := request(t, s, "second-app", &e, &second, &name, nil, false, true)
	for id, project := range map[string]string{live: "one", idle: "two"} {
		if _, err := s.Pool.Exec(context.Background(), `UPDATE pd_deployment_request SET project_id = $2 WHERE id = $1`, id, project); err != nil {
			t.Fatal(err)
		}
	}
	deploy(t, s, dep{app: "first-app", status: "ACTIVE", envID: &e})
	deploy(t, s, dep{app: "second-app", status: "DECOMMISSIONED", envID: &e})
	got := active(t, s, name)
	if !got.Active || len(got.Applications) != 1 || got.Applications[0].ApplicationName != "first-app" {
		t.Fatalf("got %+v", got)
	}
}

func TestRepositoryActiveDatabaseErrorsSurface(t *testing.T) {
	ctx := context.Background()
	_, err := closedReads(t).GetRepositoryActiveDeployments(ctx, "repo")
	wantPlainError(t, err)

	for _, table := range []string{"pd_owed_release", "pd_deployment_request", "pd_deployment"} {
		t.Run(table, func(t *testing.T) {
			s := newReads(t)
			hideTable(t, s, table)
			_, err := s.GetRepositoryActiveDeployments(ctx, "repo")
			wantPlainError(t, err)
		})
	}
}
