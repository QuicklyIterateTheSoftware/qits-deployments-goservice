package topology

import (
	"context"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// An application is often not named like its repository, so its row names the repository too.
func TestAnApplicationNamesTheRepositoryItWasLastDeployedFrom(t *testing.T) {
	s, _, _ := newService(t)
	ctx, q := context.Background(), store.New(s.Pool)
	if _, err := s.Pool.Exec(ctx, "TRUNCATE pd_deployment, pd_deployment_request, pd_owed_release, pd_project"); err != nil {
		t.Fatal(err)
	}
	dev, live := mustCreate(t, s, CreateEnvironmentRequest{Name: "repo-dev"}), mustCreate(t, s, CreateEnvironmentRequest{Name: "repo-live"})
	project, repo, renamed := ids.New().String(), ids.New().String(), ids.New().String()
	for slug, id := range map[string]string{"alpha": project, "gone": "gone-id"} {
		if _, err := q.UpsertProject(ctx, store.UpsertProjectParams{Slug: slug, ProjectID: id, Present: slug != "gone", EventID: ids.New().String(), OccurredAt: time.Now().UTC()}); err != nil {
			t.Fatal(err)
		}
	}
	deployed := func(env, app, status, repoID, repoName, projectID string) {
		dep, version := ids.New().String(), "1"
		environment := &env
		if env == "" {
			environment = nil
		}
		if _, err := q.InsertDeployment(ctx, store.InsertDeploymentParams{ID: dep, ApplicationName: app, EnvironmentID: environment, Status: status, CreatedAt: time.Now().UTC(), Version: &version}); err != nil {
			t.Fatal(err)
		}
		if _, err := q.InsertDeploymentRequest(ctx, store.InsertDeploymentRequestParams{
			ID: ids.New().String(), ApplicationName: app, Version: version, EnvironmentID: environment, DeploymentID: &dep,
			RepoID: &repoID, RepoName: &repoName, ProjectID: &projectID, QualityGate: "MET", CreatedAt: time.Now().UTC(),
		}); err != nil {
			t.Fatal(err)
		}
	}
	deployed(dev.ID, "repo-ci", "SUPERSEDED", ids.New().String(), "earlier", project)
	deployed(dev.ID, "repo-ci", "ACTIVE", repo, "ci-service", project)
	deployed(dev.ID, "repo-ci", "FAILED", ids.New().String(), "stranger", project) // a refused release
	deployed(live.ID, "repo-ci", "ACTIVE", renamed, "before", "alpha")
	deployed(dev.ID, "repo-retired", "DECOMMISSIONED", "retired-service", "", "gone-id")
	deployed(dev.ID, "repo-new", "FAILED", repo, "ci-service", project)
	deployed("", "repo-platform", "GONE", repo, "ci-service", project) // from when an application could be on no environment
	deployed(dev.ID, "repo-platform", "ACTIVE", ids.New().String(), "elsewhere", project)
	if _, err := q.UpsertOwedRelease(ctx, store.UpsertOwedReleaseParams{
		ID: ids.New().String(), EventID: ids.New().String(), ApplicationName: "repo-ci", Version: "1", RepoID: &renamed, RepoName: ptr("after"), AcceptedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	for app, envs := range map[string][]string{"repo-ci": {dev.ID, live.ID}, "repo-retired": {dev.ID}, "repo-new": {dev.ID}, "repo-nowhere": nil, "repo-platform": nil} {
		if _, _, err := s.UpsertService(ctx, app, UpsertServiceRequest{EnvironmentIds: envs}); err != nil {
			t.Fatal(err)
		}
	}

	shown := func(app ApplicationDTO) string {
		text := func(v *string) string {
			if v == nil {
				return "-"
			}
			return *v
		}
		return text(app.RepositoryName) + " " + text(app.ProjectSlug)
	}
	want := map[string]string{
		dev.ID + ":repo-ci":      "ci-service alpha",
		live.ID + ":repo-ci":     "after alpha",
		dev.ID + ":repo-retired": "retired-service gone",
		dev.ID + ":repo-new":     "- -",
		":repo-nowhere":          "- -",
		":repo-platform":         "ci-service alpha",
	}
	apps, err := s.AllApplications(ctx)
	if err != nil {
		t.Fatal(err)
	}
	seen := 0
	for _, app := range apps {
		if w, ok := want[app.ID]; ok {
			seen++
			if got := shown(app); got != w || app.RepoID != app.Name {
				t.Errorf("%s: %s, want %s; repoId %s", app.ID, got, w, app.RepoID)
			}
		}
	}
	if seen != len(want) {
		t.Errorf("%d of %d applications listed", seen, len(want))
	}
	one, err := s.GetEnvironment(ctx, live.ID)
	if err != nil || len(one.Applications) != 1 || shown(one.Applications[0]) != "after alpha" {
		t.Errorf("one environment: %+v, %v", one, err)
	}

	hideTable(t, s.Pool, "pd_owed_release")
	if _, err := s.AllApplications(ctx); err == nil {
		t.Error("a list without its repositories is no answer")
	}
	changed, err := s.UpdateEnvironment(ctx, live.ID, UpdateEnvironmentRequest{})
	if err != nil || len(changed.Applications) != 1 || changed.Applications[0].RepositoryName != nil {
		t.Errorf("a change that was made is answered without them: %+v, %v", changed, err)
	}
}
