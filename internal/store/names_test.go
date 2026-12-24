package store

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"testing"
)

func TestARepositoryHasItsPresentName(t *testing.T) {
	const renamed, manual, nameless = "018f0000-0000-7000-8000-000000000001", "018f0000-0000-7000-8000-000000000002", "018f0000-0000-7000-8000-000000000003"
	known := Repositories{
		renamed:  {ID: renamed, Name: "new", Project: "alpha"},
		nameless: {ID: nameless},
	}
	for _, c := range []struct {
		id, stored *string
		name       string
		project    string
	}{
		{ptr(renamed), ptr("old"), "new", "alpha"},
		{ptr(renamed), nil, "new", "alpha"},
		{ptr(manual), ptr("stored"), "stored", ""},
		{ptr(nameless), nil, "", ""},
		{nil, ptr("stored"), "stored", ""},
		{nil, nil, "", ""},
	} {
		got := known.NameOf(c.id, c.stored)
		if (got == nil) != (c.name == "") || got != nil && *got != c.name {
			t.Errorf("%+v: %v", c, got)
		}
		if got := known.ProjectOf(c.id, nil); got != c.project {
			t.Errorf("%+v: project %q", c, got)
		}
	}
	if got := known.ProjectOf(ptr(renamed), ptr("own")); got != "own" {
		t.Errorf("the stored project wins: %q", got)
	}
}

func TestRepositoriesAreReadByTheirIDsAndNames(t *testing.T) {
	q, pool := setup(t)
	ctx := context.Background()
	id := func(n int) string { return fmt.Sprintf("018f0000-0000-7000-8000-%012d", n) }
	optional := func(s string) *string {
		if s == "" {
			return nil
		}
		return &s
	}
	requested := func(repoID, name, project string) {
		if _, err := q.InsertDeploymentRequest(ctx, InsertDeploymentRequestParams{
			ID: newID(), ApplicationName: "app", Version: "1", QualityGate: "MET", CreatedAt: at(0),
			RepoID: &repoID, RepoName: &name, ProjectID: optional(project),
		}); err != nil {
			t.Fatal(err)
		}
	}
	owed := func(repoID, name, project string) {
		if _, err := q.UpsertOwedRelease(ctx, UpsertOwedReleaseParams{
			ID: newID(), EventID: newID(), ApplicationName: "app", Version: "1", AcceptedAt: at(0),
			RepoID: &repoID, RepoName: &name, ProjectID: optional(project),
		}); err != nil {
			t.Fatal(err)
		}
	}
	renamed, moved, twinA, twinB, onlyOwed, nameless, unknown := id(1), id(2), id(3), id(4), id(5), id(6), id(7)
	owed(renamed, "old", "")
	requested(renamed, "old", "alpha")
	requested(renamed, "", "") // a newer one that says nothing hides nothing
	if rows, err := q.ReplaceRepositoryName(ctx, ReplaceRepositoryNameParams{RepoID: renamed, Was: "old", Name: "new"}); err != nil || rows != 2 {
		t.Fatal(rows, err)
	}
	requested(renamed, "old", "alpha") // written with the name its release had
	requested(moved, "moved", "alpha")
	requested(moved, "moved", "beta")
	requested(twinA, "twin", "alpha")
	requested(twinB, "twin", "beta")
	owed(onlyOwed, "waiting", "beta")
	requested(nameless, "", "alpha")
	requested("legacy", "", "")
	requested("", "manual", "")

	want := map[string][2]string{
		renamed: {"new", "alpha"}, moved: {"moved", "beta"}, twinA: {"twin", "alpha"}, twinB: {"twin", "beta"},
		onlyOwed: {"waiting", "beta"}, nameless: {"", "alpha"}, "legacy": {"legacy", ""},
	}
	asked := []*string{nil, ptr(""), &renamed, &unknown, ptr("nobody")}
	for repoID := range want {
		asked = append(asked, &repoID)
	}
	known, err := q.Repositories(ctx, asked...)
	if err != nil || len(known) != len(want) {
		t.Fatalf("%d repositories of %d: %v", len(known), len(want), err)
	}
	for repoID, w := range want {
		if r := known[repoID]; r.ID != repoID || r.Name != w[0] || r.Project != w[1] {
			t.Errorf("%s: %+v, want %v", repoID, r, w)
		}
	}

	for name, w := range map[string][]string{
		"new": {renamed}, "old": nil, "twin": {twinA, twinB}, "waiting": {onlyOwed}, "legacy": {"legacy"}, "manual": nil, "nobody": nil,
	} {
		named, err := q.RepositoriesNamed(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		if got := slices.Sorted(maps.Keys(named)); !slices.Equal(got, w) {
			t.Errorf("named %s: %v, want %v", name, got, w)
		}
	}
	for project, w := range map[string]bool{"alpha": true, "beta": true, "gamma": false} {
		if got, err := q.IsProjectOfReleases(ctx, project); err != nil || got != w {
			t.Errorf("project %s: %v, %v", project, got, err)
		}
	}

	pool.Close() // so a read would fail
	if none, err := q.Repositories(ctx, nil, ptr("")); err != nil || len(none) != 0 {
		t.Errorf("no repository asks nothing: %v, %v", none, err)
	}
	if _, err := q.Repositories(ctx, &renamed); err == nil {
		t.Error("the closed pool answered")
	}
	if _, err := q.RepositoriesNamed(ctx, "new"); err == nil {
		t.Error("the closed pool answered")
	}
}
