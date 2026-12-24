package store

import (
	"context"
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

func TestKnownRepositoriesTakeTheNameOfTheRename(t *testing.T) {
	q, _ := setup(t)
	ctx := context.Background()
	const id = "018f0000-0000-7000-8000-0000000000aa"
	request := func(repoID, name string, project *string) {
		if _, err := q.InsertDeploymentRequest(ctx, InsertDeploymentRequestParams{
			ID: "names-" + repoID + name, ApplicationName: "app", Version: "1", QualityGate: "MET", CreatedAt: at(0),
			RepoID: &repoID, RepoName: &name, ProjectID: project,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := q.UpsertOwedRelease(ctx, UpsertOwedReleaseParams{
		ID: "names-owed", EventID: "names-owed", ApplicationName: "app", Version: "1", RepoID: ptr(id), RepoName: ptr("old"), AcceptedAt: at(0),
	}); err != nil {
		t.Fatal(err)
	}
	request(id, "old", ptr("alpha"))
	request("legacy", "", nil)
	if err := q.RenameOwedReleaseRepository(ctx, RenameOwedReleaseRepositoryParams{RepoID: ptr(id), RepoName: ptr("new")}); err != nil {
		t.Fatal(err)
	}
	known, err := q.Repositories(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if r := known[id]; r.Name != "new" || r.Project != "alpha" {
		t.Errorf("renamed: %+v", r)
	}
	if r := known["legacy"]; r.Name != "legacy" {
		t.Errorf("an id from before the ids is the name: %+v", r)
	}
}
