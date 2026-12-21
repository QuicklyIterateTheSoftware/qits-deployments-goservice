package projectslugs

// Ported from Java ProjectSlugsTest (qits-2907, qits-3081): the listing read,
// its cache and its failure, over a scripted directory.

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
)

const qitsID = "8273c743-e0bb-4d93-90d4-391aa10d9151"

type scripted struct {
	listing []peers.ProjectSummary
	reads   int
	failure string
}

func (d *scripted) ListProjects(context.Context) ([]peers.ProjectSummary, error) {
	d.reads++
	if d.failure != "" {
		return nil, errors.New(d.failure)
	}
	return slices.Clone(d.listing), nil
}

type fixture struct {
	dir   *scripted
	now   time.Time
	slugs *Slugs
}

func setUp() *fixture {
	f := &fixture{
		dir: &scripted{listing: []peers.ProjectSummary{{ID: qitsID, Slug: "qits"}}},
		now: time.Date(2026, 11, 30, 20, 0, 0, 0, time.UTC),
	}
	f.slugs = &Slugs{Directory: f.dir, Now: func() time.Time { return f.now }}
	return f
}

var ctx = context.Background()

func TestAnIdIsNamedByItsSlugAndTheListingIsReadOnce(t *testing.T) {
	f := setUp()
	for range 2 {
		if got := f.slugs.SlugOf(ctx, qitsID); got != "qits" {
			t.Fatalf("slug %q", got)
		}
	}
	if f.dir.reads != 1 {
		t.Fatalf("reads %d", f.dir.reads)
	}
}

func TestASlugPassesThroughSoNothingChangesWhenReleasesNameSlugs(t *testing.T) {
	f := setUp()
	if got := f.slugs.SlugOf(ctx, "qits"); got != "qits" {
		t.Fatalf("slug %q", got)
	}
}

func TestNoProjectIsNoSlugAndCostsNoRead(t *testing.T) {
	f := setUp()
	if f.slugs.SlugOf(ctx, "") != "" || f.slugs.SlugOf(ctx, " ") != "" {
		t.Fatal("a blank project has no slug")
	}
	if f.dir.reads != 0 {
		t.Fatalf("reads %d", f.dir.reads)
	}
}

func TestAnUnknownProjectRereadsTheListingAtMostOncePerFloor(t *testing.T) {
	f := setUp()
	if f.slugs.SlugOf(ctx, "qits") != "qits" {
		t.Fatal("qits")
	}
	f.dir.listing = append(f.dir.listing, peers.ProjectSummary{ID: "p-new", Slug: "fresh"})

	// Within the floor the listing is not read again for a stranger.
	if got := f.slugs.SlugOf(ctx, "p-new"); got != "" {
		t.Fatalf("within the floor: %q", got)
	}
	if f.dir.reads != 1 {
		t.Fatalf("reads %d", f.dir.reads)
	}

	f.now = f.now.Add(RefreshFloor)
	if got := f.slugs.SlugOf(ctx, "p-new"); got != "fresh" {
		t.Fatalf("after the floor: %q", got)
	}
	if f.dir.reads != 2 {
		t.Fatalf("reads %d", f.dir.reads)
	}
}

func TestAnUnreachableDirectoryIsNoSlugRatherThanAFailure(t *testing.T) {
	f := setUp()
	f.dir.failure = "qits-projects is down"
	if got := f.slugs.SlugOf(ctx, qitsID); got != "" {
		t.Fatalf("slug %q", got)
	}

	f.dir.failure = ""
	f.now = f.now.Add(RefreshFloor)
	if got := f.slugs.SlugOf(ctx, qitsID); got != "qits" {
		t.Fatalf("slug %q", got)
	}
}

func TestEitherFormIsResolvedToTheProjectUuid(t *testing.T) {
	// qits-3081: what a deployment request stores, whichever form the release named.
	f := setUp()
	if got := f.slugs.IDOf(ctx, "qits"); got != qitsID {
		t.Fatalf("by slug %q", got)
	}
	if got := f.slugs.IDOf(ctx, qitsID); got != qitsID {
		t.Fatalf("by id %q", got)
	}
	if f.dir.reads != 1 {
		t.Fatalf("reads %d", f.dir.reads)
	}
}

func TestAnUnknownOrUnreadableProjectHasNoUuid(t *testing.T) {
	f := setUp()
	if f.slugs.IDOf(ctx, "") != "" || f.slugs.IDOf(ctx, "stranger") != "" {
		t.Fatal("no uuid expected")
	}
	f.dir.failure = "qits-projects is down"
	f.slugs.Reset()
	if got := f.slugs.IDOf(ctx, "qits"); got != "" {
		t.Fatalf("uuid %q", got)
	}
}

func TestTheFormsOfAProjectAreItsValueUuidAndSlug(t *testing.T) {
	f := setUp()
	sorted := func(v []string) []string { v = slices.Clone(v); slices.Sort(v); return v }
	if got := sorted(f.slugs.FormsOf(ctx, qitsID)); !slices.Equal(got, []string{qitsID, "qits"}) {
		t.Fatalf("by id %v", got)
	}
	if got := sorted(f.slugs.FormsOf(ctx, "qits")); !slices.Equal(got, []string{qitsID, "qits"}) {
		t.Fatalf("by slug %v", got)
	}
	if got := f.slugs.FormsOf(ctx, "stranger"); !slices.Equal(got, []string{"stranger"}) {
		t.Fatalf("stranger %v", got)
	}
	if got := f.slugs.FormsOf(ctx, " "); len(got) != 0 {
		t.Fatalf("blank %v", got)
	}
}

func TestCanonicalIsTheUuidOrTheValueAsGiven(t *testing.T) {
	f := setUp()
	if got := f.slugs.Canonical(ctx, "qits"); got != qitsID {
		t.Fatalf("slug %q", got)
	}
	if got := f.slugs.Canonical(ctx, "stranger"); got != "stranger" {
		t.Fatalf("stranger %q", got)
	}
	var none *Slugs
	if got := none.Canonical(ctx, "qits"); got != "qits" {
		t.Fatalf("nil %q", got)
	}
}
