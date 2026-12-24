package projectslugs

import (
	"context"
	"errors"
	"testing"
	"time"
)

const qitsID, newID = "8273c743-e0bb-4d93-90d4-391aa10d9151", "8273c743-e0bb-4d93-90d4-391aa10d9152"

var ctx = context.Background()

// scripted is qits-projects, which finds a project by its id, its slug or its name.
type scripted struct {
	slugs map[string]string
	reads int
	down  bool
}

func (d *scripted) ProjectSlug(_ context.Context, named string) (string, error) {
	d.reads++
	if d.down {
		return "", errors.New("qits-projects is down")
	}
	return d.slugs[named], nil
}

type fixture struct {
	dir   *scripted
	now   time.Time
	slugs *Slugs
}

func setUp() *fixture {
	f := &fixture{
		dir: &scripted{slugs: map[string]string{qitsID: "qits", "qits": "qits", "The Platform": "qits"}},
		now: time.Date(2026, 11, 30, 20, 0, 0, 0, time.UTC),
	}
	f.slugs = &Slugs{Directory: f.dir, Now: func() time.Time { return f.now }}
	return f
}

// wants asks for a project and compares the slug, whether it is known to be none, and the reads so far.
func (f *fixture) wants(t *testing.T, project, slug string, lacks bool, reads int) {
	t.Helper()
	if got := f.slugs.SlugOf(ctx, project); got != slug || f.slugs.Lacks(project) != lacks || f.dir.reads != reads {
		t.Fatalf("%q is %q, lacks %v, %d reads; want %q, %v, %d", project, got, f.slugs.Lacks(project), f.dir.reads, slug, lacks, reads)
	}
}

func TestAKnownProjectIsAskedForOnce(t *testing.T) {
	f := setUp()
	f.wants(t, qitsID, "qits", false, 1)
	f.now = f.now.Add(24 * time.Hour)
	f.dir.down = true
	f.wants(t, qitsID, "qits", false, 1)
}

func TestASlugIsItselfAndANameIsNoProject(t *testing.T) {
	f := setUp()
	f.wants(t, "qits", "qits", false, 1)
	f.wants(t, "The Platform", "", true, 2)
}

func TestNoProjectCostsNoRead(t *testing.T) {
	f := setUp()
	f.wants(t, "", "", false, 0)
	f.wants(t, " ", "", false, 0)
	var none *Slugs
	if none.SlugOf(ctx, "qits") != "" || none.Lacks("qits") || (&Slugs{}).SlugOf(ctx, "qits") != "" {
		t.Fatal("without qits-projects nothing is known")
	}
}

func TestAnUnknownProjectIsAskedForAgainAfterTheFloor(t *testing.T) {
	f := setUp()
	f.wants(t, newID, "", true, 1)
	f.dir.slugs[newID] = "fresh"
	f.wants(t, newID, "", true, 1)
	f.wants(t, qitsID, "qits", false, 2) // another one is asked for all the same
	f.now = f.now.Add(RefreshFloor)
	if f.slugs.Lacks(newID) {
		t.Fatal("an old answer says nothing about now")
	}
	f.wants(t, newID, "fresh", false, 3)
}

func TestAFailureIsNoAnswerAndPausesTheQuestions(t *testing.T) {
	f := setUp()
	f.dir.down = true
	f.wants(t, qitsID, "", false, 1)
	f.dir.down = false
	f.wants(t, qitsID, "", false, 1)
	f.wants(t, newID, "", false, 1)
	f.now = f.now.Add(RefreshFloor)
	f.wants(t, qitsID, "qits", false, 2)
}

func TestACallerThatLeftIsNoFailure(t *testing.T) {
	f := setUp()
	f.dir.down = true
	left, cancel := context.WithCancel(ctx)
	cancel()
	if got := f.slugs.SlugOf(left, qitsID); got != "" {
		t.Fatalf("slug %q", got)
	}
	f.dir.down = false
	f.wants(t, qitsID, "qits", false, 2)
}

func TestTheUnknownProjectsAreForgotten(t *testing.T) {
	f := setUp()
	f.slugs.SlugOf(ctx, "one")
	f.now = f.now.Add(RefreshFloor)
	f.slugs.SlugOf(ctx, "two")
	if len(f.slugs.lacked) != 1 {
		t.Fatalf("kept %v", f.slugs.lacked)
	}
}
