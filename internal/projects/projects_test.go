package projects

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/projectslugs"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-eventstream-golib"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

// directory is qits-projects: the slug of each project by its id and its slug. Nil does not answer.
type directory map[string]string

func (d directory) ProjectSlug(_ context.Context, named string) (string, error) {
	if d == nil {
		return "", errors.New("qits-projects is down")
	}
	return d[named], nil
}

func openPool(t *testing.T) *db.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.Open(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := db.Migrate(context.Background(), pool, migrations.FS, db.MigrateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(), "TRUNCATE pd_project"); err != nil {
		t.Fatal(err)
	}
	return pool
}

func TestAProjectIsKnownFromItsEvents(t *testing.T) {
	const lateID, oldQitsID = "00000000-0000-4000-8000-0000000000e1", "00000000-0000-4000-8000-0000000000e2"
	pool := openPool(t)
	at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	l := Listener(pool, slog.New(slog.NewTextHandler(io.Discard, nil)))
	for _, f := range []eventstream.Frame{
		// An event of the time before the field existed: the project has environments.
		{ID: "e1", Name: "ProjectCreated", OccurredAt: at, Payload: `{"projectId":"p-acme","slug":"acme"}`},
		{ID: "e3", Name: "ProjectChanged", OccurredAt: at.Add(2 * time.Hour), Payload: `{"projectId":"p-nodes","slug":"nodes","supportsEnvironments":false}`},
		{ID: "e2", Name: "ProjectCreated", OccurredAt: at.Add(time.Hour), Payload: `{"projectId":"p-nodes","slug":"nodes","supportsEnvironments":true}`}, // stored late
		{ID: "e4", Name: "ProjectCreated", OccurredAt: at, Payload: `{"projectId":"p-gone","slug":"gone","supportsEnvironments":true}`},
		{ID: "e5", Name: "ProjectDeleted", OccurredAt: at.Add(time.Hour), Payload: `{"projectId":"p-gone","slug":"gone"}`},
		// The bootstrap creates the platform's project before its project.yml states anything.
		{ID: "e6", Name: "ProjectCreated", OccurredAt: at, Payload: `{"projectId":"p-qits","slug":"qits","supportsEnvironments":true}`},
		{ID: "e7", Name: "ProjectCreated", OccurredAt: at, Payload: `not json`},
		{ID: "e8", Name: "ProjectCreated", OccurredAt: at, Payload: `{"projectId":"p-dots","slug":"a.b"}`},
	} {
		if err := l.Handle(context.Background(), nil, f); err != nil {
			t.Fatalf("%s: %v", f.ID, err)
		}
	}
	d := &Directory{Pool: pool, Slugs: &projectslugs.Slugs{
		Directory: directory{lateID: "late", "late": "late", oldQitsID: "qits"},
	}}
	for named, want := range map[string]domain.Project{
		"p-acme": {Slug: "acme", Environments: true}, "acme": {Slug: "acme", Environments: true},
		"p-nodes": {Slug: "nodes"}, "nodes": {Slug: "nodes"},
		"qits": {Slug: "qits"}, "p-qits": {Slug: "qits"}, oldQitsID: {Slug: "qits"},
	} {
		if got, err := d.Resolve(context.Background(), named); err != nil || got != want {
			t.Errorf("Resolve(%q) = %+v, %v, want %+v", named, got, err, want)
		}
	}
	for named, why := range map[string]string{
		"": "names no project", "gone": "gone was deleted", "p-gone": "gone was deleted",
		"a.b": "no project a.b is known", lateID: "no event of the project late was read yet",
	} {
		if _, err := d.Resolve(context.Background(), named); !errors.Is(err, ErrUndetermined) || !strings.Contains(err.Error(), why) {
			t.Errorf("Resolve(%q) = %v, want %q", named, err, why)
		}
	}
}

func TestThePlatformsProjectNeedsNoAnswerOfAnybody(t *testing.T) {
	d := &Directory{Pool: openPool(t), Slugs: &projectslugs.Slugs{Directory: directory(nil), Log: slog.New(slog.NewTextHandler(io.Discard, nil))}}
	if got, err := d.Resolve(context.Background(), "qits"); err != nil || got != (domain.Project{Slug: "qits"}) {
		t.Fatalf("%+v, %v", got, err)
	}
}

func TestAFailedReadIsNotAnUnknownProject(t *testing.T) {
	pool := openPool(t)
	pool.Close()
	d := &Directory{Pool: pool}
	if _, err := d.Resolve(context.Background(), "acme"); err == nil || errors.Is(err, ErrUndetermined) {
		t.Fatalf("Resolve: %v", err)
	}
	if _, err := d.OfApplication(context.Background(), "a", "e"); err == nil || errors.Is(err, ErrUndetermined) {
		t.Fatalf("OfApplication: %v", err)
	}
	if _, err := d.OfPlaces(context.Background()); err == nil {
		t.Fatal("OfPlaces: no error")
	}
}

func TestTheSlugOfAnIDIsGivenOnlyForAProjectThatIsKnown(t *testing.T) {
	const acme, gone, renamed, unknown = "00000000-0000-4000-8000-00000000000a", "00000000-0000-4000-8000-00000000000b", "00000000-0000-4000-8000-00000000000c", "00000000-0000-4000-8000-00000000000d"
	pool := openPool(t)
	at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	for i, f := range []eventstream.Frame{
		{Name: "ProjectCreated", Payload: `{"projectId":"` + acme + `","slug":"acme"}`},
		{Name: "ProjectCreated", Payload: `{"projectId":"` + gone + `","slug":"gone"}`},
		{Name: "ProjectDeleted", Payload: `{"projectId":"` + gone + `","slug":"gone"}`},
		{Name: "ProjectCreated", Payload: `{"projectId":"` + renamed + `","slug":"before"}`},
		{Name: "ProjectChanged", Payload: `{"projectId":"` + renamed + `","slug":"now"}`},
	} {
		f.ID, f.OccurredAt = "s"+string(rune('0'+i)), at.Add(time.Duration(i)*time.Hour)
		if err := Listener(pool, quiet).Handle(context.Background(), nil, f); err != nil {
			t.Fatal(err)
		}
	}
	d := &Directory{Pool: pool, Slugs: &projectslugs.Slugs{Directory: directory(nil), Log: quiet}}
	for named, want := range map[string]string{acme: "acme", renamed: "now", gone: "", unknown: "", "acme": "", "": ""} {
		if got := d.SlugOf(context.Background(), named); got != want {
			t.Errorf("SlugOf(%q) = %q, want %q", named, got, want)
		}
	}
	pool.Close()
	if got := d.SlugOf(context.Background(), acme); got != "" {
		t.Errorf("SlugOf without a database = %q", got)
	}
}

func TestTheStoredFormIsTheIDThatTheEventsGave(t *testing.T) {
	pool := openPool(t)
	at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	for i, f := range []eventstream.Frame{
		{Name: "ProjectCreated", Payload: `{"projectId":"p-acme","slug":"acme"}`},
		{Name: "ProjectCreated", Payload: `{"slug":"bare"}`},
		{Name: "ProjectCreated", Payload: `{"projectId":"p-gone","slug":"gone"}`},
		{Name: "ProjectDeleted", Payload: `{"projectId":"p-gone","slug":"gone"}`},
	} {
		f.ID, f.OccurredAt = "f"+string(rune('0'+i)), at.Add(time.Duration(i)*time.Hour)
		if err := Listener(pool, quiet).Handle(context.Background(), nil, f); err != nil {
			t.Fatal(err)
		}
	}
	d := &Directory{Pool: pool}
	// A deleted project may have been made again with another id.
	for named, want := range map[string]string{
		"acme": "p-acme", " acme ": "p-acme", "p-acme": "p-acme", "bare": "bare", "gone": "gone", "p-gone": "p-gone", "stranger": "stranger", "": "",
	} {
		if got := d.StoredForm(context.Background(), named); got != want {
			t.Errorf("StoredForm(%q) = %q, want %q", named, got, want)
		}
	}
	pool.Close()
	if got := d.StoredForm(context.Background(), "acme"); got != "acme" {
		t.Errorf("StoredForm without a database = %q", got)
	}
}
