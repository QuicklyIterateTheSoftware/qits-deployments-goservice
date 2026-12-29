// Package feed is what GET /deployments/api/live tells (qits-5603): the names of a project's
// applications whose deployments or deployment requests changed. The read doors answer what they are
// now, so whoever hears a name reads again.
//
// Nothing that writes tells the feed. While a stream is open, a look every two seconds compares a print
// of the recent rows with the last one. So no write can be forgotten, a hold among them, which no event
// tells of, and a page also hears what the other process writes: two run during a deployment.
//
// It is for open pages. What another part or a person acts on later goes to qits-events.
package feed

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/live"
)

// KindDeployments is the frame with the names of the applications that changed.
const KindDeployments = "deployments"

const (
	// lookEvery is the time between two looks.
	lookEvery = 2 * time.Second
	// recent is how old a row may be that is over and still looked at.
	recent = 48 * time.Hour
)

// Feed tells the open streams.
type Feed struct {
	db  store.DBTX
	hub *live.Hub
	// slugOf asks qits-projects for the slug of a project that no event told of; "" when it has none.
	slugOf func(ctx context.Context, project string) string

	mu     sync.Mutex
	prints map[string]print // of the last look, by row; nil before the first
}

type print struct{ project, application, print string }

// New is a feed whose streams end with ctx, the service's own: no deployment waits for an open page.
func New(ctx context.Context, db store.DBTX, slugOf func(ctx context.Context, project string) string, log *slog.Logger) *Feed {
	return newFeed(ctx, db, slugOf, log, lookEvery)
}

func newFeed(ctx context.Context, db store.DBTX, slugOf func(context.Context, string) string, log *slog.Logger, every time.Duration) *Feed {
	f := &Feed{db: db, slugOf: slugOf}
	f.hub = live.NewHub(ctx, live.Options{Log: log, LookEvery: every,
		Look: func(ctx context.Context, _ time.Time) error { return f.look(ctx) }})
	return f
}

// Serve answers r with the stream of project, its slug or id, until the expiry of the caller's token.
// A project that no release brought here has a quiet stream, as its list of requests is empty. An
// error means that nothing is written yet.
func (f *Feed) Serve(w http.ResponseWriter, r *http.Request, project string, until time.Time) error {
	slugs, err := store.New(f.db).ProjectSlugs(r.Context())
	if err != nil {
		return err
	}
	of := f.slug(r.Context(), slugs, strings.TrimSpace(project))
	return f.hub.Serve(w, r, live.Subscription{
		Until: until,
		Sees:  func(l live.Frame) bool { return l.Kind == KindDeployments && l.Scope == of },
		// What changes from here on is told, so the look before ready counts, not the next one.
		State: func(ctx context.Context) ([]live.Frame, error) { return nil, f.look(ctx) },
	})
}

// slug is the one name of a project that is stored by its id or its slug.
func (f *Feed) slug(ctx context.Context, slugs map[string]string, project string) string {
	if slug := slugs[project]; slug != "" || project == "" {
		return slug
	}
	if slug := f.slugOf(ctx, project); slug != "" {
		return slug
	}
	return project
}

// look tells what changed since the last look.
func (f *Feed) look(ctx context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	q := store.New(f.db)
	rows, err := q.ListDeploymentPrints(ctx, time.Now().Add(-recent))
	if err != nil {
		return err
	}
	slugs, err := q.ProjectSlugs(ctx)
	if err != nil {
		return err
	}
	now := make(map[string]print, len(rows))
	for _, r := range rows {
		p := print{application: r.ApplicationName, print: r.Print}
		if r.ProjectID != nil {
			p.project = f.slug(ctx, slugs, *r.ProjectID)
		}
		now[r.ID] = p
	}
	if f.prints != nil {
		for id, p := range now {
			if f.prints[id] != p {
				f.hub.Touch(KindDeployments, p.project, p.application)
			}
		}
		for id, p := range f.prints {
			if _, there := now[id]; !there {
				f.hub.Touch(KindDeployments, p.project, p.application)
			}
		}
	}
	f.prints = now
	return nil
}
