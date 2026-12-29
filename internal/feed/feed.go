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
	"cmp"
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
	// askFor is how long qits-projects is waited for. A later answer counts from the next look on.
	askFor = 2 * time.Second
	// askAgain is the time after which a project without a slug is asked for again.
	askAgain = time.Minute
)

// Feed tells the open streams.
type Feed struct {
	db  store.DBTX
	hub *live.Hub
	// slugOf asks qits-projects for the slug of a project that no event told of; "" when it has none.
	slugOf func(ctx context.Context, project string) string

	// mu is never held while somebody is asked, or every page would wait for the answer.
	mu     sync.Mutex
	prints map[string]print // of the newest look, by row; nil before the first
	begun  int              // the looks so far
	stored int              // the look that prints is of
	asked  map[string]asked // by project as it is stored
}

// asked is what slugOf said of a project, "" while it said nothing, and when it was asked.
type asked struct {
	slug string
	at   time.Time
}

type print struct{ project, application, print string }

// New is a feed whose streams end with ctx, the service's own: no deployment waits for an open page.
func New(ctx context.Context, db store.DBTX, slugOf func(ctx context.Context, project string) string, log *slog.Logger) *Feed {
	return newFeed(ctx, db, slugOf, log, lookEvery)
}

func newFeed(ctx context.Context, db store.DBTX, slugOf func(context.Context, string) string, log *slog.Logger, every time.Duration) *Feed {
	f := &Feed{db: db, slugOf: slugOf, asked: map[string]asked{}}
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
	project = strings.TrimSpace(project)
	f.ask(r.Context(), slugs, project)
	f.mu.Lock()
	of := f.slug(slugs, project)
	f.mu.Unlock()
	return f.hub.Serve(w, r, live.Subscription{
		Until: until,
		Sees:  func(l live.Frame) bool { return l.Kind == KindDeployments && l.Scope == of },
		// What changes from here on is told, so the look before ready counts, not the next one.
		State: func(ctx context.Context) ([]live.Frame, error) { return nil, f.look(ctx) },
	})
}

// slug is the one name of a project that is stored by its id or its slug, as far as it is known. f.mu is held.
func (f *Feed) slug(slugs map[string]string, project string) string {
	return cmp.Or(slugs[project], f.asked[project].slug, project)
}

// ask asks for the slugs of the projects that are not known, all at once and for at most askFor. Each is
// asked for by one look, and what is said later is kept too.
func (f *Feed) ask(ctx context.Context, slugs map[string]string, projects ...string) {
	now := time.Now()
	var unknown []string
	f.mu.Lock()
	for _, p := range projects {
		a := f.asked[p]
		if p != "" && slugs[p] == "" && a.slug == "" && now.Sub(a.at) >= askAgain {
			f.asked[p] = asked{at: now}
			unknown = append(unknown, p)
		}
	}
	f.mu.Unlock()
	if len(unknown) == 0 {
		return
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for _, p := range unknown {
			if slug := f.slugOf(context.WithoutCancel(ctx), p); slug != "" {
				f.mu.Lock()
				f.asked[p] = asked{slug: slug, at: now}
				f.mu.Unlock()
			}
		}
	}()
	late := time.NewTimer(askFor)
	defer late.Stop()
	select {
	case <-done:
	case <-late.C:
	case <-ctx.Done():
	}
}

// look tells what changed since the last look.
func (f *Feed) look(ctx context.Context) error {
	f.mu.Lock()
	f.begun++
	this := f.begun
	f.mu.Unlock()
	q := store.New(f.db)
	rows, err := q.ListDeploymentPrints(ctx, time.Now().Add(-recent))
	if err != nil {
		return err
	}
	slugs, err := q.ProjectSlugs(ctx)
	if err != nil {
		return err
	}
	var projects []string
	for _, r := range rows {
		if r.ProjectID != nil {
			projects = append(projects, *r.ProjectID)
		}
	}
	f.ask(ctx, slugs, projects...)

	f.mu.Lock()
	defer f.mu.Unlock()
	if this < f.stored { // one that read later was faster, and told what this one saw
		return nil
	}
	now := make(map[string]print, len(rows))
	for _, r := range rows {
		p := print{application: r.ApplicationName, print: r.Print}
		if r.ProjectID != nil {
			p.project = f.slug(slugs, *r.ProjectID)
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
	f.prints, f.stored = now, this
	return nil
}
