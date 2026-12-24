// Package projectslugs asks qits-projects for the slug of a project that no
// lifecycle event told of (internal/projects), by its UUID, or by a slug to
// learn whether there is such a project.
//
// Each project is asked for by itself. A slug never changes, so a known one
// stays. A project that there is none of is asked for again after RefreshFloor,
// so one created meanwhile is found; and after a failure nothing is asked for
// that long: an unreachable qits-projects costs one call a minute.
//
// It never fails: an unreachable qits-projects or a project it does not know
// answers "", and Lacks tells the two apart.
package projectslugs

import (
	"context"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

// RefreshFloor is how long an unknown project, or qits-projects after a failure, is not asked for.
const RefreshFloor = time.Minute

// Directory reads one project (peers.ProjectsClient): its slug, or "" when there is none.
type Directory interface {
	ProjectSlug(ctx context.Context, named string) (string, error)
}

// Slugs is the cached answers. The zero value with a Directory is ready.
type Slugs struct {
	Directory Directory
	Now       func() time.Time
	Log       *slog.Logger

	mu     sync.Mutex
	known  map[string]string    // project as asked for -> slug
	lacked map[string]time.Time // when qits-projects last had no such project
	failed time.Time            // when qits-projects last did not say
}

func (s *Slugs) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// recent reports whether at is less than RefreshFloor ago.
func (s *Slugs) recent(at time.Time) bool {
	return !at.IsZero() && s.now().Before(at.Add(RefreshFloor))
}

// SlugOf is the slug of the project named by its UUID or already by its slug, or "".
func (s *Slugs) SlugOf(ctx context.Context, project string) string {
	if s == nil || s.Directory == nil || strings.TrimSpace(project) == "" {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if slug := s.known[project]; slug != "" || s.recent(s.lacked[project]) || s.recent(s.failed) {
		return slug
	}
	slug, err := s.Directory.ProjectSlug(ctx, project)
	if err != nil {
		if ctx.Err() == nil { // else the caller left, which says nothing about qits-projects
			s.failed = s.now()
			log := s.Log
			if log == nil {
				log = slog.Default()
			}
			log.Warn("reading a project's slug failed", "project", project, "error", err)
		}
		return ""
	}
	// qits-projects finds a project by its display name too, which is no slug.
	if slug == "" || slug != project && !store.IsUUID(project) {
		if s.lacked == nil {
			s.lacked = map[string]time.Time{}
		}
		maps.DeleteFunc(s.lacked, func(_ string, at time.Time) bool { return !s.recent(at) })
		s.lacked[project] = s.now()
		return ""
	}
	if s.known == nil {
		s.known = map[string]string{}
	}
	s.known[project] = slug
	return slug
}

// Lacks reports whether qits-projects answered SlugOf within RefreshFloor that there is no such
// project. False when it was not asked or did not say: nothing is known then.
func (s *Slugs) Lacks(project string) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.recent(s.lacked[project])
}

// Reset forgets every answer.
func (s *Slugs) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.known, s.lacked, s.failed = nil, nil, time.Time{}
}
