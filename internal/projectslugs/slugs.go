// Package projectslugs turns a project named by its UUID or by its slug into
// either form, from qits-projects' project listing (Java ProjectSlugs,
// qits-2907, qits-3081).
//
// The listing is read once and kept. A value it does not know triggers one
// re-read, at most every RefreshFloor, so a project created after the last read
// is found and a stranger does not cost a call per lookup. The floor holds after
// a failed read too: an unreachable qits-projects costs one call a minute.
//
// It never fails and never blocks on qits-projects: an unreachable directory or
// a project it does not know answers "", and the caller keeps the value as it
// came (pass-through).
package projectslugs

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
)

// RefreshFloor is the least time between two listing reads caused by an unknown project.
const RefreshFloor = time.Minute

// Directory lists the platform's projects (peers.ProjectsClient).
type Directory interface {
	ListProjects(ctx context.Context) ([]peers.ProjectSummary, error)
}

type listing struct {
	slugs map[string]string // project id and slug -> slug
	ids   map[string]string // project id and slug -> project id
}

// Slugs is the cached project listing. The zero value with a Directory is ready.
type Slugs struct {
	Directory Directory
	Now       func() time.Time
	Log       *slog.Logger

	mu       sync.Mutex
	known    *listing
	lastRead time.Time
	answered bool // the last read succeeded
}

func (s *Slugs) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// SlugOf is the slug of the project named by an id or already a slug, or "".
func (s *Slugs) SlugOf(ctx context.Context, project string) string {
	if l := s.lookup(ctx, project); l != nil {
		return l.slugs[project]
	}
	return ""
}

// IDOf is the UUID of the project named by its id or its slug, or "" when the
// listing does not know it or cannot be read. What a deployment request stores.
func (s *Slugs) IDOf(ctx context.Context, project string) string {
	if l := s.lookup(ctx, project); l != nil {
		return l.ids[project]
	}
	return ""
}

// FormsOf is every value a row may carry for the project named: the value
// itself, and its UUID and slug where the listing knows them. Empty only for a
// blank value.
func (s *Slugs) FormsOf(ctx context.Context, project string) []string {
	if strings.TrimSpace(project) == "" {
		return nil
	}
	forms := []string{project}
	add := func(v string) {
		if v == "" {
			return
		}
		for _, f := range forms {
			if f == v {
				return
			}
		}
		forms = append(forms, v)
	}
	add(s.IDOf(ctx, project))
	add(s.SlugOf(ctx, project))
	return forms
}

// Canonical is the project's UUID when the listing knows it, else the value as given.
func (s *Slugs) Canonical(ctx context.Context, project string) string {
	if s == nil {
		return project
	}
	if id := s.IDOf(ctx, project); id != "" {
		return id
	}
	return project
}

// Lacks reports whether the listing, as it was last read, does not have the project. False when that
// read failed or there was none: nothing is known then.
func (s *Slugs) Lacks(project string) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.answered || s.known == nil {
		return false
	}
	_, ok := s.known.slugs[project]
	return !ok
}

// Reset forgets the listing.
func (s *Slugs) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.known = nil
	s.lastRead = time.Time{}
	s.answered = false
}

func (s *Slugs) lookup(ctx context.Context, project string) *listing {
	if s == nil || strings.TrimSpace(project) == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.known != nil {
		if _, ok := s.known.slugs[project]; ok {
			return s.known
		}
	}
	now := s.now()
	if !s.lastRead.IsZero() && now.Before(s.lastRead.Add(RefreshFloor)) {
		return s.known
	}
	s.lastRead = now
	if s.Directory == nil {
		return s.known
	}
	projects, err := s.Directory.ListProjects(ctx)
	s.answered = err == nil
	if err != nil {
		log := s.Log
		if log == nil {
			log = slog.Default()
		}
		log.Warn("reading the project listing for project slugs failed", "error", err)
		return s.known
	}
	fresh := &listing{slugs: map[string]string{}, ids: map[string]string{}}
	for _, p := range projects {
		if strings.TrimSpace(p.Slug) == "" {
			continue
		}
		fresh.slugs[p.Slug] = p.Slug
		if strings.TrimSpace(p.ID) != "" {
			fresh.slugs[p.ID] = p.Slug
			fresh.ids[p.ID] = p.ID
			fresh.ids[p.Slug] = p.ID
		}
	}
	s.known = fresh
	return s.known
}
