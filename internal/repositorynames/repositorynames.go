// Package repositorynames keeps the stored repository names those of the git host (qits-5162): on the
// deployment requests, by whose name a rollback, a redeploy and an approval read the release's files,
// and on the owed releases.
//
// Rows are found by the repository's id alone, never by a name: another repository may have the old
// name by now. What was written as text or sent, and what a decommission purged, keeps the name of its
// time.
package repositorynames

import (
	"cmp"
	"context"
	"log/slog"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

// CompareEvery is how often every stored name is compared with the git host's.
const CompareEvery = 5 * time.Minute

// Service corrects the stored names.
type Service struct {
	Pool    *db.Pool
	GitHost *peers.GitHostClient
	Log     *slog.Logger
}

// Run compares the names now and then every interval, until ctx ends. That corrects a rename from
// before this service followed them, one whose event was missed, and an old name that a release from
// before the rename or an older replica wrote.
func (s *Service) Run(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if err := s.Compare(ctx); err != nil && ctx.Err() == nil {
			s.Log.Warn("the stored repository names could not be compared with the githost's; they are compared again later", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Compare corrects every stored name that is not the git host's, with one read per project. The names
// of a project that the git host does not answer for stay until a later comparison, those of a
// repository it no longer has for good.
func (s *Service) Compare(ctx context.Context) error {
	stored, err := store.New(s.Pool).ListStoredRepositoryNames(ctx, "")
	if err != nil {
		return err
	}
	asked := map[string]bool{"": true}
	for _, row := range stored {
		if asked[row.ProjectID] {
			continue
		}
		asked[row.ProjectID] = true
		if _, err := s.correct(ctx, row.ProjectID, stored); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			s.Log.Warn("the repository names of a project could not be corrected; they are compared again later", "project", row.ProjectID, "error", err)
		}
	}
	return nil
}

// Renamed corrects the names of a repository that was renamed. The event only says which one it is: its
// name is the one the git host has now, so events may come twice, late or in another order.
func (s *Service) Renamed(ctx context.Context, project, repoID string) error {
	q := store.New(s.Pool)
	stored, err := q.ListStoredRepositoryNames(ctx, repoID)
	if err != nil || len(stored) == 0 {
		return err
	}
	for _, row := range stored {
		project = cmp.Or(project, row.ProjectID)
	}
	if project == "" {
		return nil
	}
	names, err := s.correct(ctx, project, stored)
	if err != nil || names[repoID] == "" {
		return err
	}
	return q.FillOwedReleaseProject(ctx, store.FillOwedReleaseProjectParams{RepoID: &repoID, ProjectID: &project})
}

// NameOf is the name the git host has now for the repository of ref, or "" when it has none. A stored
// name that differs is corrected.
func (s *Service) NameOf(ctx context.Context, ref peers.RepositoryRef) (string, error) {
	stored, err := store.New(s.Pool).ListStoredRepositoryNames(ctx, ref.RepoID)
	if err != nil {
		return "", err
	}
	names, err := s.correct(ctx, ref.ProjectID, stored)
	return names[ref.RepoID], err
}

// correct reads the names of the project's repositories, by their id, and stores those that differ.
// stored was read before, and only the name in it is replaced: one that was corrected meanwhile stays.
func (s *Service) correct(ctx context.Context, project string, stored []store.ListStoredRepositoryNamesRow) (map[string]string, error) {
	names, err := s.GitHost.RepositoryNames(ctx, project)
	if err != nil {
		return nil, err
	}
	for _, row := range stored {
		name := strings.TrimSpace(names[row.RepoID])
		if name == "" || name == row.RepoName {
			continue
		}
		rows, err := store.New(s.Pool).ReplaceRepositoryName(ctx, store.ReplaceRepositoryNameParams{RepoID: row.RepoID, Was: row.RepoName, Name: name})
		if err != nil {
			return names, err
		}
		if rows > 0 {
			s.Log.Info("a repository's new name is stored", "repository", row.RepoID, "was", row.RepoName, "name", name, "rows", rows)
		}
	}
	return names, nil
}
