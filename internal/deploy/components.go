package deploy

import (
	"cmp"
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

type cutoverStorageKey struct{}

func withCutoverStorage(ctx context.Context) context.Context {
	return context.WithValue(ctx, cutoverStorageKey{}, true)
}

func cutoverStorageRequested(ctx context.Context) bool {
	v, _ := ctx.Value(cutoverStorageKey{}).(bool)
	return v
}

func hasPrivateVolumes(volumes []spec.VolumeSpec) bool {
	for _, v := range volumes {
		if v.Scope == spec.VolumePrivate {
			return true
		}
	}
	return false
}

// resolveComponent returns the catalog component slug for a repository in projectSlug.
// It queries qits-githost's repository catalog and persists every known mapping into
// pd_repository_component so later deploys (including deploys of qits-projects or
// qits-githost itself) never block if the catalog cannot be reached.
func (e *Engine) resolveComponent(ctx context.Context, projectSlug, repoID, repoName string) string {
	projectSlug = strings.TrimSpace(projectSlug)
	repoID = strings.TrimSpace(repoID)
	repoName = strings.TrimSpace(repoName)
	if e.GitHost != nil && projectSlug != "" {
		entries, err := e.GitHost.RepositoryCatalog(ctx, projectSlug)
		if err == nil {
			now := time.Now().UTC()
			if e.Pool != nil {
				q := store.New(e.Pool)
				for _, entry := range entries {
					if entry.ID == "" || entry.Component == "" {
						continue
					}
					if uErr := q.UpsertRepositoryComponent(ctx, store.UpsertRepositoryComponentParams{
						RepoID:      entry.ID,
						ProjectSlug: projectSlug,
						RepoName:    cmp.Or(entry.Name, entry.ID),
						Component:   entry.Component,
						UpdatedAt:   now,
					}); uErr != nil {
						e.log().Warn("could not persist repository component", "repoId", entry.ID, "component", entry.Component, "error", uErr)
					}
				}
			}
			for _, entry := range entries {
				if repoID != "" && entry.ID == repoID {
					return entry.Component
				}
			}
			for _, entry := range entries {
				if repoName != "" && entry.Name == repoName {
					return entry.Component
				}
			}
		} else {
			e.log().Debug("could not read repository catalog from githost; falling back to stored components", "project", projectSlug, "error", err)
		}
	}
	if e.Pool != nil {
		q := store.New(e.Pool)
		if repoID != "" {
			if c, err := q.GetRepositoryComponentByID(ctx, repoID); err == nil && strings.TrimSpace(c) != "" {
				return strings.TrimSpace(c)
			} else if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				e.log().Warn("could not read stored repository component by id", "repoId", repoID, "error", err)
			}
		}
		if projectSlug != "" && repoName != "" {
			if c, err := q.GetRepositoryComponentByName(ctx, store.GetRepositoryComponentByNameParams{
				ProjectSlug: projectSlug,
				RepoName:    repoName,
			}); err == nil && strings.TrimSpace(c) != "" {
				return strings.TrimSpace(c)
			} else if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				e.log().Warn("could not read stored repository component by name", "project", projectSlug, "repoName", repoName, "error", err)
			}
		}
	}
	return ""
}

func (e *Engine) repoNameOfDeployment(ctx context.Context, depID string) string {
	if e.Pool == nil || depID == "" {
		return ""
	}
	req, err := store.New(e.Pool).FindDeploymentRequestByDeploymentID(ctx, &depID)
	if err != nil {
		return ""
	}
	return deref(req.RepoName)
}
