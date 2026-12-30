package deploy

// The definition a deployment begins with (qits-5906). It is stored with the row of the deployment, and is what
// every later try of it uses, also after a restart: the git host may answer something else by then. And a release
// without a deployments.yml is no release with the defaults when the service had one before: that would take its
// volumes, routes and resources away.

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

// begun is a definition and the commit it was read at.
type begun struct {
	spec      spec.Spec
	commitSha string
}

// storeSpec stores the definition of a deployment, in the transaction of its row.
func storeSpec(ctx context.Context, q *store.Queries, depID string, s spec.Spec, commitSha string) error {
	raw, err := json.Marshal(s)
	if err != nil {
		return err
	}
	return q.PrepareSpec(ctx, store.PrepareSpecParams{DeploymentID: depID, CommitSha: commitSha, Spec: raw, StoredAt: time.Now().UTC()})
}

// dropOldSpecs deletes the stored definitions that nothing needs any more. What it misses goes the next time.
func (e *Engine) dropOldSpecs(ctx context.Context) {
	if err := store.New(e.Pool).DropPreparedSpecs(ctx); err != nil && !stopping(ctx) {
		e.log().Warn("the stored definitions of old deployments could not be deleted", "error", err)
	}
}

// storedSpec is the definition that a deployment began with, nil when none is stored: a version before this
// one queued it.
func (e *Engine) storedSpec(ctx context.Context, depID string) *begun {
	b, err := e.readStoredSpec(ctx, depID)
	if err != nil {
		e.log().Warn("the stored deployments.yml could not be read; the git host is asked", "deployment", depID, "error", err)
		return nil
	}
	return b
}

// readStoredSpec reads the definition that a deployment began with, returning a DB error if the
// read failed. Returns (nil, nil) when no definition is stored or it cannot be decoded.
func (e *Engine) readStoredSpec(ctx context.Context, depID string) (*begun, error) {
	row, err := store.New(e.Pool).GetPreparedSpec(ctx, depID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	b := &begun{commitSha: row.CommitSha}
	if err := json.Unmarshal(row.Spec, &b.spec); err != nil {
		e.log().Warn("the stored deployments.yml could not be decoded", "deployment", depID, "error", err)
		return nil, nil
	}
	return b, nil
}

// missesDefinition says why a release without a deployments.yml, or with an empty one, is not deployed with the
// defaults: "" when the application, and its repository under another name, never had one. depID is the
// deployment in question, if it has a row.
func (e *Engine) missesDefinition(ctx context.Context, repo peers.RepositoryRef, appName, depID string) (string, error) {
	last, err := store.New(e.Pool).LastDeployedOfRepository(ctx, store.LastDeployedOfRepositoryParams{
		ExceptID: depID, ApplicationName: appName, RepoID: repo.RepoID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", &peers.BlobError{Message: "what was deployed last could not be read: " + err.Error(), Retryable: true}
	}
	const path = ".config/qits/deployments.yml"
	name := last.ApplicationName + "@" + cmp.Or(deref(last.Version), deref(last.CommitSha))
	had := "the release has no " + path + ", and " + name + ", which was deployed last, had one. With the defaults it would lose its volumes, routes and resources"
	if stored := e.storedSpec(ctx, last.ID); stored != nil {
		if stored.spec.Declared {
			return had, nil
		}
		return "", nil
	}
	rev := cmp.Or(deref(last.CommitSha), tagRef(deref(last.Version)))
	blob, err := e.GitHost.ReadBlob(ctx, repo, rev, path)
	if err != nil {
		return "", err
	}
	if blob.Found {
		if strings.TrimSpace(blob.Content) != "" {
			return had, nil
		}
		return "", nil
	}
	sha, err := e.GitHost.Commit(ctx, repo, rev)
	if err != nil {
		return "", err
	}
	if sha == "" {
		return "the release has no " + path + ", and the git host does not have " + name + ", which was deployed last, so it is not known whether that had one", nil
	}
	return "", nil
}
