package deploy

// The settings of a held release (qits-5523). The git host deletes the tag of a release that is older
// than a day and not among the newest few, but never its commit. So a request keeps the commit of its
// release, and is read there however long it is held. A release whose file cannot be found is not
// deployed: with the defaults it would lose its routes, and a private one would become public.

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

// heldCommitsTimeout bounds noteHeldCommits, which holds the deploy worker.
const heldCommitsTimeout = 10 * time.Second

// heldSpec is what the release behind a held request declares, and its commit. A release that never had
// a deployments.yml, which the manual door takes, is deployed with the defaults.
func (e *Engine) heldSpec(ctx context.Context, r store.PdDeploymentRequest) (s spec.Spec, commitSha string, why refusal, err error) {
	if e.GitHost == nil {
		return spec.Defaults(), "", 0, nil
	}
	release := r.ApplicationName + "@" + r.Version
	forGood := func(reason string) (spec.Spec, string, refusal, error) {
		return spec.Spec{}, "", refusedForGood, domain.Conflict(fmt.Sprintf("The deployment request %s cannot be approved: %s", r.ID, reason))
	}
	forNow := func(err error) (spec.Spec, string, refusal, error) {
		return spec.Spec{}, "", refusedForNow, domain.BadGateway(fmt.Sprintf("could not read the spec of %s to deploy it: %v", release, err))
	}

	rev := cmp.Or(deref(r.CommitSha), tagRef(r.Version))
	s, commitSha, found, err := e.releasedSpecAt(ctx, r, r.Version, rev)
	switch {
	case errors.Is(err, errNoMainFile):
		return forGood(err.Error())
	case err != nil:
		return forNow(err)
	case found && s.Declared:
		return s, commitSha, 0, nil
	}
	repo := repositoryOfRequest(r)
	commitSha, err = e.GitHost.Commit(ctx, repo, rev)
	switch {
	case err != nil:
		return forNow(err)
	case commitSha == "":
		return forGood("the git host does not have " + release + " any more, neither its tag nor a commit noted for it, so its " + specPathOf(deref(r.Variant)) +
			" cannot be read. Nothing was changed. Release the application again; this request can be declined")
	case deref(r.Variant) != "":
		return forGood("its release has no " + specPathOf(*r.Variant))
	}
	missing, err := e.missesDefinition(ctx, repo, r.ApplicationName, "")
	switch {
	case err != nil:
		return forNow(err)
	case missing != "":
		return forGood(missing + ". Nothing was changed. Release the application again with its file; this request can be declined")
	}
	return spec.Defaults(), commitSha, 0, nil
}

func repositoryOfRequest(r store.PdDeploymentRequest) peers.RepositoryRef {
	return peers.RepositoryRef{RepoID: deref(r.RepoID), ProjectID: deref(r.ProjectID), RepoName: deref(r.RepoName)}
}

// noteHeldCommits stores the commit of each held request that has none, while its tag is still there: one
// that a deployer before this stored, and one of a release without a deployments.yml.
func (e *Engine) noteHeldCommits(ctx context.Context) {
	if e.GitHost == nil {
		return
	}
	q := store.New(e.Pool)
	held, err := q.ListHeldRequestsWithoutCommit(ctx)
	if err != nil {
		e.log().Warn("could not read which held deployments have no commit; it is tried again", "error", err)
		return
	}
	ctx, cancel := context.WithTimeout(ctx, heldCommitsTimeout)
	defer cancel()
	for _, r := range held {
		if e.tagless[r.ID] {
			continue
		}
		sha, err := e.GitHost.Commit(ctx, peers.RepositoryRef{RepoID: deref(r.RepoID), ProjectID: deref(r.ProjectID), RepoName: deref(r.RepoName)}, tagRef(r.Version))
		if err != nil {
			e.log().Warn("could not read the commit of a held deployment; it is tried again", "application", r.ApplicationName, "version", r.Version, "request", r.ID, "error", err)
			continue
		}
		if sha == "" {
			e.tagless[r.ID] = true
			e.log().Warn("the git host has no tag of a held deployment any more, so it cannot be started", "application", r.ApplicationName, "version", r.Version, "request", r.ID)
			continue
		}
		if err := q.SetDeploymentRequestCommit(ctx, store.SetDeploymentRequestCommitParams{ID: r.ID, CommitSha: sha}); err != nil {
			e.log().Warn("could not store the commit of a held deployment; it is tried again", "request", r.ID, "error", err)
		}
	}
}
