package deploy

// The published ports of a deployment (qits-5120): swarm opens them together with its service, unless
// another service has one.

import (
	"context"
	"errors"

	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

// deployInTier deploys a release in one tier, or holds it, unless that was done before. It reports
// whether it is done.
func (e *Engine) deployInTier(ctx context.Context, in ReleaseInput, appName string, tier store.PdEnvironment, s spec.Spec, commitSha, variant string) bool {
	p := place{variant, tier.ID}
	if in.state.isDone(p) {
		return true
	}
	depID, queued, err := e.queueForTier(ctx, in, appName, tier, s, commitSha, variant, "")
	if err != nil {
		return false
	}
	if queued {
		in.state.redeployed = in.state.redeployed || in.state.again
		if !e.executeDeployment(ctx, depID, appName, tier, in.Repo.ProjectID, in.Repo.RepoID, s, in.Version, commitSha, variant) {
			return false // its row stays QUEUED, and the next attempt goes on with it
		}
	}
	in.state.finished(p)
	return true
}

// declareEndpoints stores the endpoints of a deployment and answers what is to report of them, or why
// it must not go on: another service has a port it publishes, or it is not known whether one has.
// Without a port nothing stops it.
func (e *Engine) declareEndpoints(ctx context.Context, d endpoints.Deploying) (report, blocked string) {
	if e.Endpoints == nil && len(d.Publishes) == 0 {
		return "", ""
	}
	declared, err := endpoints.Declared{}, errors.New("this deployer keeps no endpoints")
	if e.Endpoints != nil {
		declared, err = e.Endpoints.Declare(ctx, d)
	}
	switch {
	case err == nil:
		return declared.Report, declared.Blocked
	case len(d.Publishes) == 0:
		return "", "" // logged; nothing is public because of it
	}
	return "", "whether another service has the ports it publishes could not be read: " + err.Error()
}
