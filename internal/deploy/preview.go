package deploy

import (
	"context"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

// LiveEnvironment implements settings.PreviewDriver: the variables that the live service was defined with, and the names
// of its secret ones.
func (e *Engine) LiveEnvironment(ctx context.Context, serviceName string) (env map[string]string, secrets []string) {
	if e.Driver == nil {
		return nil, nil
	}
	env, secrets, _ = e.Driver.LiveEnvironment(ctx, serviceName)
	return env, secrets
}

// ChangedSecrets implements settings.PreviewDriver: nodes-control compares the secrets of the next deployment with those
// of the live service, and answers with names.
func (e *Engine) ChangedSecrets(ctx context.Context, app string, tier store.PdEnvironment, dep *store.PdDeployment) (map[string]bool, error) {
	if e.Driver == nil {
		return nil, nil
	}
	next, _, err := e.stagedSpec(ctx, app, tier, dep)
	if err != nil {
		return nil, err
	}
	return e.Driver.CompareSecrets(ctx, next)
}

// StagedEnvironment implements settings.PreviewDriver: the variables the next deployment of dep's
// version states, without the settings, and the settings that version retires. It changes nothing, so the certificate's serial and the
// public claim table, which only a deployment fetches, are not among them. dep is nil for an
// application that was never deployed.
func (e *Engine) StagedEnvironment(ctx context.Context, app string, tier store.PdEnvironment, dep *store.PdDeployment) (env, retired []string, err error) {
	if e.Driver == nil {
		return nil, nil, nil
	}
	next, s, err := e.stagedSpec(ctx, app, tier, dep)
	if err != nil {
		return nil, nil, err
	}
	return e.Driver.StagedEnvVars(next, e.Certs != nil && e.Certs.WillHold(ctx, s.TLS)), s.RetiredSettings, nil
}

// stagedSpec is the service of the next deployment, as far as it is known without changing anything, and its file.
func (e *Engine) stagedSpec(ctx context.Context, app string, tier store.PdEnvironment, dep *store.PdDeployment) (next swarm.ServiceSpec, s spec.Spec, err error) {
	var project domain.Project
	commitSha, variant, repoID := "", "", ""
	s = spec.Defaults()
	if dep != nil {
		var release store.PdDeploymentRequest
		var err error
		if s, release, commitSha, err = e.declaredBy(ctx, *dep); err == nil {
			project, err = e.projectOf(ctx, deref(release.ProjectID), app, tier.ID)
		}
		if err != nil {
			return next, s, domain.Conflict("what the next deployment of " + app + "@" + tagOfRow(*dep) + " states is unknown: " + err.Error())
		}
		variant, repoID = deref(release.Variant), deref(release.RepoID)
	}
	next = e.specToDeploy(ctx, app, tier, project, s, variant, commitSha, repoID)
	if dep != nil {
		if err := e.handPublicEndpoints(ctx, &next, tier, project, tagOfRow(*dep)); err != nil {
			return next, s, err
		}
	}
	if e.Resources != nil {
		var err error
		if next.Resources, err = e.Resources.PreviewBindings(ctx, app, tier.Name, s.Resources); err != nil {
			return next, s, err
		}
	}
	next.ResourcesComplete = true
	return next, s, nil
}
