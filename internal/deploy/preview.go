package deploy

import (
	"context"
	"sort"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

// LiveEnvironment implements settings.PreviewDriver by reading the live Swarm service's env.
func (e *Engine) LiveEnvironment(ctx context.Context, serviceName string) []string {
	if e.Driver == nil {
		return nil
	}
	envMap, ok := e.Driver.InspectEnv(ctx, serviceName)
	if !ok || len(envMap) == 0 {
		return nil
	}
	keys := make([]string, 0, len(envMap))
	for k := range envMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+envMap[k])
	}
	return out
}

// StagedEnvironment implements settings.PreviewDriver: the variables the next deployment of dep's
// version states, without the settings, and the settings that version retires. It changes nothing, so the certificate's serial and the
// public claim table, which only a deployment fetches, are not among them. dep is nil for an
// application that was never deployed.
func (e *Engine) StagedEnvironment(ctx context.Context, app string, tier store.PdEnvironment, dep *store.PdDeployment) (env, retired []string, err error) {
	if e.Driver == nil {
		return nil, nil, nil
	}
	var project domain.Project
	s, commitSha, variant, repoID := spec.Defaults(), "", "", ""
	if dep != nil {
		var release store.PdDeploymentRequest
		var err error
		if s, release, commitSha, err = e.declaredBy(ctx, *dep); err == nil {
			project, err = e.projectOf(ctx, deref(release.ProjectID), app, tier.ID)
		}
		if err != nil {
			return nil, nil, domain.Conflict("what the next deployment of " + app + "@" + tagOfRow(*dep) + " states is unknown: " + err.Error())
		}
		variant, repoID = deref(release.Variant), deref(release.RepoID)
	}
	next := e.specToDeploy(ctx, app, tier, project, s, variant, commitSha, repoID)
	if dep != nil {
		if err := e.handPublicEndpoints(ctx, &next, tier, project, tagOfRow(*dep)); err != nil {
			return nil, nil, err
		}
	}
	if e.Resources != nil {
		var err error
		if next.Resources, err = e.Resources.PreviewBindings(ctx, app, tier.Name, s.Resources); err != nil {
			return nil, nil, err
		}
	}
	return e.Driver.StagedEnvVars(next, e.Certs != nil && e.Certs.WillHold(ctx, s.TLS)), s.RetiredSettings, nil
}
