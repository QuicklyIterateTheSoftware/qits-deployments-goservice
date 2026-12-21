package deploy

import (
	"context"
	"os"
	"sort"
	"strings"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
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

// StagedEnvironment implements settings.PreviewDriver by rendering deployer-owned env vars
// (identity, OTEL, recorded resource bindings, and live TLS shape) without extras.
func (e *Engine) StagedEnvironment(ctx context.Context, app, env, serviceName, version string, res []store.PdResource) []string {
	if e.Driver == nil {
		return nil
	}
	bindings := make([]swarm.ResourceBinding, 0, len(res))
	for _, r := range res {
		switch r.ResourceType {
		case "postgresql", "postgresql-monitor":
			if r.DatabaseName != nil && r.RoleName != nil {
				bindings = append(bindings, swarm.ResourceBinding{
					Name: r.ResourceName,
					Values: map[string]string{
						"URL":      resources.JDBCURL(env, *r.DatabaseName),
						"USERNAME": *r.RoleName,
						"PASSWORD": r.Password,
					},
				})
			}
		case "idp-client":
			if r.ClientID != nil {
				// A preview shows what a deploy would hand over; without a dotted domain a deploy
				// refuses, so there is no idp address to show.
				idpURL, err := domain.IdpURL(e.PlatformDomain)
				if err != nil {
					continue
				}
				bindings = append(bindings, swarm.ResourceBinding{
					Name: r.ResourceName,
					Values: map[string]string{
						"URL":           idpURL,
						"CLIENT_ID":     *r.ClientID,
						"CLIENT_SECRET": r.Password,
					},
				})
			}
		}
	}
	access := swarm.AccessShape{}
	if services, ok := e.Driver.LabelledServices(ctx); ok {
		for _, ls := range services {
			if ls.Service == serviceName {
				if ls.Label(domain.LabelTLS) == string(spec.TLSWildcard) {
					access.TLS = spec.TLSWildcard
				}
				break
			}
		}
	}
	return e.Driver.StagedEnvVars(swarm.ServiceSpec{
		ApplicationName: app,
		EnvironmentName: env,
		ServiceName:     serviceName,
		CommitSha:       version,
		Access:          access,
		TrustAnchorsPEM: strings.TrimSpace(os.Getenv(domain.EnvTrustAnchors)),
		Resources:       bindings,
	}, false)
}
