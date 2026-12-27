package endpoints

// qits-5120: what a deployed release declares is public, since its release request was approved.
//
// qits-5197, the access and `issuer:`: no answer is asked for either. A new endpoint needs none beyond
// the approved release request, so neither does a path that goes from key to open, or a release that
// declares `issuer: true`. Both are in the release's own endpoints.yml, which is reviewed on that
// request. Neither is part of claim.identity, so a change of either updates the endpoint, whose id stays.

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

// withPublished adds the published ports that eps does not name: leaving a port out of the file
// does not make it less public.
func withPublished(eps []Endpoint, publishes []spec.PublishSpec) []Endpoint {
	for _, p := range publishes {
		ep := Endpoint{Kind: apigen.DeclaredEndpointKindPort.String(), Target: p.PortKey(), ContainerPort: p.Target}
		if i := slices.IndexFunc(eps, ep.overlaps); i >= 0 {
			eps[i].ContainerPort = p.Target
			continue
		}
		eps = append(eps, ep)
	}
	return eps
}

// oldHostCookies is how many cookie names public.qits.<domain> has, for each environment in which a
// claim has cookies. An error is the reason why it is not known.
type oldHostCookies map[string]struct {
	n   int
	err error
}

func (s *Service) countOldHost(ctx context.Context, claims []claim) oldHostCookies {
	out := oldHostCookies{}
	for _, c := range claims {
		at := out[c.environmentID]
		if _, known := out[c.environmentID]; known || len(c.Cookies) == 0 || s.OldHostCookies == nil {
			continue
		}
		at.n, at.err = s.OldHostCookies(ctx, c.environmentID)
		out[c.environmentID] = at
	}
	return out
}

// overLimit is why c cannot be public beside what is granted already, or "": a browser sends the
// cookies of all public hosts to each of them.
func (s *Service) overLimit(c claim, granted []claim, oldHost oldHostCookies) string {
	if c.Kind != apigen.DeclaredEndpointKindHttps.String() || len(c.Cookies) == 0 {
		return ""
	}
	n := oldHost[c.environmentID].n + len(c.Cookies)
	for _, g := range granted {
		if g.Kind == apigen.DeclaredEndpointKindHttps.String() && g.environmentID == c.environmentID {
			n += len(g.Cookies)
		}
	}
	if err := oldHost[c.environmentID].err; err != nil {
		return fmt.Sprintf("%s is not public yet: the cookie names of the old public host could not be counted, and are counted again: %s", c.Target, err)
	}
	if n > publicclaims.MaxCookiesTotal {
		return fmt.Sprintf("public cookies over the limit: with %s the old public host and the new ones would have %d cookie names together, at most %d", c.Target, n, publicclaims.MaxCookiesTotal)
	}
	return ""
}

// ServedCookies counts the cookie names of an environment's public paths, for the limit that
// public.yml has to keep. One that several services or paths name counts for each: the hosts and
// paths they are for differ.
func (s *Service) ServedCookies(ctx context.Context, environmentID string) (int, error) {
	rows, err := store.New(s.Pool).ListEndpoints(ctx)
	n := 0
	for _, r := range rows {
		if r.EnvironmentID == environmentID && shownOf(r).IsServed() {
			n += len(r.Cookies)
		}
	}
	return n, err
}

// Served are the HTTPS endpoints that may be exposed: deployed and not refused.
// Whatever exposes endpoints reads these and nothing else.
func (s *Service) Served(ctx context.Context) ([]Shown, error) {
	list, err := s.declared(ctx)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(list.Endpoints, func(e Shown) bool {
		return !e.IsServed()
	}), nil
}

// IsServed reports whether e is a path that is declared, deployed and not refused.
func (e Shown) IsServed() bool {
	return e.Kind == apigen.DeclaredEndpointKindHttps.String() && e.Deployed && e.State == apigen.DeclaredEndpointStateAllowed && e.Refused == nil
}

// PlatformPaths are the HTTPS endpoints of the platform's environment, the only one with public hosts,
// whether they are served or not.
func (s *Service) PlatformPaths(ctx context.Context) ([]Shown, error) {
	envs, err := store.New(s.Pool).ListEnvironments(ctx)
	if err != nil {
		return nil, err
	}
	list, err := s.declared(ctx)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(list.Endpoints, func(e Shown) bool {
		return e.Kind != apigen.DeclaredEndpointKindHttps.String() ||
			!slices.ContainsFunc(envs, func(env store.PdEnvironment) bool { return env.Designated && env.Name == e.EnvironmentName })
	}), nil
}

// HasPath reports whether the release declares an HTTPS endpoint, or, when its file is not known,
// whether its application has one. Refused or not does not matter.
func (s *Service) HasPath(ctx context.Context, environmentID, application, version string) (bool, error) {
	q := store.New(s.Pool)
	decl, err := q.GetEndpointDeclaration(ctx, store.GetEndpointDeclarationParams{ApplicationName: application, Version: version})
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return false, err
	}
	if err == nil && decl.Refused == nil {
		eps, err := decode(decl.Endpoints)
		return slices.ContainsFunc(eps, func(e Endpoint) bool { return e.Kind == apigen.DeclaredEndpointKindHttps.String() }), err
	}
	rows, err := q.ListEndpoints(ctx)
	return slices.ContainsFunc(rows, func(r store.ListEndpointsRow) bool {
		return r.EnvironmentID == environmentID && r.ApplicationName == application && r.Kind == apigen.DeclaredEndpointKindHttps.String() && r.Deployed
	}), err
}

// HasAny reports whether the application has an endpoint now, or the release declares one, a port too and
// refused or not.
func (s *Service) HasAny(ctx context.Context, environmentID, application, version string) (bool, error) {
	q := store.New(s.Pool)
	decl, err := q.GetEndpointDeclaration(ctx, store.GetEndpointDeclarationParams{ApplicationName: application, Version: version})
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return false, err
	}
	if eps, err := decode(decl.Endpoints); err != nil || len(eps) > 0 {
		return true, err
	}
	rows, err := q.ListEndpoints(ctx)
	return slices.ContainsFunc(rows, func(r store.ListEndpointsRow) bool {
		return r.EnvironmentID == environmentID && r.ApplicationName == application
	}), err
}

// Publishes reports whether the release publishes the TCP port. A release that nothing is stored of is an
// error: that is not the same as none.
func (s *Service) Publishes(ctx context.Context, application, version string, port int) (bool, error) {
	decl, err := store.New(s.Pool).GetEndpointDeclaration(ctx, store.GetEndpointDeclarationParams{ApplicationName: application, Version: version})
	if err != nil {
		return false, fmt.Errorf("the ports of %s@%s: %w", application, version, err)
	}
	eps, err := decode(decl.Endpoints)
	return slices.ContainsFunc(eps, func(e Endpoint) bool {
		return e.Kind == apigen.DeclaredEndpointKindPort.String() && e.Target == fmt.Sprintf("%d/tcp", port) && e.Refused == ""
	}), err
}
