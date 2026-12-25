package endpoints

// qits-5120: what a deployed release declares is public, since its release request was approved. A
// person can close one path or port by hand. That holds for every later version, also after one that
// did not declare it, with other cookies and after a rename, until a person opens it again.
//
// qits-5197, the access and `issuer:`: no answer is asked for either. A new endpoint needs none beyond
// the approved release request, so neither does what would need "an approval like a new endpoint": a
// path that goes from key to open, or a release that declares `issuer: true`. Both are in the release's
// own endpoints.yml, which is reviewed on that request. Open to key narrows, and needs nothing at all.
// A person's refusal is for the place and holds whatever the access is, as it holds whatever the
// cookies are. Neither is part of claim.identity, so a change of either updates the endpoint, and its
// refusal and id stay.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

func stateOf(r store.ListEndpointsRow) apigen.DeclaredEndpointState {
	if r.Approved != nil && !*r.Approved {
		return apigen.DeclaredEndpointStateRefused
	}
	return apigen.DeclaredEndpointStateAllowed
}

// refusalOf is a person's refusal as the reason why the application does not have the endpoint.
func refusalOf(r store.ListEndpointsRow) string {
	if stateOf(r) != apigen.DeclaredEndpointStateRefused {
		return ""
	}
	return fmt.Sprintf("%s was refused by %s at %s", r.Target, deref(r.DecidedBy), r.DecidedAt.UTC().Format(time.RFC3339))
}

// refusalsOf is what a person has refused, by claim.place.
func refusalsOf(rows []store.ListEndpointsRow) map[string]string {
	out := map[string]string{}
	for _, r := range rows {
		if why := refusalOf(r); why != "" {
			out[claimOf(r).place()] = why
		}
	}
	return out
}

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

// Decide closes an endpoint, or opens one that was closed. The caller has checked that it is a person
// who asks. Giving the same answer again changes nothing.
func (s *Service) Decide(ctx context.Context, id string, approve bool, by string) (Shown, error) {
	if strings.HasPrefix(id, undeclaredID) {
		return Shown{}, domain.Conflict("No deployed release publishes this port, so there is nothing to answer. Deploying or retiring its application closes it.")
	}
	err := domain.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		if err := q.LockEndpoints(ctx); err != nil {
			return err
		}
		rows, err := q.ListEndpoints(ctx)
		if err != nil {
			return err
		}
		i := slices.IndexFunc(rows, func(r store.ListEndpointsRow) bool { return r.ID == id })
		if i < 0 {
			return noSuchEndpoint(id)
		}
		if approve == (stateOf(rows[i]) == apigen.DeclaredEndpointStateAllowed) {
			return nil
		}
		now := time.Now().UTC()
		if err := q.DecideEndpoint(ctx, store.DecideEndpointParams{EndpointID: id, Approved: approve, DecidedBy: by, DecidedAt: now}); err != nil {
			return err
		}
		for _, r := range rows {
			if claimOf(r).place() != claimOf(rows[i]).place() || approve && r.Deployed {
				continue // reconcile decides whether a deployed one is still free
			}
			r.Approved, r.DecidedBy, r.DecidedAt = &approve, &by, &now
			if err := q.UpsertEndpoint(ctx, claimOf(r).params(r.ID, r.Deployed, refusalOf(r), r.DeclaredAt)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return Shown{}, err
	}
	// Now, so that a refused path is free and an opened one is had without waiting for the next
	// observation. The answer is stored whether this works or not.
	if err := s.reconcile(ctx); err != nil {
		s.log().Warn("the declared endpoints could not be brought up to date", "error", err)
	}
	list, err := s.List(ctx)
	if err != nil {
		return Shown{}, err
	}
	for _, e := range list.Endpoints {
		if e.ID == id {
			return e, nil
		}
	}
	return Shown{}, noSuchEndpoint(id)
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
// cookies of all public hosts to each of them, and the ingress is handed one table.
func (s *Service) overLimit(c claim, granted []claim, oldHost oldHostCookies) string {
	if c.Kind != apigen.DeclaredEndpointKindHttps.String() {
		return ""
	}
	var beside []Shown
	n := oldHost[c.environmentID].n + len(c.Cookies)
	for _, g := range granted {
		if g.Kind == apigen.DeclaredEndpointKindHttps.String() && g.environmentID == c.environmentID {
			n += len(g.Cookies)
			beside = append(beside, g.shown())
		}
	}
	if len(c.Cookies) > 0 {
		if err := oldHost[c.environmentID].err; err != nil {
			return fmt.Sprintf("%s is not public yet: the cookie names of the old public host could not be counted, and are counted again: %s", c.Target, err)
		}
		if n > publicclaims.MaxCookiesTotal {
			return fmt.Sprintf("public cookies over the limit: with %s the old public host and the new ones would have %d cookie names together, at most %d", c.Target, n, publicclaims.MaxCookiesTotal)
		}
	}
	if s.CheckTable != nil {
		if err := s.CheckTable(append(beside, c.shown())); err != nil {
			return fmt.Sprintf("%s does not fit: %s", c.Target, err)
		}
	}
	return ""
}

func (c claim) shown() Shown {
	return Shown{EnvironmentName: c.environment, ProjectSlug: c.project, ApplicationName: c.application, Kind: c.Kind, Target: c.Target, Cookies: c.Cookies,
		Access: c.AccessOf(), Issuer: c.Issuer}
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

func noSuchEndpoint(id string) error {
	return domain.NotFound("No endpoint " + id + ": its application no longer declares it, or it never was")
}

// Served are the HTTPS endpoints that may be exposed: deployed and not refused, by a person or
// for another reason. Whatever exposes endpoints reads these and nothing else.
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

// RefusedPorts are those of ports, what docker reports as published, that a person refused. ports is
// asked only when there is a refusal.
func (s *Service) RefusedPorts(ctx context.Context, ports func() ([]swarm.PublishedPort, bool)) ([]swarm.PublishedPort, error) {
	rows, err := store.New(s.Pool).ListEndpoints(ctx)
	if err != nil {
		return nil, err
	}
	rows = slices.DeleteFunc(rows, func(r store.ListEndpointsRow) bool {
		return r.Kind != apigen.DeclaredEndpointKindPort.String() || stateOf(r) != apigen.DeclaredEndpointStateRefused
	})
	if len(rows) == 0 {
		return nil, nil
	}
	published, ok := ports()
	if !ok {
		return nil, errors.New("docker did not say which ports are published")
	}
	return slices.DeleteFunc(published, func(p swarm.PublishedPort) bool {
		return !slices.ContainsFunc(rows, func(r store.ListEndpointsRow) bool {
			return r.EnvironmentID == p.EnvironmentID && r.ApplicationName == p.Application && r.Target == p.Port
		})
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
