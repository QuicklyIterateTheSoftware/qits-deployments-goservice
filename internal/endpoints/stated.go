package endpoints

// qits-5263: what the credential of a service states that it may publish. It is every path that its
// release declares, also one that another service of the project has: the public ingress decides which
// of the two holds it. A path that is refused for any other reason is not stated.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/publicgrant"
)

// Place is one application in one environment.
type Place struct{ EnvironmentID, Application string }

// Statements are what the deployed releases may publish.
type Statements struct {
	grants  map[Place]publicgrant.Grant
	unknown map[Place]bool
}

// Of is what the deployed release of at may publish: nothing when none is deployed. False when it is
// not known, since its file could not be read or is invalid.
func (s *Statements) Of(at Place) (publicgrant.Grant, bool) {
	return s.grants[at], !s.unknown[at]
}

// Statements are those of the last Reconcile, nil when it failed or there was none.
func (s *Service) Statements() *Statements {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.statements
}

func (s *Service) statementsOf(claims []claim, whys []string, unknown map[Place]bool) *Statements {
	out := &Statements{grants: map[Place]publicgrant.Grant{}, unknown: map[Place]bool{}}
	for at := range unknown {
		out.unknown[at] = true
	}
	by := map[Place][]claim{}
	for i, c := range claims {
		if at := (Place{c.environmentID, c.application}); c.stated(whys[i]) {
			by[at] = append(by[at], c)
		}
	}
	for at, of := range by {
		g, err := s.grantOf(of)
		if err != nil {
			out.unknown[at] = true
			if s.Domain != "" {
				s.log().Warn("what a service may publish cannot be stated", "application", at.Application, "error", err)
			}
			continue
		}
		out.grants[at] = g
	}
	return out
}

// stated reports whether c, refused because of why or not at all, is in the statement of its service.
func (c claim) stated(why string) bool {
	return c.Kind == apigen.DeclaredEndpointKindHttps.String() && (why == "" || c.contested)
}

// grantOf is the statement with the paths of one application. Without any it is empty and has no host.
func (s *Service) grantOf(claims []claim) (publicgrant.Grant, error) {
	var g publicgrant.Grant
	for _, c := range claims {
		host := publicgrant.Host(c.project, s.Domain)
		if g.Host != "" && g.Host != host {
			return publicgrant.Grant{}, fmt.Errorf("%s has paths on %s and on %s", c.application, g.Host, host)
		}
		g.Host, g.Issuer = host, g.Issuer || c.Issuer
		g.Paths = append(g.Paths, publicgrant.Path{Path: c.Target, Access: c.AccessOf(), Cookies: c.Cookies})
	}
	if err := g.Validate(s.Domain); err != nil {
		return publicgrant.Grant{}, err
	}
	return g.Normal(), nil
}

// overGrant is why the statement of c's service cannot have c beside its paths in granted, or "".
func (s *Service) overGrant(c claim, granted []claim) string {
	if s.Domain == "" || c.Kind != apigen.DeclaredEndpointKindHttps.String() {
		return ""
	}
	own := []claim{c}
	for _, g := range granted {
		if g.Kind == c.Kind && g.environmentID == c.environmentID && g.application == c.application && g.project == c.project {
			own = append(own, g)
		}
	}
	if _, err := s.grantOf(own); err != nil {
		return fmt.Sprintf("%s does not fit into what the credential of %s can state: %s", c.Target, c.application, strings.TrimPrefix(err.Error(), "publicgrant: "))
	}
	return ""
}

// Stating is what the running release of d's application may publish, and what the one that is about
// to be deployed may. known is false when the file of the new one could not be read or is invalid. It
// changes nothing.
func (s *Service) Stating(ctx context.Context, d Deploying) (running, next publicgrant.Grant, known bool, err error) {
	q := store.New(s.Pool)
	decl, err := q.GetEndpointDeclaration(ctx, store.GetEndpointDeclarationParams{ApplicationName: d.Application, Version: d.Version})
	if errors.Is(err, pgx.ErrNoRows) {
		return running, next, false, nil
	}
	if err != nil {
		return running, next, false, err
	}
	eps, err := decode(decl.Endpoints)
	if err != nil {
		return running, next, false, err
	}
	rows, err := q.ListEndpoints(ctx)
	if err != nil {
		return running, next, false, err
	}
	since := map[string]store.ListEndpointsRow{}
	var had, others, runs []claim
	for _, r := range rows {
		c := claimOf(r)
		here := r.EnvironmentID == d.EnvironmentID
		switch {
		case here && r.ApplicationName == d.Application:
			since[c.identity()] = r
			if r.Deployed && c.stated(c.Refused) {
				runs = append(runs, c)
			}
		case here && d.Predecessor != "" && r.ApplicationName == d.Predecessor:
			c.application = d.Application
		default:
			if r.Deployed && r.Refused == nil {
				others = append(others, c)
			}
			continue
		}
		if r.Deployed && r.Refused == nil {
			had = append(had, c)
		}
	}
	if running, err = s.grantOf(runs); err != nil {
		s.log().Warn("what the running release may publish cannot be stated beside the new one", "application", d.Application, "error", err)
	}
	if decl.Refused != nil {
		return running, next, false, nil
	}
	var claims []claim
	for _, ep := range eps {
		if ep.Kind != apigen.DeclaredEndpointKindHttps.String() {
			continue
		}
		c := claim{Endpoint: ep, environmentID: d.EnvironmentID, project: d.Project, application: d.Application}
		c.since = since[c.identity()].DeclaredAt
		c.same = slices.ContainsFunc(had, func(h claim) bool { return h.identity() == c.identity() })
		c.has = slices.ContainsFunc(had, c.covers)
		claims = append(claims, c)
	}
	sortClaims(claims)
	whys := s.decide(claims, others, s.countOldHost(ctx, claims))
	var states []claim
	for i, c := range claims {
		if c.stated(whys[i]) {
			states = append(states, c)
		}
	}
	next, err = s.grantOf(states)
	return running, next, err == nil, err
}
