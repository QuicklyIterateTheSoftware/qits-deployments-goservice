package endpoints

// qits-5003: a person approves each new public endpoint. The answer belongs to the endpoint as its
// unique constraint names it, so it holds for every later version that declares the same one, and
// goes when the endpoint does.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

// The answers to an endpoint.
const (
	Waiting  = "waiting"
	Approved = "approved"
	Refused  = "refused"
)

// approvedByRule are the ports that were public before anybody had to approve one. The project and
// the application are bound to their repository, so nothing else can take the place of one. They
// need no person, also on a new platform, where the gateway is what lets a person in.
var approvedByRule = []struct{ application, port string }{
	{"qits-public", "443/tcp"},
	{"qits-gateway", "47812/udp"},
}

const ruleName = "qits-5003"

// approveByRule approves the endpoint id if c is one of approvedByRule.
func (c claim) approveByRule(ctx context.Context, q *store.Queries, id string, at time.Time) (bool, error) {
	for _, r := range approvedByRule {
		if c.project == domain.PlatformProject && c.Kind == Port && c.application == r.application && c.Target == r.port {
			return true, q.DecideEndpoint(ctx, store.DecideEndpointParams{EndpointID: id, Approved: true, DecidedBy: ruleName, DecidedAt: at})
		}
	}
	return false, nil
}

func stateOf(r store.ListEndpointsRow) string {
	switch {
	case r.Approved == nil:
		return Waiting
	case *r.Approved:
		return Approved
	}
	return Refused
}

// refusalOf is a person's refusal as the reason why the application does not have the endpoint.
func refusalOf(r store.ListEndpointsRow) string {
	if stateOf(r) != Refused {
		return ""
	}
	return fmt.Sprintf("%s was refused by %s at %s", r.Target, deref(r.DecidedBy), r.DecidedAt.UTC().Format(time.RFC3339))
}

// Undecided is a published port that no person has approved.
type Undecided struct {
	ID, Target string
	// Refused is the refusal of a person, "" while the port waits.
	Refused string
}

// withPublished adds the published ports that eps does not name: leaving a port out of the file
// does not make it less public.
func withPublished(eps []Endpoint, publishes []spec.PublishSpec) []Endpoint {
	for _, p := range publishes {
		ep := Endpoint{Kind: Port, Target: p.PortKey(), ContainerPort: p.Target}
		if i := slices.IndexFunc(eps, ep.overlaps); i >= 0 {
			eps[i].ContainerPort = p.Target
			continue
		}
		eps = append(eps, ep)
	}
	return eps
}

// Decide stores a person's answer to an endpoint. The caller has checked that it is a person's.
// Giving the same answer again changes nothing.
func (s *Service) Decide(ctx context.Context, id string, approve bool, by string) (Shown, error) {
	if strings.HasPrefix(id, undeclaredID) {
		return Shown{}, domain.Conflict("No deployed release publishes this port, so there is nothing to answer. Deploying or retiring its application closes it.")
	}
	oldHost, err := s.oldHostCookies(ctx, id, approve)
	if err != nil {
		return Shown{}, err
	}
	err = domain.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		r, err := lockedEndpoint(ctx, q, id)
		if err != nil {
			return err
		}
		if approve && r.Kind == HTTPS && stateOf(r) != Approved {
			rows, err := q.ListEndpoints(ctx)
			if err != nil {
				return err
			}
			if s.CheckTable != nil {
				if err := s.CheckTable(approvedPaths(rows, r)); err != nil {
					return domain.Conflictf("%s of %s cannot be approved: %s", r.Target, r.ApplicationName, err)
				}
			}
			if n := oldHost + approvedCookies(rows, r.EnvironmentID) + len(r.Cookies); len(r.Cookies) > 0 && n > publicclaims.MaxCookiesTotal {
				return domain.Conflictf("public cookies over the limit: with %s of %s the old public host and the new ones would have %d cookie names together, at most %d. A browser sends them to all of them.",
					r.Target, r.ApplicationName, n, publicclaims.MaxCookiesTotal)
			}
		}
		return decide(ctx, q, r, approve, by)
	})
	if err != nil {
		return Shown{}, err
	}
	// Now, so that a refused path is free and an approved one is had without waiting for the next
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

// approvedPaths are all approved HTTPS endpoints, deployed or not, with next as another one: no later
// deployment adds to them.
func approvedPaths(rows []store.ListEndpointsRow, next store.ListEndpointsRow) []Shown {
	out := []Shown{shownOf(next)}
	for _, r := range rows {
		if r.Kind == HTTPS && stateOf(r) == Approved {
			out = append(out, shownOf(r))
		}
	}
	return out
}

// oldHostCookies is how many cookie names public.qits.<domain> has beside the endpoint id, asked only
// when an approval could add some.
func (s *Service) oldHostCookies(ctx context.Context, id string, approve bool) (int, error) {
	if !approve || s.OldHostCookies == nil {
		return 0, nil
	}
	rows, err := store.New(s.Pool).ListEndpoints(ctx)
	if err != nil {
		return 0, err
	}
	i := slices.IndexFunc(rows, func(r store.ListEndpointsRow) bool { return r.ID == id })
	if i < 0 || len(rows[i].Cookies) == 0 {
		return 0, nil
	}
	return s.OldHostCookies(ctx, rows[i].EnvironmentID)
}

// approvedCookies counts the cookie names of an environment's approved endpoints. One that several
// services or paths name counts for each: the hosts and paths they are for differ.
func approvedCookies(rows []store.ListEndpointsRow, environmentID string) int {
	n := 0
	for _, r := range rows {
		if r.EnvironmentID == environmentID && r.Kind == HTTPS && stateOf(r) == Approved {
			n += len(r.Cookies)
		}
	}
	return n
}

// ApprovedCookies is approvedCookies for the limit that public.yml has to keep.
func (s *Service) ApprovedCookies(ctx context.Context, environmentID string) (int, error) {
	rows, err := store.New(s.Pool).ListEndpoints(ctx)
	return approvedCookies(rows, environmentID), err
}

// Approve approves ports in the caller's transaction, for a person who approves the deployment that
// waits for them.
func Approve(ctx context.Context, q *store.Queries, ids []string, by string) error {
	for _, id := range ids {
		r, err := lockedEndpoint(ctx, q, id)
		var missing *domain.HTTPError
		if errors.As(err, &missing) {
			return domain.Conflict(missing.Message)
		}
		if err != nil {
			return err
		}
		if err := decide(ctx, q, r, true, by); err != nil {
			return err
		}
	}
	return nil
}

func noSuchEndpoint(id string) error {
	return domain.NotFound("No endpoint " + id + ": its application no longer declares it, or it never was")
}

func lockedEndpoint(ctx context.Context, q *store.Queries, id string) (store.ListEndpointsRow, error) {
	if err := q.LockEndpoints(ctx); err != nil {
		return store.ListEndpointsRow{}, err
	}
	rows, err := q.ListEndpoints(ctx)
	if err != nil {
		return store.ListEndpointsRow{}, err
	}
	for _, r := range rows {
		if r.ID == id {
			return r, nil
		}
	}
	return store.ListEndpointsRow{}, noSuchEndpoint(id)
}

func decide(ctx context.Context, q *store.Queries, r store.ListEndpointsRow, approve bool, by string) error {
	had := refusalOf(r)
	if r.Approved != nil && *r.Approved == approve {
		return nil
	}
	now := time.Now().UTC()
	if err := q.DecideEndpoint(ctx, store.DecideEndpointParams{EndpointID: r.ID, Approved: approve, DecidedBy: by, DecidedAt: now}); err != nil {
		return err
	}
	c := claimOf(r)
	switch {
	case !approve:
		r.Approved, r.DecidedBy, r.DecidedAt = &approve, &by, &now
		return q.UpsertEndpoint(ctx, c.params(r.ID, r.Deployed, refusalOf(r), r.DeclaredAt))
	case had != "" && !r.Deployed:
		return q.UpsertEndpoint(ctx, c.params(r.ID, false, "", r.DeclaredAt))
	}
	return nil // Reconcile decides whether a deployed one is still free
}

// Undecided is which of the ports ids no person has approved. One that is no longer declared is in
// it: nothing approves it any more.
func (s *Service) Undecided(ctx context.Context, ids []string) ([]Undecided, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := store.New(s.Pool).ListEndpoints(ctx)
	if err != nil {
		return nil, err
	}
	var out []Undecided
	for _, id := range ids {
		i := slices.IndexFunc(rows, func(r store.ListEndpointsRow) bool { return r.ID == id })
		if i < 0 {
			out = append(out, Undecided{ID: id})
		} else if stateOf(rows[i]) != Approved {
			out = append(out, Undecided{ID: id, Target: rows[i].Target, Refused: refusalOf(rows[i])})
		}
	}
	return out, nil
}

// DeciderOf is who answered the endpoint id.
func (s *Service) DeciderOf(ctx context.Context, id string) (string, error) {
	rows, err := store.New(s.Pool).ListEndpoints(ctx)
	if err != nil {
		return "", err
	}
	for _, r := range rows {
		if r.ID == id && r.DecidedBy != nil {
			return *r.DecidedBy, nil
		}
	}
	return "", noSuchEndpoint(id)
}

// Served are the HTTPS endpoints that may be exposed: deployed, approved by a person and no other
// application's. Whatever exposes endpoints reads these and nothing else.
func (s *Service) Served(ctx context.Context) ([]Shown, error) {
	list, err := s.declared(ctx)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(list.Endpoints, func(e Shown) bool {
		return !e.served()
	}), nil
}

func (e Shown) served() bool {
	return e.Kind == HTTPS && e.Deployed && e.State == Approved && e.Refused == nil
}

// RefusedPorts are those of ports, what docker reports as published, that a person refused. ports is
// asked only when there is a refusal.
func (s *Service) RefusedPorts(ctx context.Context, ports func() ([]swarm.PublishedPort, bool)) ([]swarm.PublishedPort, error) {
	rows, err := store.New(s.Pool).ListEndpoints(ctx)
	if err != nil {
		return nil, err
	}
	rows = slices.DeleteFunc(rows, func(r store.ListEndpointsRow) bool { return r.Kind != Port || stateOf(r) != Refused })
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
// whether its application has one. Approved or not does not matter.
func (s *Service) HasPath(ctx context.Context, environmentID, application, version string) (bool, error) {
	q := store.New(s.Pool)
	decl, err := q.GetEndpointDeclaration(ctx, store.GetEndpointDeclarationParams{ApplicationName: application, Version: version})
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return false, err
	}
	if err == nil && decl.Refused == nil {
		eps, err := decode(decl.Endpoints)
		return slices.ContainsFunc(eps, func(e Endpoint) bool { return e.Kind == HTTPS }), err
	}
	rows, err := q.ListEndpoints(ctx)
	return slices.ContainsFunc(rows, func(r store.ListEndpointsRow) bool {
		return r.EnvironmentID == environmentID && r.ApplicationName == application && r.Kind == HTTPS && r.Deployed
	}), err
}

// waitingPaths is the report of the HTTPS endpoints that wait for a person.
func waitingPaths(paths []string) string {
	if len(paths) == 0 {
		return ""
	}
	return "[endpoints waiting for a person's approval, not public until then: " + strings.Join(paths, ", ") + "]"
}
