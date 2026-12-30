package endpoints

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/projects"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// Service keeps pd_endpoint_declaration, what the file of each release says, and pd_endpoint, the
// endpoints of the applications.
//
// Two applications compete for a path within one project and environment, and for a port
// everywhere: every service publishes on the same host. The one that has an endpoint deployed keeps
// it, and the other's is refused until it is free.
//
// An endpoint of a deployed release is public without another answer (public.go). Only a published
// port that another service has fails its deployment, which would open it: everything else that goes
// wrong here is logged and reported.
type Service struct {
	Pool     *db.Pool
	GitHost  *peers.GitHostClient
	Projects *projects.Directory
	// Published is what the running services publish, and the services of which that is not known in full. False
	// when it is not known which services there are.
	Published func(ctx context.Context) ([]swarm.PublishedPort, []domain.UnknownService, bool)
	// OldHostCookies counts the cookie names of public.qits.<domain> in an environment.
	OldHostCookies func(ctx context.Context, environmentID string) (int, error)
	// Live are the paths that are live at the public ingress (publicedge.Service.Live). False while it
	// cannot be asked.
	Live func() ([]LivePath, bool)
	// Domain is the platform's, which the public hosts are below. Without it nothing is stated.
	Domain string
	Log    *slog.Logger

	mu sync.Mutex
	// statements are those of the last Reconcile, nil when it failed (stated.go).
	statements *Statements
	// owed are the files the git host did not answer for. Reconcile asks again.
	owed map[string]Release
}

func (s *Service) log() *slog.Logger { return cmp.Or(s.Log, slog.Default()) }

// Release is the release of one application, or of its variant.
type Release struct {
	Repo                          peers.RepositoryRef
	Application, Version, Variant string
	Commit                        string // the release's commit, or "" to read at its tag
	Publishes                     []spec.PublishSpec

	askedSince time.Time // the first read the git host did not answer
}

// readPatience is how long a file is asked for again. After it, the application's next deployment
// reads the file.
const readPatience = time.Hour

// Record reads the release's file and keeps what it says. A file that cannot be read now does not
// replace what an earlier read of the same release found.
func (s *Service) Record(ctx context.Context, r Release) {
	if s.GitHost == nil || r.Application == "" || r.Version == "" {
		return
	}
	key := r.Application + "@" + r.Version
	s.mu.Lock()
	delete(s.owed, key)
	s.mu.Unlock()

	source := PathOf(r.Variant) + " of " + key
	q := store.New(s.Pool)
	row := store.UpsertEndpointDeclarationParams{ApplicationName: r.Application, Version: r.Version, ReadAt: time.Now().UTC()}
	var eps []Endpoint
	refuse := func(why string) {
		row.Refused = &why
		s.log().Warn("the endpoints of a release are not known", "application", r.Application, "version", r.Version, "reason", why)
	}
	// At the commit where it is known: the git host deletes the tag of a release that is held for long,
	// and a file that is missing for that reason would take the endpoints away (qits-5523).
	blob, err := s.GitHost.ReadBlob(ctx, r.Repo, cmp.Or(r.Commit, "refs/tags/"+r.Version), PathOf(r.Variant))
	var be *peers.BlobError
	switch {
	case err != nil && errors.As(err, &be) && be.Retryable:
		s.mu.Lock()
		if s.owed == nil {
			s.owed = map[string]Release{}
		}
		if r.askedSince.IsZero() {
			r.askedSince = time.Now()
		}
		if time.Since(r.askedSince) < readPatience {
			s.owed[key] = r
		}
		s.mu.Unlock()
		if had, err := q.GetEndpointDeclaration(ctx, store.GetEndpointDeclarationParams{ApplicationName: r.Application, Version: r.Version}); err == nil && !had.Unread {
			return
		}
		row.Unread = true
		refuse(source + " could not be read: " + err.Error())
	case err != nil:
		refuse(source + " could not be read: " + err.Error())
	case blob.Found:
		if eps, err = Parse(blob.Content, source); err != nil {
			refuse(err.Error())
			break
		}
		matchPublishes(eps, r.Publishes)
	}
	row.Endpoints, _ = json.Marshal(append([]Endpoint{}, withPublished(eps, r.Publishes)...))
	if err := q.UpsertEndpointDeclaration(ctx, row); err != nil {
		s.log().Warn("the endpoints of a release could not be stored", "application", r.Application, "version", r.Version, "error", err)
	}
}

func (s *Service) retryReads(ctx context.Context) {
	s.mu.Lock()
	owed := make([]Release, 0, len(s.owed))
	for _, r := range s.owed {
		owed = append(owed, r)
	}
	s.mu.Unlock()
	for _, r := range owed {
		s.Record(ctx, r)
	}
}

// Deploying is a release that is about to be deployed in one environment.
type Deploying struct {
	EnvironmentID, Application, Version, Project string
	// Predecessor is the application this deployment takes over from by a rename, or "".
	Predecessor string
	// Publishes are the ports the deployment opens.
	Publishes []spec.PublishSpec
}

// Declared is what is known of a release's endpoints before it is deployed.
type Declared struct {
	// Report says which endpoints are refused, and why, or that the file is; "" for nothing to say.
	Report string
	// Blocked is why the release must not be deployed, or "": it publishes a port that another
	// service has.
	Blocked string
}

// Declare stores the endpoints of a release before it is deployed, those that its application does
// not have yet as not deployed. After an error it is not known whether another service has a port.
func (s *Service) Declare(ctx context.Context, d Deploying) (Declared, error) {
	out, err := s.declare(ctx, d)
	if err != nil {
		s.log().Warn("the endpoints of a release could not be declared", "application", d.Application, "version", d.Version, "error", err)
	}
	return out, err
}

func (s *Service) declare(ctx context.Context, d Deploying) (Declared, error) {
	decl, err := store.New(s.Pool).GetEndpointDeclaration(ctx, store.GetEndpointDeclarationParams{ApplicationName: d.Application, Version: d.Version})
	known := err == nil && decl.Refused == nil // else the application keeps what it has
	if errors.Is(err, pgx.ErrNoRows) {
		if len(d.Publishes) == 0 {
			return Declared{}, nil
		}
		err = nil
	}
	if err != nil {
		return Declared{}, err
	}
	eps, err := decode(decl.Endpoints)
	if err != nil {
		return Declared{}, err
	}
	// What the deployment opens is what counts, whatever was read of the file.
	eps = withPublished(eps, d.Publishes)
	opened := withPublished(nil, d.Publishes)
	holders := s.publishers(ctx, d, eps)

	var out Declared
	err = domain.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		out = Declared{}
		var problems []string
		if decl.Refused != nil {
			problems = append(problems, *decl.Refused)
		}
		q := store.New(tx)
		if err := q.LockEndpoints(ctx); err != nil {
			return err
		}
		rows, err := q.ListEndpoints(ctx)
		if err != nil {
			return err
		}
		own := map[string]store.ListEndpointsRow{}
		var others []claim
		for _, r := range rows {
			switch {
			case r.EnvironmentID == d.EnvironmentID && r.ApplicationName == d.Application:
				own[claimOf(r).identity()] = r
			case r.EnvironmentID == d.EnvironmentID && r.ApplicationName == d.Predecessor:
			case r.Deployed && r.Refused == nil:
				others = append(others, claimOf(r))
			}
		}
		now := time.Now().UTC()
		declared := map[string]bool{}
		for _, ep := range eps {
			c := claim{Endpoint: ep, environmentID: d.EnvironmentID, project: d.Project, application: d.Application}
			id := c.identity()
			declared[id] = true
			row, had := own[id]
			taken := cmp.Or(c.refusedBy(others), holders[ep.Target])
			why := cmp.Or(ep.Refused, taken)
			if why != "" {
				problems = append(problems, why)
			}
			if !had {
				row.ID, row.DeclaredAt = ids.New().String(), now
			}
			if !row.Deployed { // else Reconcile decides it
				if err := q.UpsertEndpoint(ctx, c.params(row.ID, false, why, row.DeclaredAt)); err != nil {
					return err
				}
			}
			// Swarm would take a port of another service as soon as that one restarts.
			if out.Blocked == "" && taken != "" && slices.ContainsFunc(opened, ep.overlaps) {
				out.Blocked = "it publishes a port that another service has: " + taken
			}
		}
		if len(problems) > 0 {
			out.Report = "[endpoints refused: " + strings.Join(problems, "; ") + "]"
		}
		if !known {
			return nil
		}
		var gone []string
		for id, r := range own {
			if !r.Deployed && !declared[id] {
				gone = append(gone, r.ID)
			}
		}
		return deleteEndpoints(ctx, q, gone)
	})
	return out, err
}

// publishers is why a port of d cannot be: another service publishes it, whether it declares it as
// an endpoint or not. The deployment is what shows it: once it is live, it has the port.
func (s *Service) publishers(ctx context.Context, d Deploying, eps []Endpoint) map[string]string {
	if s.Published == nil || !slices.ContainsFunc(eps, func(e Endpoint) bool { return e.Kind == apigen.DeclaredEndpointKindPort.String() }) {
		return nil
	}
	published, unknown, ok := s.Published(ctx)
	if !ok {
		s.log().Warn("nodes-control did not say which ports are published, so a clash with one is not reported", "application", d.Application)
		return nil
	}
	if len(unknown) > 0 {
		s.log().Warn("nodes-control did not say which ports a service publishes, so a clash with one of those is not reported", "application", d.Application, "service", domain.UnknownNames(unknown))
	}
	out, own := map[string]string{}, map[string]bool{}
	for _, p := range published {
		if p.EnvironmentID == d.EnvironmentID && (p.Application == d.Application || d.Predecessor != "" && p.Application == d.Predecessor) {
			own[p.Port] = true
			continue
		}
		out[p.Port] = fmt.Sprintf("%s is already published by the service %s, and a port has one service", p.Port, p.Service)
	}
	for port := range own {
		delete(out, port)
	}
	return out
}

// Reconcile makes the deployed endpoints those that the deployed releases declare, and decides which
// application has each. It derives everything from the tables, so it can run at any time and settles
// what any path to a live, retired or renamed deployment has left.
func (s *Service) Reconcile(ctx context.Context) {
	s.retryReads(ctx)
	statements, err := s.reconcile(ctx)
	if err != nil {
		statements = nil
		if ctx.Err() == nil {
			s.log().Warn("the declared endpoints could not be brought up to date", "error", err)
		}
	}
	s.mu.Lock()
	s.statements = statements
	s.mu.Unlock()
}

func (s *Service) reconcile(ctx context.Context) (*Statements, error) {
	places, err := store.New(s.Pool).ListEndpointPlaces(ctx)
	if err != nil {
		return nil, err
	}
	deployed := map[Place]bool{}
	successors := map[Place]string{}
	unknown := map[Place]bool{} // their file was not read or is invalid: they keep what they have
	var claims []claim
	for _, p := range places {
		at := Place{p.EnvironmentID, p.ApplicationName}
		deployed[at] = true
		if p.Replaces != nil {
			successors[Place{p.EnvironmentID, *p.Replaces}] = p.ApplicationName
		}
		if p.Unread == nil || p.Refused != nil {
			unknown[at] = true // the ports it publishes are known all the same
		}
		eps, err := decode(p.Endpoints)
		if err != nil {
			return nil, err
		}
		if len(eps) == 0 {
			continue
		}
		project, err := s.Projects.Resolve(ctx, deref(p.ProjectID))
		if err != nil {
			s.log().Warn("the project of declared endpoints is not known", "application", p.ApplicationName, "environment", p.EnvironmentName, "error", err)
			unknown[at] = true
			continue
		}
		for _, ep := range eps {
			claims = append(claims, claim{Endpoint: ep, environmentID: p.EnvironmentID, environment: p.EnvironmentName, project: project.Slug, application: p.ApplicationName})
		}
	}

	oldHost := s.countOldHost(ctx, claims)
	var out *Statements
	err = domain.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		if err := q.LockEndpoints(ctx); err != nil {
			return err
		}
		rows, err := q.ListEndpoints(ctx)
		if err != nil {
			return err
		}
		claims := slices.Clone(claims) // the transaction may run again
		var had []claim
		known := map[string]store.ListEndpointsRow{}
		for _, r := range rows {
			c := claimOf(r)
			id := c.identity()
			known[id] = r
			if !r.Deployed {
				continue
			}
			at := Place{r.EnvironmentID, r.ApplicationName}
			if unknown[at] && !slices.ContainsFunc(claims, func(o claim) bool { return o.identity() == id }) {
				if c.Kind == apigen.DeclaredEndpointKindHttps.String() {
					c.Refused = "" // decided again below; a port keeps why its release does not publish it
				}
				claims = append(claims, c)
			}
			if to := successors[at]; to != "" && !deployed[at] {
				c.application = to
			}
			if r.Refused == nil {
				had = append(had, c)
			}
		}
		now := time.Now().UTC()
		for i := range claims {
			c := &claims[i]
			c.since = now
			if r, ok := known[c.identity()]; ok {
				c.since = r.DeclaredAt
			}
			c.same = slices.ContainsFunc(had, func(h claim) bool { return h.identity() == c.identity() })
			c.has = slices.ContainsFunc(had, c.covers)
		}
		sortClaims(claims)
		whys := s.decide(claims, nil, oldHost)
		var writes []store.UpsertEndpointParams
		wanted := map[string]bool{}
		for i, c := range claims {
			id, why := c.identity(), whys[i]
			r, ok := known[id]
			wanted[id] = true
			if ok && r.Deployed && deref(r.Refused) == why && deref(r.ContainerPort) == int32(c.ContainerPort) &&
				r.Access == c.AccessOf() && r.Issuer == c.Issuer && r.Contested == c.contested && r.OnDemand == c.OnDemand {
				continue
			}
			if !ok {
				r.ID = ids.New().String()
			}
			writes = append(writes, c.params(r.ID, true, why, c.since))
		}
		var gone []string
		for id, r := range known {
			if !wanted[id] && (r.Deployed || r.Retired) {
				gone = append(gone, r.ID)
			}
		}
		// What becomes free is written before what takes it: the unique indexes hold at every step.
		if err := deleteEndpoints(ctx, q, gone); err != nil {
			return err
		}
		slices.SortStableFunc(writes, func(a, b store.UpsertEndpointParams) int {
			switch {
			case (a.Refused == nil) == (b.Refused == nil):
				return 0
			case a.Refused != nil:
				return -1
			}
			return 1
		})
		for _, w := range writes {
			if err := q.UpsertEndpoint(ctx, w); err != nil {
				return err
			}
		}
		out = s.statementsOf(claims, whys, unknown)
		return nil
	})
	return out, err
}

// sortClaims puts what is public already first, then what was declared first.
func sortClaims(claims []claim) {
	slices.SortStableFunc(claims, func(a, b claim) int {
		return cmp.Or(first(a.same, b.same), first(a.has, b.has), a.since.Compare(b.since), cmp.Compare(a.application, b.application),
			cmp.Compare(a.Target, b.Target), cmp.Compare(a.identity(), b.identity()))
	})
}

// decide is why each of claims cannot be beside granted and those before it, "" when it can. It marks
// the paths that are contested.
func (s *Service) decide(claims, granted []claim, oldHost oldHostCookies) []string {
	granted = slices.Clone(granted)
	whys, taken := make([]string, len(claims)), make([]bool, len(claims))
	for i, c := range claims {
		why := c.Refused
		if why == "" {
			why = c.refusedBy(granted)
			taken[i] = why != ""
		}
		if why == "" {
			why = s.overGrant(c, granted)
		}
		if why == "" && !c.same { // what is public already keeps its place
			why = s.overLimit(c, granted, oldHost)
		}
		if why == "" {
			granted = append(granted, c)
		}
		whys[i] = why
	}
	// The public ingress may give a contested path to its claimant at any time, so it has to fit beside
	// everything that is granted.
	for i := range claims {
		c := &claims[i]
		c.contested = taken[i] && c.Kind == apigen.DeclaredEndpointKindHttps.String() &&
			s.overGrant(*c, granted) == "" && s.overLimit(*c, granted, oldHost) == ""
		if c.contested {
			granted = append(granted, *c)
		}
	}
	return whys
}

// claim is an endpoint of one application.
type claim struct {
	Endpoint
	environmentID, environment, project, application string

	same  bool      // the application already has exactly this one
	has   bool      // the application already has it, or what it lies within
	since time.Time // when it was first declared

	contested bool // refused only because another service of the project has an overlapping path
}

func first(a, b bool) int {
	switch {
	case a == b:
		return 0
	case a:
		return -1
	}
	return 1
}

func claimOf(r store.ListEndpointsRow) claim {
	return claim{
		Endpoint: Endpoint{Kind: r.Kind, Target: r.Target, Cookies: r.Cookies, Refused: deref(r.Refused), ContainerPort: int(deref(r.ContainerPort)),
			Access: accessOfRow(r.Access), Issuer: r.Issuer, OnDemand: r.OnDemand},
		environmentID: r.EnvironmentID, environment: r.EnvironmentName, project: r.ProjectSlug, application: r.ApplicationName,
		contested: r.Contested && r.Refused != nil,
	}
}

// identity is what makes it this endpoint, the unique constraint of pd_endpoint. A version is not
// part of it.
func (c claim) identity() string {
	return strings.Join([]string{c.environmentID, c.project, c.application, c.Kind, c.Target, strings.Join(c.Cookies, ",")}, "|")
}

// covers reports whether c lies within what its application already had. The cookies do not matter:
// they are nobody else's.
func (c claim) covers(had claim) bool {
	return had.environmentID == c.environmentID && had.project == c.project && had.application == c.application &&
		had.Kind == c.Kind && (had.Target == c.Target || c.Kind == apigen.DeclaredEndpointKindHttps.String() && strings.HasPrefix(c.Target, had.Target+"/"))
}

// refusedBy is why c cannot be beside the endpoints that other applications have, or "".
func (c claim) refusedBy(have []claim) string {
	for _, h := range have {
		sameService := h.environmentID == c.environmentID && h.application == c.application
		switch {
		case sameService || !c.overlaps(h.Endpoint):
		case c.Kind == apigen.DeclaredEndpointKindPort.String():
			return fmt.Sprintf("%s is already published by %s of the project %s in %s, and a port has one service", c.Target, h.application, h.project, h.environment)
		case h.environmentID == c.environmentID && h.project == c.project:
			return fmt.Sprintf("%s overlaps %s, which %s of the same project %s already has", c.Target, h.Target, h.application, h.project)
		}
	}
	return ""
}

func (c claim) params(id string, deployed bool, refused string, since time.Time) store.UpsertEndpointParams {
	p := store.UpsertEndpointParams{
		ID: id, EnvironmentID: c.environmentID, ProjectSlug: c.project, ApplicationName: c.application,
		Kind: c.Kind, Target: c.Target, Cookies: c.Cookies, Deployed: deployed, DeclaredAt: since,
		Access: c.AccessOf(), Issuer: c.Issuer, Contested: c.contested, OnDemand: c.OnDemand,
	}
	if p.Cookies == nil {
		p.Cookies = []string{}
	}
	if c.ContainerPort != 0 {
		port := int32(c.ContainerPort)
		p.ContainerPort = &port
	}
	if refused != "" {
		p.Refused = &refused
	}
	return p
}

func deleteEndpoints(ctx context.Context, q *store.Queries, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	return q.DeleteEndpoints(ctx, ids)
}

func decode(raw []byte) ([]Endpoint, error) {
	var eps []Endpoint
	if len(raw) == 0 {
		return nil, nil
	}
	if err := json.Unmarshal(raw, &eps); err != nil {
		return nil, fmt.Errorf("a stored endpoint declaration cannot be read: %w", err)
	}
	return eps, nil
}

// accessOfRow is the access of a stored row as an Endpoint has it, "" for open.
func accessOfRow(a string) string {
	if a == publicclaims.AccessKey {
		return a
	}
	return ""
}

func deref[T any](p *T) (v T) {
	if p != nil {
		v = *p
	}
	return v
}
