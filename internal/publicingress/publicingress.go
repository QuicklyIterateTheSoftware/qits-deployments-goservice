// Package publicingress is the deployer's side of the public ingress (qits-5006): the names that lead to
// it, and when it is deployed again.
//
// Which paths it serves is none of it: the ingress learns that from the certificate of each service
// (qits-5263). Its host is one per project, <project>.public.<domain>.
package publicingress

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/certs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/names"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/projects"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicmgmt"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

// Project is the project whose domain holds the public hosts.
const Project = "public"

// SessionLabel is the name under public.<domain> carrying the active public ingress IPv4 address(es),
// which services with public HTTPS endpoints resolve to maintain one session per ingress (qits-5943 / qits-5995).
const SessionLabel = "sessions.ingress"

// Host is the public host of a project's endpoints.
func Host(project, platformDomain string) string {
	return project + "." + Project + "." + platformDomain
}

// SessionHost is the DNS name carrying the active public ingress IPv4 address(es).
func SessionHost(platformDomain string) string {
	return SessionLabel + "." + Project + "." + platformDomain
}

// CertificateName covers every Host.
func CertificateName(platformDomain string) string { return Host("*", platformDomain) }

// CertificateNames are the names of the ingress's own certificate, which are also its served hosts.
// CertificateName stays the first: the health check of a service with TLS asks at the first name, and
// for a wildcard it asks on the plain port alone (swarm.buildHealthCmd).
func CertificateNames(platformDomain string) []string {
	return []string{CertificateName(platformDomain)}
}

// How long a change of the trust anchors waits for a further one before the ingress is deployed again,
// and at most. Each deployment is dark for seconds.
const (
	quietFor            = time.Minute
	waitMost            = 5 * time.Minute
	rolloutDedupeWindow = 30 * time.Minute
)

// Service has the names of the public hosts, and deploys the ingress again when the trust anchors changed.
type Service struct {
	Pool *db.Pool
	// Served are the endpoints that may be public (endpoints.Service.Served). Nothing else is.
	Served        func(ctx context.Context) ([]endpoints.Shown, error)
	Projects      *projects.Directory
	Domain        string
	Driver        *swarm.Driver
	Certs         *certs.Manager
	Artifacts     *peers.ArtifactsClient
	Mgmt          *publicmgmt.Client
	TrustAnchors  func() string
	QueueRedeploy func(ctx context.Context, app, envName, why string) error
	// SessionAddresses overrides the IPv4 addresses published under sessions.ingress.public.<domain>
	// when no public-ingress move is open (used in tests).
	SessionAddresses func(ctx context.Context, node string) ([]string, error)
	Log              *slog.Logger

	now      func() time.Time             // the tests' clock
	dial     func(name, host string) bool // the tests' answers
	mu       sync.Mutex
	rollouts map[string]*rollout // by environment and application
}

func (s *Service) log() *slog.Logger { return cmp.Or(s.Log, slog.Default()) }

var hostLabel = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// hostProjects are the slugs of the projects that have a public host, sorted: each has a served
// endpoint. After an error they are not known, which is not none.
//
// Only the platform's environment has public hosts: they carry no environment.
func (s *Service) hostProjects(ctx context.Context) ([]string, error) {
	envs, err := store.New(s.Pool).ListEnvironments(ctx)
	if err != nil {
		return nil, err
	}
	served, err := s.Served(ctx)
	if err != nil {
		return nil, err
	}
	slugs := map[string]bool{}
	for _, e := range served {
		if hostLabel.MatchString(e.ProjectSlug) && slices.ContainsFunc(envs, func(env store.PdEnvironment) bool { return env.Designated && env.Name == e.EnvironmentName }) {
			slugs[e.ProjectSlug] = true
		}
	}
	return slices.Sorted(maps.Keys(slugs)), nil
}

// aHost is one of the public hosts, "" when there is none.
func (s *Service) aHost(ctx context.Context) (string, error) {
	slugs, err := s.hostProjects(ctx)
	if err != nil || len(slugs) == 0 {
		return "", err
	}
	return Host(slugs[0], s.Domain), nil
}

// ingresses are the public ingresses that run. False while that is not known: also when there is none among the services
// that are known, and one in a silent swarm may be it.
func (s *Service) ingresses(ctx context.Context) ([]domain.LabelledService, bool) {
	services, dark, ok := s.Driver.ServicesInReach(ctx)
	found := slices.DeleteFunc(services, func(l domain.LabelledService) bool { return l.Label(domain.LabelPublicIngress) != "true" })
	return found, ok && (len(found) > 0 || len(dark) == 0)
}

// Running is a public host, "" when there is none, and whether an ingress is deployed at all. The ingress
// answers at each host that its certificate covers. After an error neither is known.
func (s *Service) Running(ctx context.Context) (host string, deployed bool, err error) {
	if _, ok, err := s.ActivePublicEndpoint(ctx); err != nil {
		return "", false, err
	} else if ok {
		host, err = s.aHost(ctx)
		return host, true, err
	}
	if s.Driver == nil {
		return "", false, nil
	}
	services, ok := s.ingresses(ctx)
	if !ok {
		return "", false, errors.New("nodes-control did not say which services there are")
	}
	if len(services) == 0 {
		return "", false, nil
	}
	host, err = s.aHost(ctx)
	return host, true, err
}

// List is the name source of the public hosts: in the project `public` one name for each project
// that has a served endpoint, plus sessions.ingress carrying the active public ingress IPv4s,
// and none in any other project. What is not known is an error.
func (s *Service) List(ctx context.Context, slug string) (names.List, error) {
	project, err := names.Resolve(ctx, s.Projects, slug)
	if err != nil {
		return names.List{}, err
	}
	out := names.List{Project: project.Slug, Names: []names.Name{}}
	if project.Slug != Project {
		return out, nil
	}
	if s.Domain == "" {
		return names.List{}, &names.Error{Code: apigen.NameSourceErrorCodeUnavailable, Message: "the platform domain is not configured"}
	}
	slugs, err := s.hostProjects(ctx)
	if err != nil {
		return names.List{}, err
	}
	node, err := store.New(s.Pool).GetPublicIngressNode(ctx)
	if err != nil {
		return names.List{}, err
	}
	for _, slug := range slugs {
		out.Names = append(out.Names, names.Name{Name: slug, Exposure: apigen.SourcedNameExposurePublic, Target: names.Target{CNAME: s.target(node)}})
	}
	sessionAddrs, err := s.sessionAddresses(ctx, node)
	if err != nil {
		return names.List{}, &names.Error{Code: apigen.NameSourceErrorCodeUnavailable, Message: "the addresses of sessions.ingress are not known: " + err.Error()}
	}
	if len(sessionAddrs) > 0 {
		out.Names = append(out.Names, names.Name{
			Name:     SessionLabel,
			Exposure: apigen.SourcedNameExposurePublic,
			Target:   names.Target{Addresses: sessionAddrs},
		})
	}
	return out, nil
}

// sessionAddresses returns the IPv4 address(es) to publish under sessions.ingress.public.<domain>.
// During a public-ingress move, both old and new IPv4s are published from registering through draining
// (and during rollback drain); ending publishes only the new IPv4; checking/starting/testing/removing
// publish only the old IPv4.
func (s *Service) sessionAddresses(ctx context.Context, node string) ([]string, error) {
	m, err := store.New(s.Pool).OpenMove(ctx)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	if err == nil && m.Kind == "public-ingress" {
		return moveSessionAddresses(m), nil
	}
	if s.SessionAddresses != nil {
		return s.SessionAddresses(ctx, node)
	}
	return s.nodeIPv4s(ctx, node)
}

func moveSessionAddresses(m store.PdMove) []string {
	dedup := func(addrs ...string) []string {
		var out []string
		for _, a := range addrs {
			a = strings.TrimSpace(a)
			if a != "" && !slices.Contains(out, a) {
				out = append(out, a)
			}
		}
		return out
	}
	switch m.Step {
	case "registering", "switching", "draining", "switching-back", "draining-back":
		return dedup(m.FromAddress, m.ToAddress)
	case "ending":
		return dedup(m.ToAddress)
	default:
		return dedup(m.FromAddress)
	}
}

// rollout is a change that a running ingress does not have yet.
type rollout struct {
	want           string
	first, changed time.Time
	next           time.Time // no redeploy for want before this
	tries          int       // how often want was deployed
}

// CheckRollout deploys the ingress again when it runs with other trust anchors than it would be handed
// now, or still has a table of the public endpoints. A new certificate does so on its own
// (certs.Manager), and what a service may publish never does. Changes of the anchors that come close
// together are one deployment. A table does not wait: the ingress admits a service by it. If that
// deployment fails, it is tried again after a minute, then after two, four and so on.
func (s *Service) CheckRollout(ctx context.Context) {
	s.CheckPublicEndpoint(ctx)
	if s.Driver == nil || s.QueueRedeploy == nil {
		return
	}
	services, ok := s.ingresses(ctx)
	if !ok || len(services) == 0 {
		return
	}
	envs, err := store.New(s.Pool).ListEnvironments(ctx)
	if err != nil {
		return
	}
	anchors := ""
	if s.TrustAnchors != nil {
		anchors = domain.TrustAnchorsDigest(strings.TrimSpace(s.TrustAnchors()))
	}
	now := time.Now()
	if s.now != nil {
		now = s.now()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rollouts == nil {
		s.rollouts = map[string]*rollout{}
	}
	for _, svc := range services {
		app, envID := svc.Label(domain.LabelAppName), svc.Label(domain.LabelEnvironment)
		i := slices.IndexFunc(envs, func(e store.PdEnvironment) bool { return e.ID == envID })
		if app == "" || i < 0 {
			continue
		}
		var why []string
		// A deployer from before qits-5263 handed the ingress a table and this label. Once no ingress has
		// it any more, this and the label can go.
		table := svc.Label(domain.LabelPublicEndpoints) != ""
		if table {
			why = append(why, "it still has the table of the public endpoints")
		}
		if anchors != "" && svc.Label(domain.LabelTrustAnchors) != anchors {
			why = append(why, "the trust anchors changed")
		}
		key := envID + "|" + app
		if len(why) == 0 {
			delete(s.rollouts, key)
			continue
		}
		want := fmt.Sprint(table, "|", anchors)
		r := s.rollouts[key]
		if r == nil {
			r = &rollout{want: want, first: now, changed: now}
			s.rollouts[key] = r
		}
		if r.want != want {
			r.want, r.changed, r.next, r.tries = want, now, time.Time{}, 0
		}
		if !table && now.Sub(r.changed) < quietFor && now.Sub(r.first) < waitMost || now.Before(r.next) {
			continue
		}
		if err := s.QueueRedeploy(ctx, app, envs[i].Name, strings.Join(why, " and ")); err != nil {
			r.next = now.Add(quietFor)
			s.log().Warn("the public ingress could not be deployed again; it is tried again", "application", app, "error", err)
			continue
		}
		again := rolloutDedupeWindow
		if table && r.tries < 5 {
			again = quietFor << r.tries
		}
		r.first, r.changed, r.next, r.tries = now, now, now.Add(again), r.tries+1
	}
}

// SetClock is for the tests.
func (s *Service) SetClock(now func() time.Time) { s.now = now }
