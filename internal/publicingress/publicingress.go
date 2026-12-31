// Package publicingress is the deployer's side of the public ingress (qits-5006 / qits-6061):
// the names that lead to it, and keeping its standalone public-endpoint machine in sync.
//
// Which paths it serves is none of it: the ingress learns that from the certificate of each service
// (qits-5263). Its host is one per project, <project>.public.<domain>.
package publicingress

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/certs"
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
func CertificateNames(platformDomain string) []string {
	return []string{CertificateName(platformDomain)}
}

// Service has the names of the public hosts and keeps the active public-endpoint host in sync.
type Service struct {
	Pool *db.Pool
	// Served are the endpoints that may be public (endpoints.Service.Served). Nothing else is.
	Served       func(ctx context.Context) ([]endpoints.Shown, error)
	Projects     *projects.Directory
	Domain       string
	Driver       *swarm.Driver
	Certs        *certs.Manager
	Artifacts    *peers.ArtifactsClient
	Mgmt         *publicmgmt.Client
	TrustAnchors func() string
	// SessionAddresses overrides the IPv4 addresses published under sessions.ingress.public.<domain>
	// when no public-ingress move is open (used in tests).
	SessionAddresses func(ctx context.Context, node string) ([]string, error)
	Log              *slog.Logger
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

// Running is a public host, "" when there is none, and whether an active public-endpoint ingress is deployed.
// The ingress answers at each host that its certificate covers. After an error neither is known.
func (s *Service) Running(ctx context.Context) (host string, deployed bool, err error) {
	_, ok, err := s.ActivePublicEndpoint(ctx)
	if err != nil || !ok {
		return "", false, err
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

// CheckRollout reconciles the active public-endpoint node for certificate renewals and trust-anchor updates.
func (s *Service) CheckRollout(ctx context.Context) {
	s.CheckPublicEndpoint(ctx)
}
