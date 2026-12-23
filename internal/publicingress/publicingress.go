// Package publicingress is the deployer's side of the public ingress (qits-5006): the table of the
// approved endpoints it serves, the names that lead to it, and when it is deployed again.
//
// The ingress is on no private network, so all it knows it is handed with its deployment. Its host
// is one per project, <project>.public.<domain>.
package publicingress

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/names"
	"qits.wohlben.eu/qits-deployments-goservice/internal/projects"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

// Project is the project whose domain holds the public hosts.
const Project = "public"

// Host is the public host of a project's endpoints.
func Host(project, platformDomain string) string {
	return project + "." + Project + "." + platformDomain
}

// CertificateName covers every Host.
func CertificateName(platformDomain string) string { return Host("*", platformDomain) }

// Table is what the ingress serves. No version is in it, so a release that changes no endpoint
// leaves its bytes as they are.
type Table struct {
	Version int           `json:"version"`
	Hosts   []HostEntries `json:"hosts"`
}

// HostEntries are the endpoints of one project.
type HostEntries struct {
	Host      string  `json:"host"`
	Project   string  `json:"project"`
	Endpoints []Entry `json:"endpoints"`
}

// Entry is one path prefix and the only service that may register it.
type Entry struct {
	Path        string   `json:"path"`
	Principal   string   `json:"principal"`
	Application string   `json:"application"`
	Environment string   `json:"environment"`
	Cookies     []string `json:"cookies"`
}

// Encode is the table as the ingress is handed it, and its digest.
func (t Table) Encode() (body, digest string) {
	raw, _ := json.Marshal(t)
	sum := sha256.Sum256(raw)
	return string(raw), hex.EncodeToString(sum[:])
}

// How long a change waits for further ones before the ingress is deployed again, and at most. Each
// deployment is dark for seconds.
const (
	quietFor = time.Minute
	waitMost = 5 * time.Minute
)

// Service builds the table and the names, and deploys the ingress again when the table changed.
type Service struct {
	Pool *db.Pool
	// Served are the endpoints that may be public (endpoints.Service.Served). Nothing else is.
	Served        func(ctx context.Context) ([]endpoints.Shown, error)
	Projects      *projects.Directory
	Domain        string
	Driver        *swarm.Driver
	TrustAnchors  func() string
	QueueRedeploy func(ctx context.Context, app, envName, why string) error
	Log           *slog.Logger

	now      func() time.Time // the tests' clock
	mu       sync.Mutex
	rollouts map[string]*rollout // by environment and application
}

func (s *Service) log() *slog.Logger { return cmp.Or(s.Log, slog.Default()) }

var hostLabel = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// Table is the table of now. After an error it is not known, which is not an empty one.
//
// Only the platform's environment has public hosts: they carry no environment.
func (s *Service) Table(ctx context.Context) (Table, error) {
	envs, err := store.New(s.Pool).ListEnvironments(ctx)
	if err != nil {
		return Table{}, err
	}
	served, err := s.Served(ctx)
	if err != nil {
		return Table{}, err
	}
	byProject := map[string][]Entry{}
	for _, e := range served {
		designated := slices.ContainsFunc(envs, func(env store.PdEnvironment) bool { return env.Designated && env.Name == e.EnvironmentName })
		if !designated || !hostLabel.MatchString(e.ProjectSlug) {
			continue
		}
		byProject[e.ProjectSlug] = append(byProject[e.ProjectSlug], Entry{
			Path: e.Target, Principal: "application:" + e.ApplicationName, Application: e.ApplicationName,
			Environment: e.EnvironmentName, Cookies: append([]string{}, slices.Sorted(slices.Values(e.Cookies))...),
		})
	}
	out := Table{Version: 1, Hosts: []HostEntries{}}
	for project, entries := range byProject {
		slices.SortFunc(entries, func(a, b Entry) int { return cmp.Compare(a.Path, b.Path) })
		out.Hosts = append(out.Hosts, HostEntries{Host: Host(project, s.Domain), Project: project, Endpoints: entries})
	}
	slices.SortFunc(out.Hosts, func(a, b HostEntries) int { return cmp.Compare(a.Host, b.Host) })
	return out, nil
}

// List is the name source of the public hosts: in the project `public` one name for each project
// that has an endpoint in the table, and none in any other project. What is not known is an error.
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
		return names.List{}, &names.Error{Code: names.CodeUnavailable, Message: "the platform domain is not configured"}
	}
	table, err := s.Table(ctx)
	if err != nil {
		return names.List{}, err
	}
	for _, h := range table.Hosts {
		out.Names = append(out.Names, names.Name{Name: h.Project, Exposure: names.Public, Target: names.Target{CNAME: names.NodeHost + "." + s.Domain}})
	}
	return out, nil
}

// rollout is a change that a running ingress does not have yet.
type rollout struct {
	want           string
	first, changed time.Time
	next           time.Time // no redeploy for want before this
}

// CheckRollout deploys the ingress again when it runs with another table or other trust anchors than
// it would be handed now. A new certificate does so on its own (certs.Manager). Changes that come
// close together are one deployment, and any deployment of the ingress takes all of them.
func (s *Service) CheckRollout(ctx context.Context) {
	if s.Driver == nil || s.QueueRedeploy == nil {
		return
	}
	services, ok := s.Driver.LabelledServices(ctx)
	if !ok {
		return
	}
	services = slices.DeleteFunc(slices.Clone(services), func(l domain.LabelledService) bool { return l.Label(domain.LabelPublicIngress) != "true" })
	if len(services) == 0 {
		return
	}
	table, err := s.Table(ctx)
	if err != nil {
		s.log().Warn("the table of the public ingress is not known, so the ingress keeps the one it has", "error", err)
		return
	}
	_, digest := table.Encode()
	envs, err := store.New(s.Pool).ListEnvironments(ctx)
	if err != nil {
		return
	}
	anchors := ""
	if s.TrustAnchors != nil {
		anchors = publicclaims.TrustAnchorsDigest(strings.TrimSpace(s.TrustAnchors()))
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
		if svc.Label(domain.LabelPublicEndpoints) != digest {
			why = append(why, "the public endpoints changed")
		}
		if anchors != "" && svc.Label(domain.LabelTrustAnchors) != anchors {
			why = append(why, "the trust anchors changed")
		}
		key := envID + "|" + app
		if len(why) == 0 {
			delete(s.rollouts, key)
			continue
		}
		want := digest + "|" + anchors
		r := s.rollouts[key]
		if r == nil {
			r = &rollout{want: want, first: now, changed: now}
			s.rollouts[key] = r
		}
		if r.want != want {
			r.want, r.changed, r.next = want, now, time.Time{}
		}
		if now.Sub(r.changed) < quietFor && now.Sub(r.first) < waitMost || now.Before(r.next) {
			continue
		}
		if err := s.QueueRedeploy(ctx, app, envs[i].Name, strings.Join(why, " and ")); err != nil {
			r.next = now.Add(quietFor)
			s.log().Warn("the public ingress could not be deployed again; it is tried again", "application", app, "error", err)
			continue
		}
		r.first, r.changed, r.next = now, now, now.Add(publicclaims.RolloutDedupeWindow)
	}
}

// SetClock is for the tests.
func (s *Service) SetClock(now func() time.Time) { s.now = now }
