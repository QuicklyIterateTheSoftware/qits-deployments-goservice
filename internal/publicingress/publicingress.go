// Package publicingress is the deployer's side of the public ingress (qits-5006): the table of the
// endpoints it serves, the names that lead to it, and when it is deployed again.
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
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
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
	// Issuers are the principals of this host's endpoints whose release declares `issuer: true`,
	// sorted (qits-5197). The ingress takes download-key lines from these alone. Left out when there
	// is none: the released ingress refuses to start on a member it does not know (public-138), so a
	// table in which nothing is key or an issuer stays byte for byte what it was.
	Issuers []string `json:"issuers,omitempty"`
}

// Entry is one path prefix and the only service that may register it.
type Entry struct {
	Path        string   `json:"path"`
	Principal   string   `json:"principal"`
	Application string   `json:"application"`
	Environment string   `json:"environment"`
	Cookies     []string `json:"cookies"`
	// Access is key, or "" for open, which is left out like Issuers (qits-5197). A request that a
	// key path, or no path, covers needs a valid download key; the ingress takes the longest path a
	// request lies within.
	Access string `json:"access,omitempty"`
}

// Encode is the table as the ingress is handed it, and its digest.
func (t Table) Encode() (body, digest string) {
	raw, _ := json.Marshal(t)
	sum := sha256.Sum256(raw)
	return string(raw), hex.EncodeToString(sum[:])
}

// maxTable is what Linux takes as one string of an environment, 128 KiB with its name and the byte
// that ends it. A container with a longer one does not start.
const maxTable = 128<<10 - len(domain.EnvPublicEndpointTable+"=") - 1

// Check is why the ingress cannot be handed t, nil when it can.
func (t Table) Check() error {
	body, _ := t.Encode()
	if len(body) > maxTable {
		return fmt.Errorf("the table of the public ingress would be too large: %d bytes, at most %d. Shorter paths, or fewer ones, make it fit", len(body), maxTable)
	}
	return nil
}

// CheckServed is Check of the table with served, whatever their environment is.
func (s *Service) CheckServed(served []endpoints.Shown) error {
	return tableOf(served, s.Domain).Check()
}

// How long a change waits for further ones before the ingress is deployed again, and at most. Each
// deployment is dark for seconds. What is taken away does not wait.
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

	now      func() time.Time             // the tests' clock
	dial     func(name, host string) bool // the tests' answers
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
	return tableOf(slices.DeleteFunc(slices.Clone(served), func(e endpoints.Shown) bool {
		return !slices.ContainsFunc(envs, func(env store.PdEnvironment) bool { return env.Designated && env.Name == e.EnvironmentName })
	}), s.Domain), nil
}

func tableOf(served []endpoints.Shown, platformDomain string) Table {
	byProject := map[string][]Entry{}
	issuers := map[string][]string{}
	for _, e := range served {
		if !hostLabel.MatchString(e.ProjectSlug) {
			continue
		}
		principal := "application:" + e.ApplicationName
		byProject[e.ProjectSlug] = append(byProject[e.ProjectSlug], Entry{
			Path: e.Target, Principal: principal, Application: e.ApplicationName,
			Environment: e.EnvironmentName, Cookies: append([]string{}, slices.Sorted(slices.Values(e.Cookies))...),
			Access: publicclaims.KeyOnly(e.Access),
		})
		if e.Issuer && !slices.Contains(issuers[e.ProjectSlug], principal) {
			issuers[e.ProjectSlug] = append(issuers[e.ProjectSlug], principal)
		}
	}
	out := Table{Version: 1, Hosts: []HostEntries{}}
	for project, entries := range byProject {
		slices.SortFunc(entries, func(a, b Entry) int { return cmp.Compare(a.Path, b.Path) })
		out.Hosts = append(out.Hosts, HostEntries{Host: Host(project, platformDomain), Project: project, Endpoints: entries,
			Issuers: slices.Sorted(slices.Values(issuers[project]))})
	}
	slices.SortFunc(out.Hosts, func(a, b HostEntries) int { return cmp.Compare(a.Host, b.Host) })
	return out
}

func (s *Service) ingresses(ctx context.Context) ([]domain.LabelledService, bool) {
	services, ok := s.Driver.LabelledServices(ctx)
	return slices.DeleteFunc(slices.Clone(services), func(l domain.LabelledService) bool { return l.Label(domain.LabelPublicIngress) != "true" }), ok
}

// tableIn is the table that a running ingress was handed.
func (s *Service) tableIn(ctx context.Context, service string) (Table, error) {
	env, ok := s.Driver.InspectEnv(ctx, service)
	if !ok {
		return Table{}, fmt.Errorf("the environment of %s could not be read", service)
	}
	var t Table
	if err := json.Unmarshal([]byte(env[domain.EnvPublicEndpointTable]), &t); err != nil {
		return Table{}, fmt.Errorf("the table of %s could not be read: %w", service, err)
	}
	return t, nil
}

// Running is a host that the running ingress serves, "" when its table has none, and whether an ingress
// is deployed at all. After an error neither is known.
func (s *Service) Running(ctx context.Context) (host string, deployed bool, err error) {
	if s.Driver == nil {
		return "", false, nil
	}
	services, ok := s.ingresses(ctx)
	if !ok {
		return "", false, errors.New("docker did not list the services")
	}
	if len(services) == 0 {
		return "", false, nil
	}
	table, err := s.tableIn(ctx, services[0].Service)
	if err != nil {
		return "", true, err
	}
	if len(table.Hosts) > 0 {
		host = table.Hosts[0].Host
	}
	return host, true, nil
}

// Handed is every path that a running ingress serves. After an error it is not known.
func (s *Service) Handed(ctx context.Context) ([]endpoints.HandedPath, error) {
	if s.Driver == nil {
		return nil, nil
	}
	services, ok := s.ingresses(ctx)
	if !ok {
		return nil, errors.New("docker did not list the services")
	}
	var out []endpoints.HandedPath
	for _, svc := range services {
		t, err := s.tableIn(ctx, svc.Service)
		if err != nil {
			return nil, err
		}
		for _, h := range t.Hosts {
			for _, e := range h.Endpoints {
				out = append(out, endpoints.HandedPath{Environment: e.Environment, Project: h.Project, Application: e.Application, Path: e.Path, Cookies: e.Cookies})
			}
		}
	}
	return out, nil
}

// HandedPaths is Handed for the list of endpoints.
func (s *Service) HandedPaths(ctx context.Context) ([]endpoints.HandedPath, bool) {
	out, err := s.Handed(ctx)
	return out, err == nil
}

// takesAway reports whether have serves something that want does not. An endpoint with other cookies
// is another one. A path that becomes key takes away its being open, and an issuer that is no longer
// one takes away its keys: neither waits (qits-5197).
func takesAway(have, want Table) bool {
	keys := func(t Table) map[string]string {
		out := map[string]string{}
		for _, h := range t.Hosts {
			for _, e := range h.Endpoints {
				out[strings.Join([]string{h.Host, e.Path, e.Principal, e.Environment, strings.Join(e.Cookies, ",")}, "|")] = cmp.Or(e.Access, publicclaims.AccessOpen)
			}
			for _, i := range h.Issuers {
				out[h.Host+"|issuer|"+i] = ""
			}
		}
		return out
	}
	wanted := keys(want)
	for k, access := range keys(have) {
		if now, ok := wanted[k]; !ok || access == publicclaims.AccessOpen && now == publicclaims.AccessKey {
			return true
		}
	}
	// A new key path within an open one: until the ingress has it, the open one answers for it.
	for _, h := range want.Hosts {
		for _, e := range h.Endpoints {
			if e.Access == publicclaims.AccessKey && openIn(have, h.Host, e.Path) {
				return true
			}
		}
	}
	return false
}

// openIn reports whether the longest path of t on host that path lies within is open.
func openIn(t Table, host, path string) bool {
	best, open := "", false
	for _, h := range t.Hosts {
		if h.Host != host {
			continue
		}
		for _, e := range h.Endpoints {
			if (path == e.Path || strings.HasPrefix(path, strings.TrimSuffix(e.Path, "/")+"/")) && len(e.Path) > len(best) {
				best, open = e.Path, cmp.Or(e.Access, publicclaims.AccessOpen) == publicclaims.AccessOpen
			}
		}
	}
	return open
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
		return names.List{}, &names.Error{Code: apigen.NameSourceErrorCodeUnavailable, Message: "the platform domain is not configured"}
	}
	table, err := s.Table(ctx)
	if err != nil {
		return names.List{}, err
	}
	node, err := store.New(s.Pool).GetPublicIngressNode(ctx)
	if err != nil {
		return names.List{}, err
	}
	for _, h := range table.Hosts {
		out.Names = append(out.Names, names.Name{Name: h.Project, Exposure: apigen.SourcedNameExposurePublic, Target: names.Target{CNAME: s.target(node)}})
	}
	return out, nil
}

// rollout is a change that a running ingress does not have yet.
type rollout struct {
	want           string
	first, changed time.Time
	next           time.Time // no redeploy for want before this
	tries          int       // how often want was deployed
}

// CheckRollout deploys the ingress again when it runs with another table or other trust anchors than
// it would be handed now. A new certificate does so on its own (certs.Manager). Changes that come
// close together are one deployment, and any deployment of the ingress takes all of them. One that
// takes an endpoint away does not wait, and is tried again after a minute if it fails, then after two,
// four and so on.
func (s *Service) CheckRollout(ctx context.Context) {
	if s.Driver == nil || s.QueueRedeploy == nil {
		return
	}
	services, ok := s.ingresses(ctx)
	if !ok || len(services) == 0 {
		return
	}
	table, err := s.Table(ctx)
	if err != nil {
		s.log().Warn("the table of the public ingress is not known, so the ingress keeps the one it has", "error", err)
		return
	}
	if err := table.Check(); err != nil {
		s.log().Error("the public ingress keeps the table it has", "error", err)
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
		removal := false
		if svc.Label(domain.LabelPublicEndpoints) != digest {
			why = append(why, "the public endpoints changed")
			// One that cannot be read may serve what it should not.
			has, err := s.tableIn(ctx, svc.Service)
			removal = err != nil || takesAway(has, table)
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
			r.want, r.changed, r.next, r.tries = want, now, time.Time{}, 0
		}
		if !removal && now.Sub(r.changed) < quietFor && now.Sub(r.first) < waitMost || now.Before(r.next) {
			continue
		}
		if err := s.QueueRedeploy(ctx, app, envs[i].Name, strings.Join(why, " and ")); err != nil {
			r.next = now.Add(quietFor)
			s.log().Warn("the public ingress could not be deployed again; it is tried again", "application", app, "error", err)
			continue
		}
		again := time.Duration(publicclaims.RolloutDedupeWindow)
		if removal && r.tries < 5 {
			again = quietFor << r.tries
		}
		r.first, r.changed, r.next, r.tries = now, now, now.Add(again), r.tries+1
	}
}

// SetClock is for the tests.
func (s *Service) SetClock(now func() time.Time) { s.now = now }
