// Package hostclaims enforces host uniqueness and preflight checks matching
// qits-deployments-service's HostClaims and HostPreflight.
package hostclaims

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/projects"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

// The shapes of the API, as docs/openapi.yml has them.
type (
	CheckResponse = apigen.HostCheckResponse
)

// LabelReader reads running services' labels from the runtime. unsaid are services of which it knows no label.
type LabelReader interface {
	LastSaid(ctx context.Context) (said []domain.LabelledService, unsaid []domain.UnknownService, ok bool)
}

// Deploying describes the labels a deployment is about to apply to a service.
type Deploying struct {
	Service         string
	EnvironmentID   string
	ApplicationName string
	// Project is the slug of the project it belongs to, "" when that is not known: its host is then
	// compared with those of every project.
	Project       string
	Exposure      spec.Exposure
	Hosts         []string
	Ingress       spec.Ingress
	PublicName    bool
	TakesHostFrom string
	RenamedFrom   string
}

var platformLabels = map[string]string{
	"registry": "qits-artifacts",
	"idp":      "qits-idp",
}

const (
	neverSharedHost = "idp"
	idpGoService    = "qits-idp-goservice"
)

// Checker validates host claims against running services and environments.
type Checker struct {
	Pool   *db.Pool
	Reader LabelReader
	// Projects finds the project of each application. Nil knows none, so a host may be claimed once
	// on the whole platform.
	Projects *projects.Directory
	Log      *slog.Logger
}

func (c *Checker) log() *slog.Logger {
	if c.Log != nil {
		return c.Log
	}
	return slog.Default()
}

// Clash returns a formatted refusal message "[<problem>; nothing was changed]" or "" when allowed.
func (c *Checker) Clash(ctx context.Context, deploying Deploying) string {
	refusals, ok := c.Refusals(ctx, deploying)
	if !ok {
		c.log().Warn("The services' labels could not be read; the hosts are not checked", "service", deploying.Service)
		return ""
	}
	if len(refusals) == 0 {
		return ""
	}
	problem := refusals[0]
	c.log().Error("service refused due to host clash", "service", deploying.Service, "problem", problem)
	return "[" + problem + "; nothing was changed]"
}

// Refusals returns the host problems deploying would ADD, and ok=false if labels could not be read.
func (c *Checker) Refusals(ctx context.Context, deploying Deploying) ([]string, bool) {
	if c.Reader == nil {
		return nil, false
	}
	current, unsaid, ok := c.Reader.LastSaid(ctx)
	if !ok {
		return nil, false
	}
	recorded, open, err := c.recorded(ctx, unsaid, deploying)
	if err != nil {
		c.log().Warn("the hosts on record could not be read", "error", err)
		return nil, false
	}
	has := slices.ContainsFunc(current, func(s domain.LabelledService) bool {
		return s.Service == deploying.Service && slices.Equal(splitCSV(s.Label(domain.LabelHosts)), deploying.Hosts)
	})
	if len(open) > 0 && len(deploying.Hosts) > 0 && !has {
		return []string{fmt.Sprintf("it is not known which host %s has, as its swarm says nothing and no deployment of it is on record, so `%s` may be taken", domain.UnknownNames(open), deploying.Hosts[0])}, true
	}
	current = append(current, recorded...)
	after := make([]domain.LabelledService, 0, len(current)+1)
	for _, other := range current {
		if other.Service == deploying.Service || isRetiredBy(other, deploying) {
			continue
		}
		after = append(after, other)
	}
	after = append(after, labelled(deploying))

	envNames, err := c.environmentNames(ctx)
	if err != nil {
		return nil, false
	}
	nameList := make([]string, 0, len(envNames))
	for _, n := range envNames {
		nameList = append(nameList, n)
	}

	slugs, err := c.projectSlugs(ctx, envNames)
	if err != nil {
		c.log().Warn("the projects of the running services could not be read", "error", err)
		return nil, false
	}
	claimsAfter := withProjects(ExtractClaims(after, envNames), slugs)
	for i, claim := range claimsAfter {
		if claim.Application == deploying.ApplicationName && claim.Environment == envNames[deploying.EnvironmentID] {
			claimsAfter[i].Project = deploying.Project
		}
	}
	added := Problems(claimsAfter, nameList, deploying.ApplicationName)
	if len(added) == 0 {
		return []string{}, true
	}
	already := Problems(withProjects(ExtractClaims(current, envNames), slugs), nameList, deploying.ApplicationName)
	alreadySet := make(map[string]bool, len(already))
	for _, p := range already {
		alreadySet[p] = true
	}
	var refusals []string
	for _, p := range added {
		if alreadySet[p] {
			c.log().Info("host problem already existed without this deployment", "problem", p, "service", deploying.Service)
			continue
		}
		refusals = append(refusals, p)
	}
	if refusals == nil {
		refusals = []string{}
	}
	return refusals, true
}

// recorded are the services of which the runtime says nothing as their last deployments have them: with their host, and
// without what lets two services share one. open are those without a deployment, whose host nobody knows.
func (c *Checker) recorded(ctx context.Context, unsaid []domain.UnknownService, deploying Deploying) (known []domain.LabelledService, open []domain.UnknownService, _ error) {
	for _, u := range unsaid {
		env, app, named := strings.Cut(u.Application, ":")
		if u.Service == deploying.Service || !u.MayBeIn(deploying.EnvironmentID) {
			continue
		}
		var rows []store.PdDeployment
		if named {
			var err error
			if rows, err = store.New(c.Pool).ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{ApplicationName: app, EnvironmentID: &env}); err != nil {
				return nil, nil, err
			}
		}
		i := slices.IndexFunc(rows, func(r store.PdDeployment) bool { return r.Status == "ACTIVE" || r.Status == "SCALED_TO_ZERO" })
		if i < 0 {
			open = append(open, u)
			continue
		}
		labels := map[string]string{domain.LabelAppName: app, domain.LabelEnvironment: env}
		if host := rows[i].BrowserHost; host != nil {
			labels[domain.LabelHosts] = *host
		}
		known = append(known, domain.LabelledService{Service: u.Service, Labels: labels})
	}
	return known, open, nil
}

// Check implements POST /deployments/api/host-claims/check (HostPreflight). project names the
// repository's project by id or slug; "" takes the one the application was deployed for before.
func (c *Checker) Check(ctx context.Context, repository, project, declaration string) (CheckResponse, error) {
	parsed, err := spec.Parse(declaration, ".config/qits/deployments.yml of "+repository)
	if err != nil {
		return CheckResponse{
			Application: repository,
			Problems:    []string{err.Error()},
		}, nil
	}
	appName := ApplicationName(repository, parsed)
	tiers, err := c.designatedEnvironments(ctx)
	if err != nil {
		return CheckResponse{}, err
	}
	problems := make([]string, 0)
	for _, tier := range tiers {
		slug, err := c.projectOf(ctx, project, appName, tier.ID)
		if errors.Is(err, projects.ErrUndetermined) {
			problems = append(problems, err.Error())
			continue
		}
		if err != nil {
			return CheckResponse{}, err
		}
		var hosts []string
		if parsed.Host != "" {
			hosts = []string{parsed.Host}
		}
		d := Deploying{
			Service:         domain.WireAlias(tier.Name, appName),
			EnvironmentID:   tier.ID,
			ApplicationName: appName,
			Project:         slug,
			Exposure:        parsed.Exposure,
			Hosts:           hosts,
			Ingress:         parsed.Ingress,
			PublicName:      parsed.PublicName,
			TakesHostFrom:   parsed.TakesHostFrom,
			RenamedFrom:     parsed.RenamedFrom,
		}
		refusals, ok := c.Refusals(ctx, d)
		if !ok {
			return CheckResponse{}, domain.ServiceUnavailable("the running services' labels could not be read; nothing was checked")
		}
		problems = append(problems, refusals...)
	}
	return CheckResponse{
		Application: appName,
		Problems:    problems,
	}, nil
}

// projectOf is the project a declaration is checked for. An application that names none and was
// never deployed has "": its host must then be free in every project.
func (c *Checker) projectOf(ctx context.Context, named, application, environmentID string) (string, error) {
	if c.Projects == nil {
		return "", nil
	}
	if strings.TrimSpace(named) != "" {
		p, err := c.Projects.Resolve(ctx, named)
		return p.Slug, err
	}
	p, err := c.Projects.OfApplication(ctx, application, environmentID)
	if errors.Is(err, projects.ErrUndetermined) {
		return "", nil
	}
	return p.Slug, err
}

// projectSlugs is the project of each deployed application, by claimKey.
func (c *Checker) projectSlugs(ctx context.Context, envNames map[string]string) (map[string]string, error) {
	if c.Projects == nil {
		return nil, nil
	}
	places, err := c.Projects.OfPlaces(ctx)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(places))
	for place, slug := range places {
		if env := envNames[place.EnvironmentID]; env != "" {
			out[claimKey(env, place.Application)] = slug
		}
	}
	return out, nil
}

func claimKey(environment, application string) string { return environment + "\n" + application }

func withProjects(claims []HostClaim, slugs map[string]string) []HostClaim {
	for i, claim := range claims {
		claims[i].Project = slugs[claimKey(claim.Environment, claim.Application)]
	}
	return claims
}

// ApplicationName derives the deployed application name from repository and spec.
func ApplicationName(releasedName string, s spec.Spec) string {
	if s.Application != "" {
		return s.Application
	}
	return releasedName
}

func (c *Checker) environmentNames(ctx context.Context) (map[string]string, error) {
	envs, err := store.New(c.Pool).ListEnvironments(ctx)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(envs))
	for _, e := range envs {
		out[e.ID] = e.Name
	}
	return out, nil
}

func (c *Checker) designatedEnvironments(ctx context.Context) ([]store.PdEnvironment, error) {
	envs, err := store.New(c.Pool).ListEnvironments(ctx)
	if err != nil {
		return nil, err
	}
	var out []store.PdEnvironment
	for _, e := range envs {
		if e.Designated {
			out = append(out, e)
			break
		}
	}
	return out, nil
}

// HostClaim represents one application's host claim in one environment.
type HostClaim struct {
	Environment   string
	Application   string
	Project       string // its slug, "" when not known
	Host          string
	Direct        bool
	TakesHostFrom string
}

// sameProject reports whether two claims compete for a host. One whose project is not known
// competes with every other.
func sameProject(a, b HostClaim) bool {
	return a.Project == b.Project || a.Project == "" || b.Project == ""
}

func linked(a, b HostClaim, host string) bool {
	if !a.Direct || !b.Direct {
		return false
	}
	if host == neverSharedHost {
		pair := (a.Application == "qits-idp" && b.Application == idpGoService) ||
			(b.Application == "qits-idp" && a.Application == idpGoService)
		if !pair {
			return false
		}
	}
	return a.Application == b.TakesHostFrom || b.Application == a.TakesHostFrom
}

// ExtractClaims extracts one HostClaim per (environment, application) matching HostClaims.hostClaims.
func ExtractClaims(services []domain.LabelledService, envNames map[string]string) []HostClaim {
	seen := make(map[string]bool)
	var out []HostClaim
	for _, svc := range ordered(services, envNames) {
		app := svc.Label(domain.LabelAppName)
		if app == "" {
			continue
		}
		hosts := splitCSV(svc.Label(domain.LabelHosts))
		env := environmentOf(svc, app, envNames)
		if len(hosts) == 0 || env == "" {
			continue
		}
		key := claimKey(env, app)
		if seen[key] {
			continue
		}
		seen[key] = true
		direct := svc.Label(domain.LabelExposure) == string(spec.ExposurePrivate) && isDirect(svc)
		takesHostFrom := ""
		if direct {
			takesHostFrom = svc.Label(domain.LabelTakesHostFrom)
		}
		out = append(out, HostClaim{
			Environment:   env,
			Application:   app,
			Host:          hosts[0],
			Direct:        direct,
			TakesHostFrom: takesHostFrom,
		})
	}
	return out
}

// Problems computes host claim problems naming application, matching HostClaims.problems byte-for-byte.
func Problems(claims []HostClaim, environmentNames []string, application string) []string {
	envs := make(map[string]bool, len(environmentNames))
	for _, n := range environmentNames {
		if trimmed := strings.ToLower(strings.TrimSpace(n)); trimmed != "" {
			envs[trimmed] = true
		}
	}
	all := slices.Clone(claims)
	slices.SortFunc(all, func(a, b HostClaim) int {
		return strings.Compare(a.Application, b.Application)
	})
	byApp := make(map[string]HostClaim, len(all))
	for _, claim := range all {
		if claim.Host != "" {
			key := claim.Environment + "\n" + strings.ToLower(strings.TrimSpace(claim.Host)) + "\n" + claim.Application
			byApp[key] = claim
		}
	}
	claimed := make(map[string][]HostClaim) // the first claim of each project
	var found []string
	for _, app := range all {
		raw := strings.TrimSpace(app.Host)
		if raw == "" {
			continue
		}
		host := strings.ToLower(raw)
		name := app.Application
		ours := name == application
		if ours && envs[host] {
			found = append(found, fmt.Sprintf("the host `%s` of %s is an environment name, whose door it would hide", host, name))
		}
		owner, hasOwner := platformLabels[host]
		isPlatformOwner := hasOwner && (owner == name || (host == "idp" && name == idpGoService))
		var besideOwner bool
		if hasOwner {
			if ownerClaim, ok := byApp[app.Environment+"\n"+host+"\n"+owner]; ok {
				besideOwner = linked(app, ownerClaim, host)
			}
		}
		if ours && hasOwner && !isPlatformOwner && !besideOwner {
			found = append(found, fmt.Sprintf("the host `%s` is %s's platform name, and %s claims it", host, owner, name))
		}
		key := app.Environment + "\n" + host
		known := false
		for _, first := range claimed[key] {
			if !sameProject(first, app) {
				continue
			}
			known = known || first.Project == app.Project
			incumbent := first.Application
			if incumbent != name && !linked(first, app, host) && (ours || incumbent == application) {
				found = append(found, fmt.Sprintf("the %s host `%s` is claimed by both %s and %s", app.Environment, host, incumbent, name))
			}
		}
		if !known {
			claimed[key] = append(claimed[key], app)
		}
	}
	return found
}

func isRetiredBy(other domain.LabelledService, deploying Deploying) bool {
	pred := strings.TrimSpace(deploying.RenamedFrom)
	if pred == "" {
		return false
	}
	return pred == other.Label(domain.LabelAppName) && deploying.EnvironmentID == other.Label(domain.LabelEnvironment)
}

func labelled(d Deploying) domain.LabelledService {
	exp := d.Exposure
	if exp == "" {
		exp = spec.ExposurePublic
	}
	labels := map[string]string{
		domain.LabelAppName:  d.ApplicationName,
		domain.LabelExposure: string(exp),
	}
	if d.EnvironmentID != "" {
		labels[domain.LabelEnvironment] = d.EnvironmentID
	}
	if len(d.Hosts) > 0 {
		labels[domain.LabelHosts] = strings.Join(d.Hosts, ",")
	}
	if d.Ingress != "" {
		labels[domain.LabelIngress] = string(d.Ingress)
	}
	if d.PublicName {
		labels[domain.LabelPublicName] = "true"
	}
	if d.TakesHostFrom != "" {
		labels[domain.LabelTakesHostFrom] = d.TakesHostFrom
	}
	return domain.LabelledService{Service: d.Service, Labels: labels}
}

func ordered(services []domain.LabelledService, envNames map[string]string) []domain.LabelledService {
	sorted := slices.Clone(services)
	slices.SortFunc(sorted, func(a, b domain.LabelledService) int {
		return strings.Compare(a.Service, b.Service)
	})
	var byAlias, others []domain.LabelledService
	for _, svc := range sorted {
		app := svc.Label(domain.LabelAppName)
		env := environmentOf(svc, app, envNames)
		if app != "" && env != "" && domain.WireAlias(env, app) == svc.Service {
			byAlias = append(byAlias, svc)
		} else {
			others = append(others, svc)
		}
	}
	return append(byAlias, others...)
}

func isDirect(svc domain.LabelledService) bool {
	return strings.EqualFold(svc.Label(domain.LabelIngress), "direct") &&
		!strings.EqualFold(svc.Label(domain.LabelPublicName), "true")
}

func environmentOf(svc domain.LabelledService, app string, envNames map[string]string) string {
	if id := svc.Label(domain.LabelEnvironment); id != "" {
		if name, ok := envNames[id]; ok {
			return name
		}
	}
	if app != "" {
		suffix := "-" + app
		if strings.HasSuffix(svc.Service, suffix) && len(svc.Service) > len(suffix) {
			return svc.Service[:len(svc.Service)-len(suffix)]
		}
	}
	return ""
}

func splitCSV(v string) []string {
	if strings.TrimSpace(v) == "" {
		return nil
	}
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
