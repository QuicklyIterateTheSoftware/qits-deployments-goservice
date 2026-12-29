package egress

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

// GrantTableDTO matches Java's EgressGrantTableDto byte-for-byte.
type GrantTableDTO struct {
	Version int64        `json:"version"`
	Routes  []GrantRoute `json:"routes"`
	Refused []Refused    `json:"refused"`
}

// ShownTable is the table as GET /egress-grants answers it.
type ShownTable struct {
	Version int64          `json:"version"`
	Routes  []ShownRoute   `json:"routes"`
	Refused []ShownRefused `json:"refused"`
	// RefusedText is Refused as lines for a person; nil when nothing is refused.
	RefusedText *string `json:"refusedText"`
}

// ShownRoute is a route in the GET /egress-grants response.
type ShownRoute struct {
	GrantRoute
}

// ShownRefused is a refused declaration with the slug of the project that its principal is.
type ShownRefused struct {
	Refused
	ProjectSlug *string `json:"projectSlug"`
}

// GrantRoute is one effective egress route in the table.
type GrantRoute struct {
	Principal       string         `json:"principal"`
	Application     *string        `json:"application"`
	Environment     *string        `json:"environment"`
	DeployedVersion *string        `json:"deployedVersion"`
	Name            string         `json:"name"`
	Target          string         `json:"target"`
	Secret          *string        `json:"secret"`
	Inject          *string        `json:"inject"`
	Methods         []string       `json:"methods"`
	ProjectSlug     *string        `json:"projectSlug,omitempty"`
	Probe           *string        `json:"probe,omitempty"`
	Token           *TokenMetadata `json:"token,omitempty"`
}

// Refused is one declaration that failed parsing/validation.
type Refused struct {
	Principal       string  `json:"principal"`
	Application     *string `json:"application"`
	DeployedVersion *string `json:"deployedVersion"`
	Reason          string  `json:"reason"`
}

type tableContent struct {
	Routes  []GrantRoute `json:"routes"`
	Refused []Refused    `json:"refused"`
}

// ProjectGrants holds the parsed routes or refusal for one project wrapper.
type ProjectGrants struct {
	// ProjectID is in the principal and in the route names that qits-egress knows the project by.
	ProjectID       string
	Slug            string
	DeployedVersion *string
	Routes          []Route
	Refused         *string
}

// Service owns egress declaration recording, project wrapper polling, grant table assembly,
// pushing to qits-egress, and secret-change redeploy debouncing.
type Service struct {
	Pool             *db.Pool
	GitHost          *peers.GitHostClient
	Projects         *peers.ProjectsClient
	Egress           *peers.EgressClient
	ProjectPollEvery time.Duration
	SecretDebounce   time.Duration
	QueueRedeploy    func(ctx context.Context, app, envName, why string) error
	Log              *slog.Logger

	mu             sync.Mutex
	answered       bool
	lastProjectRun time.Time
	projectGrants  map[string]ProjectGrants // by the project's slug
	pushFailing    bool
	owedSecrets    map[string]owedSecret
}

type owedSecret struct {
	keys      map[string]bool
	lastWrite time.Time
	// queued counts the redeploys asked for since lastWrite, and nextQueue is when another may be:
	// one that failed is repeated, but not on every tick.
	queued    int
	nextQueue time.Time
}

func (s *Service) log() *slog.Logger {
	if s.Log != nil {
		return s.Log
	}
	return slog.Default()
}

// Record fetches and persists .config/qits/egress[.variant].yml at refs/tags/<version>. Never fails a deploy.
func (s *Service) Record(ctx context.Context, ref peers.RepositoryRef, appName, version, variant string) {
	if s.GitHost == nil || appName == "" || version == "" {
		return
	}
	path := ".config/qits/egress.yml"
	if variant != "" {
		path = ".config/qits/egress." + variant + ".yml"
	}
	id := appName + "@" + version
	blob, err := s.GitHost.ReadBlob(ctx, ref, "refs/tags/"+version, path)
	if err != nil {
		var be *peers.BlobError
		if errors.As(err, &be) && be.Retryable {
			if _, getErr := store.New(s.Pool).GetEgressDeclaration(ctx, id); getErr == nil {
				return // keep existing row on retryable outage
			}
		}
		reason := err.Error()
		_ = store.New(s.Pool).UpsertEgressDeclaration(ctx, store.UpsertEgressDeclarationParams{
			ID:              id,
			ApplicationName: appName,
			Version:         version,
			Routes:          nil,
			Refused:         &reason,
			ReadAt:          time.Now().UTC(),
		})
		return
	}
	if !blob.Found {
		_ = store.New(s.Pool).UpsertEgressDeclaration(ctx, store.UpsertEgressDeclarationParams{
			ID:              id,
			ApplicationName: appName,
			Version:         version,
			Routes:          []byte("[]"),
			Refused:         nil,
			ReadAt:          time.Now().UTC(),
		})
		return
	}
	routes, parseErr := ParseApplication(blob.Content, path+" of "+appName+"@"+version)
	if parseErr != nil {
		reason := parseErr.Error()
		_ = store.New(s.Pool).UpsertEgressDeclaration(ctx, store.UpsertEgressDeclarationParams{
			ID:              id,
			ApplicationName: appName,
			Version:         version,
			Routes:          nil,
			Refused:         &reason,
			ReadAt:          time.Now().UTC(),
		})
		return
	}
	raw, _ := json.Marshal(routes)
	_ = store.New(s.Pool).UpsertEgressDeclaration(ctx, store.UpsertEgressDeclarationParams{
		ID:              id,
		ApplicationName: appName,
		Version:         version,
		Routes:          raw,
		Refused:         nil,
		ReadAt:          time.Now().UTC(),
	})
}

// RefreshProjectsIfDue polls project wrapper egress.yml files at ProjectPollEvery cadence.
func (s *Service) RefreshProjectsIfDue(ctx context.Context) {
	if s.Projects == nil || s.GitHost == nil {
		return
	}
	every := s.ProjectPollEvery
	if every <= 0 {
		every = 60 * time.Second
	}
	s.mu.Lock()
	due := !s.answered || time.Since(s.lastProjectRun) >= every
	s.mu.Unlock()
	if !due {
		return
	}

	projects, err := s.Projects.ListProjects(ctx)
	if err != nil {
		s.log().Warn("failed listing projects for egress grants", "error", err)
		return
	}
	ids, err := s.projectIDs(ctx, projects)
	if err != nil {
		s.log().Warn("the egress grants of the projects stay as they are", "error", err)
		return
	}
	s.mu.Lock()
	prev := maps.Clone(s.projectGrants)
	s.mu.Unlock()
	// A project that was made again under its slug has nothing of the deleted one.
	maps.DeleteFunc(prev, func(slug string, was ProjectGrants) bool { return was.ProjectID != ids[slug] })

	next := make(map[string]ProjectGrants, len(projects))
	for _, slug := range projects {
		wrapper, err := s.GitHost.ProjectWrapper(ctx, slug)
		if err != nil {
			existing, had := prev[slug]
			if !had && errors.Is(err, peers.ErrNoRepositories) {
				continue // a new project, whose repositories are not made yet
			}
			s.log().Warn("failed reading project wrapper for egress grants", "project", slug, "error", err)
			if !had {
				// Without the error, which is in the log: a new text is a new version of the table.
				msg := "the project's wrapper repository could not be read, so its routes are not known"
				existing = ProjectGrants{ProjectID: ids[slug], Slug: slug, Refused: &msg}
			}
			next[slug] = existing
			continue
		}
		// Kept as read, with nothing in it: what cannot be read later is then no news.
		nothing := ProjectGrants{ProjectID: ids[slug], Slug: slug}
		if wrapper == "" {
			next[slug] = nothing
			continue
		}
		ref := peers.RepositoryRef{ProjectID: slug, RepoName: wrapper}
		blob, err := s.GitHost.ReadBlob(ctx, ref, "refs/heads/main", ".config/qits/egress.yml")
		if err != nil {
			var be *peers.BlobError
			if errors.As(err, &be) && be.Retryable {
				if existing, ok := prev[slug]; ok {
					next[slug] = existing
					continue
				}
			}
			msg := err.Error()
			next[slug] = ProjectGrants{ProjectID: ids[slug], Slug: slug, Refused: &msg}
			continue
		}
		if !blob.Found {
			next[slug] = nothing
			continue
		}
		var shortSha *string
		if blob.CommitSha != "" {
			sh := blob.CommitSha
			if len(sh) > 12 {
				sh = sh[:12]
			}
			shortSha = &sh
		}
		routes, parseErr := ParseProject(blob.Content, ".config/qits/egress.yml of project "+slug, slug)
		if parseErr != nil {
			msg := parseErr.Error()
			next[slug] = ProjectGrants{ProjectID: ids[slug], Slug: slug, DeployedVersion: shortSha, Refused: &msg}
			continue
		}
		next[slug] = ProjectGrants{ProjectID: ids[slug], Slug: slug, DeployedVersion: shortSha, Routes: routes}
	}

	s.mu.Lock()
	s.projectGrants = next
	s.answered = true
	s.lastProjectRun = time.Now()
	s.mu.Unlock()
}

// projectIDs is the id of each of these projects, by its slug, from its lifecycle events. It is an
// error when one is not known yet: without that project's routes, qits-egress would cut it off.
func (s *Service) projectIDs(ctx context.Context, slugs []string) (map[string]string, error) {
	q := store.New(s.Pool)
	ids := make(map[string]string, len(slugs))
	for _, slug := range slugs {
		row, err := q.FindProject(ctx, slug)
		switch {
		case errors.Is(err, pgx.ErrNoRows), err == nil && (!row.Present || row.ProjectID == ""):
			return nil, fmt.Errorf("no event of the project %s was read yet, so its id is not known", slug)
		case err != nil:
			return nil, fmt.Errorf("the project %s could not be read: %w", slug, err)
		}
		ids[slug] = row.ProjectID
	}
	return ids, nil
}

// Current builds (or returns unchanged cached) the GrantTableDTO matching EgressGrantTables.current.
func (s *Service) Current(ctx context.Context) (GrantTableDTO, error) {
	s.mu.Lock()
	answered := s.answered
	s.mu.Unlock()
	if !answered {
		s.RefreshProjectsIfDue(ctx)
	}
	q := store.New(s.Pool)
	envs, err := q.ListEnvironments(ctx)
	if err != nil {
		return GrantTableDTO{}, err
	}
	envNames := make(map[string]string, len(envs))
	for _, e := range envs {
		envNames[e.ID] = e.Name
	}
	actives, err := q.ListActiveDeployments(ctx)
	if err != nil {
		return GrantTableDTO{}, err
	}
	// Dedupe to newest by seq per (environmentId, applicationName).
	latest := map[string]store.PdDeployment{}
	for _, d := range actives {
		envKey := ""
		if d.EnvironmentID != nil {
			envKey = *d.EnvironmentID
		}
		k := envKey + "\n" + d.ApplicationName
		if cur, ok := latest[k]; !ok || seqVal(d.Seq) > seqVal(cur.Seq) {
			latest[k] = d
		}
	}

	declIDs := make([]string, 0, len(latest))
	for _, d := range latest {
		if d.Version != nil && *d.Version != "" {
			declIDs = append(declIDs, d.ApplicationName+"@"+*d.Version)
		}
	}
	declMap := map[string]store.PdEgressDeclaration{}
	if len(declIDs) > 0 {
		decls, err := q.ListEgressDeclarationsByIDs(ctx, declIDs)
		if err != nil {
			return GrantTableDTO{}, err
		}
		for _, dec := range decls {
			declMap[dec.ID] = dec
		}
	}

	routes := make([]GrantRoute, 0)
	refused := make([]Refused, 0)
	seenRefused := map[string]bool{}

	for _, d := range latest {
		if d.Version == nil || *d.Version == "" {
			continue
		}
		id := d.ApplicationName + "@" + *d.Version
		dec, ok := declMap[id]
		if !ok {
			continue
		}
		appCopy := d.ApplicationName
		verCopy := *d.Version
		if dec.Refused != nil {
			if !seenRefused[dec.ID] {
				seenRefused[dec.ID] = true
				refused = append(refused, Refused{
					Principal:       "application:" + appCopy,
					Application:     &appCopy,
					DeployedVersion: &verCopy,
					Reason:          *dec.Refused,
				})
			}
			continue
		}
		var parsed []Route
		if len(dec.Routes) > 0 {
			_ = json.Unmarshal(dec.Routes, &parsed)
		}
		var envPtr *string
		if d.EnvironmentID != nil {
			if n, ok := envNames[*d.EnvironmentID]; ok {
				nc := n
				envPtr = &nc
			}
		}
		for _, r := range parsed {
			routes = append(routes, GrantRoute{
				Principal:       "application:" + appCopy,
				Application:     &appCopy,
				Environment:     envPtr,
				DeployedVersion: &verCopy,
				Name:            r.Name,
				Target:          r.Target,
				Secret:          r.Secret,
				Inject:          r.Inject,
				Methods:         r.Methods,
				Probe:           r.Probe,
				Token:           r.Token,
			})
		}
	}

	s.mu.Lock()
	projSnapshot := make([]ProjectGrants, 0, len(s.projectGrants))
	for _, pg := range s.projectGrants {
		projSnapshot = append(projSnapshot, pg)
	}
	s.mu.Unlock()

	for _, pg := range projSnapshot {
		if pg.Refused != nil {
			refused = append(refused, Refused{
				Principal:       "project:" + pg.ProjectID,
				Application:     nil,
				DeployedVersion: pg.DeployedVersion,
				Reason:          *pg.Refused,
			})
			continue
		}
		var projSlugPtr *string
		if pg.Slug != "" {
			sc := pg.Slug
			projSlugPtr = &sc
		}
		for _, r := range pg.Routes {
			if r.ForApplication != nil && *r.ForApplication != "" {
				fa := *r.ForApplication
				routes = append(routes, GrantRoute{
					Principal:       "application:" + fa,
					Application:     &fa,
					Environment:     nil,
					DeployedVersion: pg.DeployedVersion,
					Name:            "project-" + pg.ProjectID + "-" + r.Name,
					Target:          r.Target,
					Secret:          r.Secret,
					Inject:          r.Inject,
					Methods:         r.Methods,
					ProjectSlug:     projSlugPtr,
					Probe:           r.Probe,
					Token:           r.Token,
				})
			} else {
				routes = append(routes, GrantRoute{
					Principal:       "project:" + pg.ProjectID,
					Application:     nil,
					Environment:     nil,
					DeployedVersion: pg.DeployedVersion,
					Name:            r.Name,
					Target:          r.Target,
					Secret:          r.Secret,
					Inject:          r.Inject,
					Methods:         r.Methods,
					ProjectSlug:     projSlugPtr,
					Probe:           r.Probe,
					Token:           r.Token,
				})
			}
		}
	}

	slices.SortFunc(routes, func(a, b GrantRoute) int {
		if c := compareNullStrings(a.Environment, b.Environment); c != 0 {
			return c
		}
		if c := strings.Compare(a.Principal, b.Principal); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	slices.SortFunc(refused, func(a, b Refused) int {
		if c := strings.Compare(a.Principal, b.Principal); c != 0 {
			return c
		}
		return compareNullStrings(a.DeployedVersion, b.DeployedVersion)
	})

	contentRaw, _ := json.Marshal(tableContent{Routes: routes, Refused: refused})
	sum := sha256.Sum256(contentRaw)
	hash := hex.EncodeToString(sum[:])

	now := time.Now().UTC().Truncate(time.Millisecond)
	stored, err := q.GetEgressGrantTable(ctx)
	if err == nil && stored.ContentHash == hash {
		var dto GrantTableDTO
		if json.Unmarshal(stored.Body, &dto) == nil {
			return dto, nil
		}
	}
	var prevVer *int64
	if err == nil {
		v := stored.Version
		prevVer = &v
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return GrantTableDTO{}, err
	}
	nextVer := NextTableVersion(prevVer, now)
	dto := GrantTableDTO{
		Version: nextVer,
		Routes:  routes,
		Refused: refused,
	}
	body, _ := json.Marshal(dto)
	if err := q.UpsertEgressGrantTable(ctx, store.UpsertEgressGrantTableParams{
		Version:     nextVer,
		ContentHash: hash,
		Body:        body,
		BuiltAt:     now,
	}); err != nil {
		return GrantTableDTO{}, err
	}
	return dto, nil
}

// Shown is the table for a reader: only the grants of principal, or all when it is "", with what
// was refused as a text. A project's principal is found by its id or its slug.
func (s *Service) Shown(ctx context.Context, principal string) (ShownTable, error) {
	// Read before and after, so that a project that a refresh takes away meanwhile has its slug too.
	slugs := s.projectSlugs()
	table, err := s.Current(ctx)
	if err != nil {
		return ShownTable{}, err
	}
	maps.Copy(slugs, s.projectSlugs())
	if named, ok := strings.CutPrefix(principal, "project:"); ok {
		for id, slug := range slugs {
			if slug == named && slugs[named] == "" {
				principal = "project:" + id
			}
		}
	}
	out := ShownTable{Version: table.Version, Routes: []ShownRoute{}, Refused: []ShownRefused{}}
	slugOf := func(principal string) *string {
		if slug := slugs[strings.TrimPrefix(principal, "project:")]; slug != "" {
			return &slug
		}
		return nil
	}
	for _, r := range table.Routes {
		if principal == "" || r.Principal == principal {
			if r.ProjectSlug == nil {
				r.ProjectSlug = slugOf(r.Principal)
			}
			out.Routes = append(out.Routes, ShownRoute{GrantRoute: r})
		}
	}
	for _, r := range table.Refused {
		if principal == "" || r.Principal == principal {
			out.Refused = append(out.Refused, ShownRefused{Refused: r, ProjectSlug: slugOf(r.Principal)})
		}
	}
	if len(out.Refused) > 0 {
		var text strings.Builder
		text.WriteString("Refused:")
		for _, r := range out.Refused {
			who := r.Principal
			if r.ProjectSlug != nil {
				who = "project:" + *r.ProjectSlug
			}
			text.WriteString("\n" + who)
			if r.DeployedVersion != nil {
				text.WriteString(" at " + *r.DeployedVersion)
			}
			text.WriteString(": " + strings.Join(strings.Fields(r.Reason), " "))
		}
		shown := text.String()
		out.RefusedText = &shown
	}
	return out, nil
}

// projectSlugs is the slug of each project whose wrapper was read, by the project's id.
func (s *Service) projectSlugs() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]string, len(s.projectGrants))
	for _, p := range s.projectGrants {
		out[p.ProjectID] = p.Slug
	}
	return out
}

// Reconcile polls projects, pushes updated grant table to qits-egress, and settles secret redeploys.
func (s *Service) Reconcile(ctx context.Context) {
	s.RefreshProjectsIfDue(ctx)
	defer s.settleSecretRedeploys(ctx)

	table, err := s.Current(ctx)
	if err != nil {
		s.log().Warn("failed building egress grant table", "error", err)
		return
	}
	s.mu.Lock()
	ready := s.answered
	s.mu.Unlock()
	if !ready || s.Egress == nil {
		return
	}
	held, found, err := s.Egress.HeldVersion(ctx)
	if err != nil {
		s.warnPush("could not read held egress grant table version", err)
		return
	}
	if !found || held != table.Version {
		raw, _ := json.Marshal(table)
		stored, newer, err := s.Egress.PutGrantTable(ctx, raw)
		if err != nil {
			s.warnPush("could not push egress grant table", err)
			return
		}
		if !stored && newer > 0 {
			s.log().Debug("qits-egress holds a newer grant table version", "ours", table.Version, "held", newer)
		}
	}
	s.mu.Lock()
	s.pushFailing = false
	s.mu.Unlock()
}

func (s *Service) warnPush(msg string, err error) {
	s.mu.Lock()
	already := s.pushFailing
	s.pushFailing = true
	s.mu.Unlock()
	if !already {
		s.log().Warn(msg, "error", err)
	}
}

// NotifySettingChanged records owed redeploys for qits-egress-goservice QITS_EGRESS_SECRET_* writes/deletes.
func (s *Service) NotifySettingChanged(appName, envName, key string) {
	if appName != "qits-egress-goservice" || !strings.HasPrefix(key, "QITS_EGRESS_SECRET_") {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.owedSecrets == nil {
		s.owedSecrets = map[string]owedSecret{}
	}
	entry := s.owedSecrets[envName]
	if entry.keys == nil {
		entry.keys = map[string]bool{}
	}
	entry.keys[key] = true
	entry.lastWrite = time.Now().UTC().Truncate(time.Microsecond)
	entry.queued, entry.nextQueue = 0, time.Time{}
	s.owedSecrets[envName] = entry
}

// settleSecretRedeploys redeploys qits-egress for its changed secrets. A change is settled only by a
// deployment made after it that is ACTIVE: a queued redeploy may still be refused or fail.
func (s *Service) settleSecretRedeploys(ctx context.Context) {
	if s.QueueRedeploy == nil {
		return
	}
	debounce := s.SecretDebounce
	if debounce <= 0 {
		debounce = 10 * time.Second
	}
	now := time.Now().UTC()
	s.mu.Lock()
	due := map[string]owedSecret{}
	for env, entry := range s.owedSecrets {
		if !now.Before(entry.lastWrite.Add(debounce)) {
			due[env] = entry
		}
	}
	s.mu.Unlock()

	for envName, entry := range due {
		env, err := store.New(s.Pool).GetEnvironmentByName(ctx, envName)
		if errors.Is(err, pgx.ErrNoRows) {
			s.clearOwedSecret(envName)
			continue
		}
		if err != nil {
			continue
		}
		deps, err := store.New(s.Pool).ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{
			ApplicationName: "qits-egress-goservice",
			EnvironmentID:   &env.ID,
		})
		if err != nil {
			continue
		}
		absorbed, busy := false, false
		for _, d := range deps {
			switch d.Status {
			case "ACTIVE":
				absorbed = absorbed || !d.CreatedAt.Before(entry.lastWrite)
			case "QUEUED", "STARTING":
				busy = true
			}
		}
		if absorbed {
			s.clearOwedSecret(envName)
			continue
		}
		if busy || now.Before(entry.nextQueue) {
			continue
		}
		if err := s.QueueRedeploy(ctx, "qits-egress-goservice", envName, "The egress secret change"); err != nil {
			// Nothing serves here that could be redeployed: the next deployment reads the settings.
			var refused *domain.HTTPError
			if errors.As(err, &refused) && (refused.Status == http.StatusConflict || refused.Status == http.StatusNotFound) {
				s.log().Debug("no live qits-egress to redeploy for a changed secret", "environment", envName, "error", err)
			} else {
				s.log().Warn("the redeploy of qits-egress for a changed secret could not be queued; the next tick tries again", "environment", envName, "error", err)
				continue
			}
			s.clearOwedSecret(envName)
			continue
		}
		s.mu.Lock()
		if cur, ok := s.owedSecrets[envName]; ok && cur.lastWrite.Equal(entry.lastWrite) {
			cur.nextQueue = now.Add(domain.RedeployBackoff(domain.RefusedRedeployRetry, cur.queued))
			cur.queued++
			s.owedSecrets[envName] = cur
		}
		s.mu.Unlock()
	}
}

func (s *Service) clearOwedSecret(envName string) {
	s.mu.Lock()
	delete(s.owedSecrets, envName)
	s.mu.Unlock()
}

// NextTableVersion computes max(1, epochMillis) monotonically above stored.
func NextTableVersion(stored *int64, builtAt time.Time) int64 {
	floor := builtAt.Truncate(time.Millisecond).UnixMilli()
	if floor < 1 {
		floor = 1
	}
	if stored != nil && *stored+1 > floor {
		return *stored + 1
	}
	return floor
}

func seqVal(p *int64) int64 {
	if p == nil {
		return -1 << 62
	}
	return *p
}

func compareNullStrings(a, b *string) int {
	if a == nil && b == nil {
		return 0
	}
	if a == nil {
		return -1
	}
	if b == nil {
		return 1
	}
	return strings.Compare(*a, *b)
}
