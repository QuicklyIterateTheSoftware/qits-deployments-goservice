package egress

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

const hetznerYAML = `version: 1
routes:
  - name: hetzner                       # the first path segment at the gateway
    target: https://api.hetzner.cloud
    secret: HETZNER_DNS
    inject: bearer
    methods: [PUT, GET, DELETE, POST]
  - name: projects
    target: platform:projects
    methods:
      - GET
`

const (
	projectA = "7d0c8a4e-4b1f-4c3e-9a51-0e2f3c4d5e6f"
	projectB = "9e8d7c6b-5a4f-4e3d-8c2b-1a0f9e8d7c6b"
	wrapper  = "qits-qits"
	commit   = "0f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c"
)

const projectGrantsYAML = `version: 1
routes:
  - name: github
    target: https://api.github.com
    secret: GITHUB_READ
    inject: bearer
    methods: [GET, HEAD, CONNECT]
  - name: portal
    target: https://portal.example.com
    secret: SESSION
    inject: cookie:sid
    methods: [GET]
`

func vp(s string) *string { return &s }

func mainBlob(slug, repo string) string {
	return blobKey(slug+"/"+repo, "refs/heads/main", ".config/qits/egress.yml")
}

func tagBlob(app, version, path string) string {
	return blobKey(app, "refs/tags/"+version, path)
}

// --- Record and Current: PdEgressGrantApiTest, store side ---------------------------------------

func TestAnActiveReleaseGrantsTheRoutesItsFileDeclaresInTheDossiersShape(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	g := newFakeGitHost(t)
	envID := insertEnv(t, pool, "egress-dev")
	app, version := "egress-app", "2026.1201.101010"
	g.blob(tagBlob(app, version, ".config/qits/egress.yml"), fakeBlob{body: hetznerYAML})
	s := &Service{Pool: pool, GitHost: gitHostClient(g)}

	s.Record(ctx, peers.RepositoryRef{RepoID: app}, app, version, "")
	insertDeployment(t, pool, app, &envID, &version, "ACTIVE", time.Now().UTC())

	table, err := s.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if table.Version <= 0 || len(table.Routes) != 2 || len(table.Refused) != 0 {
		t.Fatalf("table %+v", table)
	}
	want := GrantRoute{
		Principal: "application:" + app, Application: vp(app), Environment: vp("egress-dev"),
		DeployedVersion: vp(version), Name: "hetzner", Target: "https://api.hetzner.cloud",
		Secret: vp("HETZNER_DNS"), Inject: vp("bearer"), Methods: []string{"DELETE", "GET", "POST", "PUT"},
	}
	if !reflect.DeepEqual(table.Routes[0], want) {
		t.Fatalf("route %+v, want %+v", table.Routes[0], want)
	}
	// A platform route carries no secret and no injection: both keys are there, and null.
	raw, _ := json.Marshal(table.Routes[1])
	if !strings.Contains(string(raw), `"secret":null`) || !strings.Contains(string(raw), `"inject":null`) ||
		table.Routes[1].Target != "platform:projects" || !reflect.DeepEqual(table.Routes[1].Methods, []string{"GET"}) {
		t.Fatalf("platform route %s", raw)
	}
}

func TestAVariantReadsItsOwnEgressFile(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	g := newFakeGitHost(t)
	envID := insertEnv(t, pool, "egress-var")
	app, version := "egress-var", "2026.1201.101014"
	variantApp := app + "-private"
	quietApp := app + "-quiet"
	g.blob(tagBlob(app, version, ".config/qits/egress.yml"), fakeBlob{body: "version: 1\nroutes:\n  - name: projects\n    target: platform:projects\n    methods: [GET]\n"})
	g.blob(tagBlob(app, version, ".config/qits/egress.private.yml"), fakeBlob{body: hetznerYAML})
	s := &Service{Pool: pool, GitHost: gitHostClient(g)}
	ref := peers.RepositoryRef{RepoID: app}

	s.Record(ctx, ref, app, version, "")
	s.Record(ctx, ref, variantApp, version, "private")
	s.Record(ctx, ref, quietApp, version, "quiet") // no egress.quiet.yml: no routes, no refusal
	for _, a := range []string{app, variantApp, quietApp} {
		insertDeployment(t, pool, a, &envID, vp(version), "ACTIVE", time.Now().UTC())
	}
	if g.readsOf(tagBlob(app, version, ".config/qits/egress.quiet.yml")) != 1 {
		t.Fatal("the variant's own file was not asked")
	}

	table, err := s.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, r := range table.Routes {
		got = append(got, r.Principal+" "+r.Name)
	}
	want := []string{
		"application:" + app + " projects",
		"application:" + variantApp + " hetzner",
		"application:" + variantApp + " projects",
	}
	if !reflect.DeepEqual(got, want) || len(table.Refused) != 0 {
		t.Fatalf("got %v refused %+v", got, table.Refused)
	}
}

func TestAReleaseWhoseEgressFileIsMalformedIsListedRefusedOnce(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	g := newFakeGitHost(t)
	dev := insertEnv(t, pool, "egress-bad-dev")
	prod := insertEnv(t, pool, "egress-bad-prod")
	app, version := "egress-bad", "2026.1201.101011"
	g.blob(tagBlob(app, version, ".config/qits/egress.yml"), fakeBlob{body: "version: 1\nroutes:\n  - name: plain\n    target: http://example.com\n    secret: X\n    inject: bearer\n    methods: [GET]\n"})
	s := &Service{Pool: pool, GitHost: gitHostClient(g)}
	s.Record(ctx, peers.RepositoryRef{RepoID: app}, app, version, "")
	insertDeployment(t, pool, app, &dev, vp(version), "ACTIVE", time.Now().UTC())
	insertDeployment(t, pool, app, &prod, vp(version), "ACTIVE", time.Now().UTC())

	table, err := s.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(table.Routes) != 0 || len(table.Refused) != 1 {
		t.Fatalf("table %+v", table)
	}
	r := table.Refused[0]
	if r.Principal != "application:"+app || *r.Application != app || *r.DeployedVersion != version ||
		!strings.Contains(r.Reason, "http://example.com") || !strings.HasPrefix(r.Reason, ".config/qits/egress.yml of "+app+"@"+version) {
		t.Fatalf("refused %+v", r)
	}
	shown, err := s.Shown(ctx, "")
	if err != nil || len(shown.Refused) != 1 || shown.Refused[0].ProjectSlug != nil {
		t.Fatalf("an application's refusal names no project: %+v, %v", shown.Refused, err)
	}
}

func TestAReleaseWithNoEgressFileGrantsNothingAndRefusesNothing(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	g := newFakeGitHost(t)
	envID := insertEnv(t, pool, "egress-none")
	s := &Service{Pool: pool, GitHost: gitHostClient(g)}
	s.Record(ctx, peers.RepositoryRef{RepoID: "egress-none"}, "egress-none", "2026.1201.101012", "")
	insertDeployment(t, pool, "egress-none", &envID, vp("2026.1201.101012"), "ACTIVE", time.Now().UTC())

	dec, err := store.New(pool).GetEgressDeclaration(ctx, "egress-none@2026.1201.101012")
	if err != nil || string(dec.Routes) != "[]" || dec.Refused != nil {
		t.Fatalf("declaration %+v %v", dec, err)
	}
	table, err := s.Current(ctx)
	if err != nil || len(table.Routes) != 0 || len(table.Refused) != 0 {
		t.Fatalf("table %+v %v", table, err)
	}
}

func TestRecordGitHostFailures(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	g := newFakeGitHost(t)
	s := &Service{Pool: pool, GitHost: gitHostClient(g)}
	q := store.New(pool)
	app := "egress-flaky"
	ref := peers.RepositoryRef{ProjectID: "proj", RepoName: app}
	key := func(v string) string { return blobKey("proj/"+app, "refs/tags/"+v, ".config/qits/egress.yml") }

	// A retryable outage with nothing recorded yet records the refusal.
	g.blob(key("1.0.0"), fakeBlob{status: http.StatusServiceUnavailable})
	s.Record(ctx, ref, app, "1.0.0", "")
	dec, err := q.GetEgressDeclaration(ctx, app+"@1.0.0")
	if err != nil || dec.Refused == nil || !strings.Contains(*dec.Refused, "503") {
		t.Fatalf("declaration %+v %v", dec, err)
	}

	// A retryable outage keeps a row already recorded.
	g.blob(key("1.0.1"), fakeBlob{body: hetznerYAML})
	s.Record(ctx, ref, app, "1.0.1", "")
	g.blob(key("1.0.1"), fakeBlob{status: http.StatusTooManyRequests})
	s.Record(ctx, ref, app, "1.0.1", "")
	dec, err = q.GetEgressDeclaration(ctx, app+"@1.0.1")
	if err != nil || dec.Refused != nil || !strings.Contains(string(dec.Routes), "hetzner") {
		t.Fatalf("declaration %+v %v", dec, err)
	}

	// A non-retryable answer replaces it with the refusal.
	g.blob(key("1.0.1"), fakeBlob{status: http.StatusBadRequest, body: "bad rev"})
	s.Record(ctx, ref, app, "1.0.1", "")
	dec, err = q.GetEgressDeclaration(ctx, app+"@1.0.1")
	if err != nil || dec.Refused == nil || !strings.Contains(*dec.Refused, "bad rev") || dec.Routes != nil {
		t.Fatalf("declaration %+v %v", dec, err)
	}

	// Nothing to read: no git host, no application or no version records nothing.
	(&Service{Pool: pool}).Record(ctx, ref, app, "2.0.0", "")
	s.Record(ctx, ref, "", "2.0.0", "")
	s.Record(ctx, ref, app, "", "")
	if _, err := q.GetEgressDeclaration(ctx, app+"@2.0.0"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("expected no row, got %v", err)
	}
}

func TestCurrentReadsTheNewestActiveDeploymentPerPlace(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	g := newFakeGitHost(t)
	dev := insertEnv(t, pool, "dev")
	app := "egress-newest"
	s := &Service{Pool: pool, GitHost: gitHostClient(g)}
	g.blob(tagBlob(app, "1.0.0", ".config/qits/egress.yml"), fakeBlob{body: "version: 1\nroutes:\n  - name: old\n    target: platform:a\n    methods: [GET]\n"})
	g.blob(tagBlob(app, "1.0.1", ".config/qits/egress.yml"), fakeBlob{body: "version: 1\nroutes:\n  - name: new\n    target: platform:a\n    methods: [GET]\n"})
	s.Record(ctx, peers.RepositoryRef{RepoID: app}, app, "1.0.0", "")
	s.Record(ctx, peers.RepositoryRef{RepoID: app}, app, "1.0.1", "")
	insertDeployment(t, pool, app, &dev, vp("1.0.0"), "ACTIVE", time.Now().UTC())
	insertDeployment(t, pool, app, &dev, vp("1.0.1"), "ACTIVE", time.Now().UTC())
	// Grants nothing: no version, a version never recorded, an environment no longer listed.
	insertDeployment(t, pool, "egress-unversioned", &dev, nil, "ACTIVE", time.Now().UTC())
	insertDeployment(t, pool, "egress-unrecorded", &dev, vp("9.9.9"), "ACTIVE", time.Now().UTC())
	// The same release outside any environment is granted with no environment.
	insertDeployment(t, pool, app, nil, vp("1.0.0"), "ACTIVE", time.Now().UTC())
	ghost := "no-such-environment"
	insertDeployment(t, pool, app, &ghost, vp("1.0.1"), "ACTIVE", time.Now().UTC())

	table, err := s.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, r := range table.Routes {
		env := "<nil>"
		if r.Environment != nil {
			env = *r.Environment
		}
		got = append(got, env+" "+r.Name)
	}
	want := []string{"<nil> new", "<nil> old", "dev new"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("routes %v, want %v", got, want)
	}
}

func TestTheVersionMovesOnlyWhenTheContentDoes(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	g := newFakeGitHost(t)
	s := &Service{Pool: pool, GitHost: gitHostClient(g)}
	before := time.Now().UnixMilli()

	empty, err := s.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if empty.Version < before {
		t.Fatalf("version %d is not the build instant (>= %d)", empty.Version, before)
	}
	again, _ := s.Current(ctx)
	if again.Version != empty.Version {
		t.Fatalf("nothing changed, yet %d became %d", empty.Version, again.Version)
	}

	envID := insertEnv(t, pool, "egress-ver")
	app, version := "egress-ver", "2026.1201.101013"
	g.blob(tagBlob(app, version, ".config/qits/egress.yml"), fakeBlob{body: hetznerYAML})
	s.Record(ctx, peers.RepositoryRef{RepoID: app}, app, version, "")
	insertDeployment(t, pool, app, &envID, vp(version), "ACTIVE", time.Now().UTC())

	withRoutes, _ := s.Current(ctx)
	if withRoutes.Version <= empty.Version {
		t.Fatalf("the content changed: %d after %d", withRoutes.Version, empty.Version)
	}
	still, _ := s.Current(ctx)
	if still.Version != withRoutes.Version || len(still.Routes) != 2 {
		t.Fatalf("stored table not answered: %+v", still)
	}
}

func TestNextTableVersion(t *testing.T) {
	at := time.Date(2025, 11, 25, 9, 0, 0, 999_999, time.UTC)
	ms := at.Truncate(time.Millisecond).UnixMilli()
	if got := NextTableVersion(nil, at); got != ms {
		t.Fatalf("first table: %d, want %d", got, ms)
	}
	older := ms - 5
	if got := NextTableVersion(&older, at); got != ms {
		t.Fatalf("stored below the clock: %d, want %d", got, ms)
	}
	ahead := ms + 10
	if got := NextTableVersion(&ahead, at); got != ms+11 {
		t.Fatalf("stored ahead of the clock: %d, want %d", got, ms+11)
	}
	same := ms
	if got := NextTableVersion(&same, at); got != ms+1 {
		t.Fatalf("stored at the clock: %d, want %d", got, ms+1)
	}
	if got := NextTableVersion(nil, time.Unix(-100, 0)); got != 1 {
		t.Fatalf("before the epoch: %d, want 1", got)
	}
}

func TestSortHelpers(t *testing.T) {
	if seqVal(nil) >= 0 {
		t.Fatal("a missing seq sorts below every real one")
	}
	one := int64(1)
	if seqVal(&one) != 1 {
		t.Fatal("seq value")
	}
	a, b := "a", "b"
	for _, c := range []struct {
		x, y *string
		want int
	}{{nil, nil, 0}, {nil, &a, -1}, {&a, nil, 1}, {&a, &b, -1}, {&b, &a, 1}, {&a, &a, 0}} {
		if got := compareNullStrings(c.x, c.y); got != c.want {
			t.Errorf("compareNullStrings(%v, %v) = %d, want %d", c.x, c.y, got, c.want)
		}
	}
}

// --- EgressGrantTablesTest: project routes in the table ------------------------------------------

func TestProjectForRouteEmitsApplicationPrincipalWhileOrdinaryRouteStaysOnProject(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	parsed, err := ParseProject(`version: 1
routes:
  - name: github-mirror
    target: https://github.com/org/repo.git
    secret: GITHUB_MIRROR
    inject: basic:x-access-token
    methods: [POST, GET]
    for: application:qits-githost-goservice
  - name: github
    target: https://api.github.com
    secret: GITHUB_READ
    inject: bearer
    methods: [GET, HEAD]
`, "egress.yml of project qits", "qits")
	if err != nil {
		t.Fatal(err)
	}
	s := &Service{Pool: pool, answered: true, projectGrants: map[string]ProjectGrants{
		"qits": {ProjectID: projectA, Slug: "qits", DeployedVersion: vp("0f1e2d3c4b5a"), Routes: parsed},
	}}
	table, err := s.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(table.Refused) != 0 || len(table.Routes) != 2 {
		t.Fatalf("table %+v", table)
	}
	wantFor := GrantRoute{
		Principal: "application:qits-githost-goservice", Application: vp("qits-githost-goservice"),
		DeployedVersion: vp("0f1e2d3c4b5a"), Name: "project-" + projectA + "-github-mirror",
		Target: "https://github.com/org/repo.git", Secret: vp("PROJECT_QITS_GITHUB_MIRROR"),
		Inject: vp("basic:x-access-token"), Methods: []string{"GET", "POST"},
		ProjectSlug: vp("qits"),
	}
	wantProject := GrantRoute{
		Principal: "project:" + projectA, DeployedVersion: vp("0f1e2d3c4b5a"), Name: "github",
		Target: "https://api.github.com", Secret: vp("PROJECT_QITS_GITHUB_READ"), Inject: vp("bearer"),
		Methods: []string{"GET", "HEAD"},
		ProjectSlug: vp("qits"),
	}
	if !reflect.DeepEqual(table.Routes[0], wantFor) || !reflect.DeepEqual(table.Routes[1], wantProject) {
		t.Fatalf("routes %+v", table.Routes)
	}
}

func TestAReaderSeesTheGrantsOfOnePrincipal(t *testing.T) {
	routes := func(name string) []Route {
		return []Route{{Name: name, Target: "https://api.example.com", Methods: []string{"GET"}}}
	}
	reason := "bad\n  yaml"
	s := &Service{Pool: testPool(t), answered: true, projectGrants: map[string]ProjectGrants{
		"alpha": {ProjectID: projectA, Slug: "alpha", Routes: routes("a")},
		"beta":  {ProjectID: projectB, Slug: "beta", DeployedVersion: vp("bbbb"), Refused: &reason},
	}}
	refused := "Refused:\nproject:beta at bbbb: bad yaml"
	for principal, want := range map[string]struct {
		routes  int
		refused *string
	}{
		"":                     {1, &refused},
		"project:alpha":        {1, nil},
		"project:" + projectA:  {1, nil},
		"project:beta":         {0, &refused},
		"project:nobody":       {0, nil},
		"application:" + "app": {0, nil},
	} {
		got, err := s.Shown(context.Background(), principal)
		if err != nil {
			t.Fatal(err)
		}
		if len(got.Routes) != want.routes || !reflect.DeepEqual(got.RefusedText, want.refused) || (len(got.Refused) > 0) != (want.refused != nil) {
			t.Errorf("%q: %+v", principal, got)
		}
		for _, r := range got.Routes {
			if r.Principal != "project:"+projectA || *r.ProjectSlug != "alpha" {
				t.Errorf("%q: %+v", principal, r)
			}
		}
		for _, r := range got.Refused {
			if r.Principal != "project:"+projectB || r.ProjectSlug == nil || *r.ProjectSlug != "beta" {
				t.Errorf("%q: refused %+v", principal, r)
			}
		}
	}
}

func TestTwoProjectsTargetingSameApplicationGetDistinctPrefixedNamesBesideAppOwnRoutes(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	yaml := `version: 1
routes:
  - name: mirror
    target: https://github.com/org/repo.git
    secret: MIRROR
    inject: basic:x-access-token
    methods: [GET]
    for: application:qits-githost-goservice
`
	ra, _ := ParseProject(yaml, "a", "alpha")
	rb, _ := ParseProject(yaml, "b", "beta")
	envID := insertEnv(t, pool, "dev")
	app, version := "qits-githost-goservice", "2026.1212.100000"
	if err := store.New(pool).UpsertEgressDeclaration(ctx, store.UpsertEgressDeclarationParams{
		ID: app + "@" + version, ApplicationName: app, Version: version, ReadAt: time.Now().UTC(),
		Routes: []byte(`[{"name":"own","target":"https://example.com","secret":"OWN","inject":"bearer","methods":["GET"]}]`),
	}); err != nil {
		t.Fatal(err)
	}
	insertDeployment(t, pool, app, &envID, vp(version), "ACTIVE", time.Now().UTC())
	s := &Service{Pool: pool, answered: true, projectGrants: map[string]ProjectGrants{
		"beta":  {ProjectID: projectB, Slug: "beta", DeployedVersion: vp("bbbbbbbbbbbb"), Routes: rb},
		"alpha": {ProjectID: projectA, Slug: "alpha", DeployedVersion: vp("aaaaaaaaaaaa"), Routes: ra},
	}}
	table, err := s.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(table.Routes) != 3 {
		t.Fatalf("routes %+v", table.Routes)
	}
	r := table.Routes
	if r[0].Name != "project-"+projectA+"-mirror" || *r[0].Secret != "PROJECT_ALPHA_MIRROR" || r[0].Environment != nil ||
		r[1].Name != "project-"+projectB+"-mirror" || *r[1].Secret != "PROJECT_BETA_MIRROR" || r[1].Environment != nil ||
		r[2].Name != "own" || r[2].Principal != "application:"+app || *r[2].Environment != "dev" {
		t.Fatalf("routes %+v", r)
	}
}

// --- PdProjectEgressGrantsTest -------------------------------------------------------------------

type projectRig struct {
	g        *fakeGitHost
	projects *fakeProjects
	s        *Service
}

func newProjectRig(t *testing.T) projectRig {
	pool := testPool(t)
	g := newFakeGitHost(t)
	p := newFakeProjects(t)
	s := &Service{
		Pool: pool, GitHost: gitHostClient(g),
		Projects:         &peers.ProjectsClient{BaseURL: p.srv.URL, Tokens: staticTokens{}},
		ProjectPollEvery: time.Nanosecond,
	}
	return projectRig{g: g, projects: p, s: s}
}

// lists makes qits-projects list the projects of these pairs of slug and id, whose events were read.
func (r projectRig) lists(t *testing.T, pairs ...string) {
	t.Helper()
	var slugs []string
	for i := 0; i < len(pairs); i += 2 {
		slugs = append(slugs, pairs[i])
		r.event(t, pairs[i], pairs[i+1], true)
	}
	r.projects.set(slugs...)
}

// event records a project as its lifecycle events do.
func (r projectRig) event(t *testing.T, slug, id string, present bool) {
	t.Helper()
	if _, err := store.New(r.s.Pool).UpsertProject(context.Background(), store.UpsertProjectParams{
		Slug: slug, ProjectID: id, Present: present, EventID: ids.New().String(), OccurredAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
}

func (r projectRig) current(t *testing.T) GrantTableDTO {
	t.Helper()
	table, err := r.s.Current(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return table
}

func TestAWrappersFileGrantsItsProjectTheRoutesInTheProjectsNamespace(t *testing.T) {
	r := newProjectRig(t)
	r.lists(t, "qits", projectA)
	r.g.project("qits", wrapper)
	r.g.blob(mainBlob("qits", wrapper), fakeBlob{body: projectGrantsYAML, sha: commit})
	r.s.RefreshProjectsIfDue(context.Background())

	table := r.current(t)
	if len(table.Routes) != 2 || len(table.Refused) != 0 {
		t.Fatalf("table %+v", table)
	}
	want := GrantRoute{
		Principal: "project:" + projectA, DeployedVersion: vp(commit[:12]), Name: "github",
		Target: "https://api.github.com", Secret: vp("PROJECT_QITS_GITHUB_READ"), Inject: vp("bearer"),
		Methods: []string{"CONNECT", "GET", "HEAD"},
		ProjectSlug: vp("qits"),
	}
	if !reflect.DeepEqual(table.Routes[0], want) {
		t.Fatalf("route %+v", table.Routes[0])
	}
	if table.Routes[1].Name != "portal" || *table.Routes[1].Inject != "cookie:sid" || *table.Routes[1].Secret != "PROJECT_QITS_SESSION" {
		t.Fatalf("route %+v", table.Routes[1])
	}
	// The read was the wrapper's main, name-addressed.
	if r.g.readsOf(mainBlob("qits", wrapper)) != 1 {
		t.Fatal("the wrapper's main was not read by name")
	}
}

func TestAGitHostThatNamesTheWrapperInItsRowOnlyIsStillRead(t *testing.T) {
	r := newProjectRig(t)
	r.lists(t, "qits", projectA)
	r.g.before = true
	r.g.project("qits", wrapper)
	r.g.blob(mainBlob("qits", wrapper), fakeBlob{body: projectGrantsYAML, sha: "abc"})
	r.s.RefreshProjectsIfDue(context.Background())

	table := r.current(t)
	if len(table.Routes) != 2 || *table.Routes[0].DeployedVersion != "abc" {
		t.Fatalf("table %+v", table)
	}
}

func TestTwoProjectsWhoseWrappersHaveOneNameKeepTheirOwnRoutes(t *testing.T) {
	ctx := context.Background()
	r := newProjectRig(t)
	r.lists(t, "qits", projectA, "other", projectB)
	r.g.project("qits", wrapper)
	r.g.project("other", wrapper)
	r.g.blob(mainBlob("qits", wrapper), fakeBlob{body: projectGrantsYAML, sha: commit})
	r.g.blob(mainBlob("other", wrapper), fakeBlob{body: "version: 1\nroutes:\n  - name: own\n    target: https://own.example.com\n    secret: OWN\n    inject: bearer\n    methods: [GET]\n", sha: commit})
	names := func() map[string]string {
		out := map[string]string{}
		for _, rt := range r.current(t).Routes {
			out[rt.Name] = rt.Principal
		}
		return out
	}
	r.s.RefreshProjectsIfDue(ctx)
	want := map[string]string{"github": "project:" + projectA, "portal": "project:" + projectA, "own": "project:" + projectB}
	if got := names(); !reflect.DeepEqual(got, want) {
		t.Fatalf("routes %v", got)
	}
	// One of them out of reach takes nothing from the other, and gets nothing of it.
	r.g.wrapFail["other"] = http.StatusBadGateway
	r.s.RefreshProjectsIfDue(ctx)
	if got := names(); !reflect.DeepEqual(got, want) {
		t.Fatalf("routes with an outage %v", got)
	}
}

func TestAWrapperWithNoFileGrantsNothingAndAProjectWithNoWrapperIsSkipped(t *testing.T) {
	r := newProjectRig(t)
	r.lists(t, "qits", projectA, "bare", projectB)
	r.g.project("qits", wrapper)
	r.s.RefreshProjectsIfDue(context.Background())

	table := r.current(t)
	if len(table.Routes) != 0 || len(table.Refused) != 0 {
		t.Fatalf("table %+v", table)
	}
	if r.g.readsOf(mainBlob("qits", wrapper)) != 1 {
		t.Fatal("the 404 was not asked")
	}
	// Known to have none: an outage after that refuses nothing.
	r.g.wrapFail["qits"] = http.StatusBadGateway
	r.s.RefreshProjectsIfDue(context.Background())
	if now := r.current(t); !reflect.DeepEqual(now, table) {
		t.Fatalf("an outage changed the table: %+v", now)
	}
}

func TestABadFileIsRefusedWithItsPrincipalAndTheOtherProjectsKeepTheirRoutes(t *testing.T) {
	r := newProjectRig(t)
	r.lists(t, "qits", projectA, "telemetry", projectB)
	r.g.project("qits", wrapper)
	r.g.blob(mainBlob("qits", wrapper), fakeBlob{body: projectGrantsYAML, sha: commit})
	r.g.project("telemetry", "telemetry-wrapper")
	r.g.blob(mainBlob("telemetry", "telemetry-wrapper"), fakeBlob{
		body: "version: 1\nroutes:\n  - name: p\n    target: platform:projects\n    methods: [GET]\n", sha: commit,
	})
	r.s.RefreshProjectsIfDue(context.Background())

	table := r.current(t)
	if len(table.Routes) != 2 || len(table.Refused) != 1 {
		t.Fatalf("table %+v", table)
	}
	for _, rt := range table.Routes {
		if rt.Principal != "project:"+projectA {
			t.Fatalf("route %+v", rt)
		}
	}
	ref := table.Refused[0]
	if ref.Principal != "project:"+projectB || ref.Application != nil || *ref.DeployedVersion != commit[:12] ||
		!strings.Contains(ref.Reason, "platform target") {
		t.Fatalf("refused %+v", ref)
	}
}

func TestAnOutageKeepsWhatWasGrantedAndAProjectNoLongerListedLosesIt(t *testing.T) {
	ctx := context.Background()
	r := newProjectRig(t)
	logs := &logBuffer{}
	r.s.Log = logs.logger()
	r.lists(t, "qits", projectA)
	r.g.project("qits", wrapper)
	r.g.blob(mainBlob("qits", wrapper), fakeBlob{body: projectGrantsYAML, sha: commit})
	r.s.RefreshProjectsIfDue(ctx)
	if n := len(r.current(t).Routes); n != 2 {
		t.Fatalf("routes %d", n)
	}

	r.projects.failWith(http.StatusServiceUnavailable)
	r.s.RefreshProjectsIfDue(ctx)
	if n := len(r.current(t).Routes); n != 2 {
		t.Fatalf("a listing outage revoked: %d routes", n)
	}
	r.projects.failWith(0)

	r.g.wrapFail["qits"] = http.StatusBadGateway
	r.s.RefreshProjectsIfDue(ctx)
	if n := len(r.current(t).Routes); n != 2 {
		t.Fatalf("a repositories outage revoked: %d routes", n)
	}
	delete(r.g.wrapFail, "qits")

	r.g.blob(mainBlob("qits", wrapper), fakeBlob{status: http.StatusServiceUnavailable})
	r.s.RefreshProjectsIfDue(ctx)
	if n := len(r.current(t).Routes); n != 2 {
		t.Fatalf("an unreadable file revoked: %d routes", n)
	}
	if !strings.Contains(logs.String(), "failed listing projects") || !strings.Contains(logs.String(), "failed reading project wrapper") {
		t.Fatalf("logs %s", logs)
	}

	r.projects.set()
	r.s.RefreshProjectsIfDue(ctx)
	if n := len(r.current(t).Routes); n != 0 {
		t.Fatalf("a project no longer listed still grants %d routes", n)
	}
}

func TestAListingThatIsNotWholeChangesNoGrantAndAnEmptyOneRemovesThem(t *testing.T) {
	ctx := context.Background()
	r := newProjectRig(t)
	r.lists(t, "qits", projectA)
	r.g.project("qits", wrapper)
	r.g.blob(mainBlob("qits", wrapper), fakeBlob{body: projectGrantsYAML, sha: commit})
	r.s.RefreshProjectsIfDue(ctx)
	granted := r.current(t)
	if len(granted.Routes) != 2 {
		t.Fatalf("routes %d", len(granted.Routes))
	}
	kept := func(what, warning string) {
		t.Helper()
		logs := &logBuffer{}
		r.s.Log = logs.logger()
		r.s.RefreshProjectsIfDue(ctx)
		if now := r.current(t); !reflect.DeepEqual(now, granted) {
			t.Fatalf("%s changed the grants: %+v", what, now)
		}
		if !strings.Contains(logs.String(), "level=WARN") || !strings.Contains(logs.String(), warning) {
			t.Fatalf("%s: logs %s", what, logs)
		}
	}
	for what, body := range map[string]string{
		"no entries field":        `{}`,
		"null entries":            `{"entries":null}`,
		"an entry without a slug": `{"entries":[{"project":{"slug":"qits"}},{"project":{"id":"other"}}]}`,
		"a cut answer":            `{"entries":[{"project":{"id":"other","slug":"other"}}`,
	} {
		r.projects.answerRaw(body)
		kept(what, "failed listing projects")
	}
	r.projects.answerRaw("")
	r.projects.failWith(http.StatusBadGateway)
	kept("an error", "failed listing projects")
	r.projects.failWith(0)

	for what, body := range map[string]string{
		"a repositories listing without its wrapper field": `{"entries":[]}`,
		"a wrapper without its name":                       `{"wrapper":{"repositoryId":"r","repositoryName":null},"entries":[{"repository":{"id":"r","name":"stranger","archetype":"SERVICE"}}]}`,
		"a project the git host does not know":             `{"repositories":[],"entries":[],"wrapper":null}`,
	} {
		r.g.wrapRaw = body
		kept(what, "failed reading project wrapper")
	}
	r.g.wrapRaw = ""

	r.projects.answerRaw(`{"entries":[]}`)
	r.s.RefreshProjectsIfDue(ctx)
	if n := len(r.current(t).Routes); n != 0 {
		t.Fatalf("an empty listing left %d routes", n)
	}
}

// A project's id is in its principal, and it comes from the project's events. Until they are read, no
// project loses what it has, and nothing is pushed that leaves one out.
func TestAProjectWhoseEventsWereNotReadTakesNoGrantFromAnybody(t *testing.T) {
	ctx := context.Background()
	r := newProjectRig(t)
	e := newFakeEgress(t)
	r.s.Egress = &peers.EgressClient{BaseURL: e.srv.URL, Tokens: staticTokens{}}
	logs := &logBuffer{}
	r.s.Log = logs.logger()
	r.g.project("qits", wrapper)
	r.g.blob(mainBlob("qits", wrapper), fakeBlob{body: projectGrantsYAML, sha: commit})
	r.projects.set("qits")
	r.s.Reconcile(ctx)
	if len(e.pushes) != 0 || !strings.Contains(logs.String(), "no event of the project qits was read yet") {
		t.Fatalf("%d pushes before the project was known\n%s", len(e.pushes), logs)
	}

	r.event(t, "qits", projectA, true)
	r.s.Reconcile(ctx)
	granted := r.current(t)
	if len(e.pushes) != 1 || len(granted.Routes) != 2 {
		t.Fatalf("%d pushes, table %+v", len(e.pushes), granted)
	}

	r.g.project("other", wrapper)
	for what, know := range map[string]func(){
		"a new project":     func() {},
		"one made again":    func() { r.event(t, "other", projectB, false) },
		"its id is missing": func() { r.event(t, "other", "", true) },
	} {
		know()
		r.projects.set("qits", "other")
		r.s.Reconcile(ctx)
		if now := r.current(t); !reflect.DeepEqual(now, granted) || len(e.pushes) != 1 {
			t.Fatalf("%s changed the grants: %+v, %d pushes", what, now, len(e.pushes))
		}
	}
}

func TestAProjectMadeAgainUnderItsSlugHasNothingOfTheDeletedOne(t *testing.T) {
	ctx := context.Background()
	r := newProjectRig(t)
	r.lists(t, "qits", projectA)
	r.g.project("qits", wrapper)
	r.g.blob(mainBlob("qits", wrapper), fakeBlob{body: projectGrantsYAML, sha: commit})
	r.s.RefreshProjectsIfDue(ctx)
	if n := len(r.current(t).Routes); n != 2 {
		t.Fatalf("routes %d", n)
	}
	r.event(t, "qits", projectB, true)
	r.g.wrapFail["qits"] = http.StatusBadGateway
	r.s.RefreshProjectsIfDue(ctx)
	if table := r.current(t); len(table.Routes) != 0 || len(table.Refused) != 1 || table.Refused[0].Principal != "project:"+projectB {
		t.Fatalf("table %+v", table)
	}
}

func TestAFirstReadOutageOrAnUnreadableFileIsRefused(t *testing.T) {
	ctx := context.Background()
	r := newProjectRig(t)
	r.lists(t, "qits", projectA, "other", projectB)
	r.g.project("qits", wrapper)
	r.g.project("other", "other-wrapper")
	r.g.wrapFail["other"] = http.StatusInternalServerError // never read: nothing to keep
	r.g.blob(mainBlob("qits", wrapper), fakeBlob{status: http.StatusServiceUnavailable})
	r.s.RefreshProjectsIfDue(ctx)
	table := r.current(t)
	if len(table.Refused) != 2 || table.Refused[0].Principal != "project:"+projectA || table.Refused[0].DeployedVersion != nil ||
		!strings.Contains(table.Refused[0].Reason, "503") {
		t.Fatalf("table %+v", table)
	}
	if ref := table.Refused[1]; ref.Principal != "project:"+projectB || !strings.Contains(ref.Reason, "wrapper repository could not be read") {
		t.Fatalf("a wrapper that was never read looks like none: %+v", ref)
	}

	r.g.blob(mainBlob("qits", wrapper), fakeBlob{status: http.StatusUnprocessableEntity, body: "no such rev"})
	r.s.RefreshProjectsIfDue(ctx)
	table = r.current(t)
	if len(table.Refused) != 2 || !strings.Contains(table.Refused[0].Reason, "no such rev") {
		t.Fatalf("table %+v", table)
	}
}

func TestTheProjectsAreReadAtTheirCadenceAndTheVersionHoldsWhenNothingChanged(t *testing.T) {
	ctx := context.Background()
	r := newProjectRig(t)
	r.lists(t, "qits", projectA)
	r.g.project("qits", wrapper)
	empty, err := (&Service{Pool: r.s.Pool}).Current(ctx)
	if err != nil {
		t.Fatal(err)
	}

	r.g.blob(mainBlob("qits", wrapper), fakeBlob{body: projectGrantsYAML, sha: commit})
	granted := r.current(t) // the first Current reads the projects itself
	if granted.Version <= empty.Version || len(granted.Routes) != 2 {
		t.Fatalf("granted %+v after %d", granted, empty.Version)
	}
	r.s.RefreshProjectsIfDue(ctx)
	if again := r.current(t); again.Version != granted.Version {
		t.Fatalf("the same file re-read moved the version: %d -> %d", granted.Version, again.Version)
	}

	// Inside the cadence nothing is read again.
	r.s.ProjectPollEvery = time.Hour
	reads := r.g.readsOf(mainBlob("qits", wrapper))
	r.projects.set()
	r.s.RefreshProjectsIfDue(ctx)
	if r.g.readsOf(mainBlob("qits", wrapper)) != reads || len(r.current(t).Routes) != 2 {
		t.Fatal("a pass inside the cadence read the projects")
	}

	// Without the peers there is nothing to read.
	(&Service{Pool: r.s.Pool}).RefreshProjectsIfDue(ctx)
	(&Service{Pool: r.s.Pool, Projects: r.s.Projects}).RefreshProjectsIfDue(ctx)
}

func TestTheDefaultCadenceIsAMinute(t *testing.T) {
	ctx := context.Background()
	r := newProjectRig(t)
	r.s.ProjectPollEvery = 0
	r.lists(t, "qits", projectA)
	r.g.project("qits", wrapper)
	r.s.RefreshProjectsIfDue(ctx)
	r.s.RefreshProjectsIfDue(ctx)
	if n := r.g.readsOf(mainBlob("qits", wrapper)); n != 1 {
		t.Fatalf("read %d times inside the default minute", n)
	}
}

func TestAWrapperForRouteGrantsTheNamedApplication(t *testing.T) {
	r := newProjectRig(t)
	r.lists(t, "qits", projectA)
	r.g.project("qits", wrapper)
	r.g.blob(mainBlob("qits", wrapper), fakeBlob{sha: commit, body: `version: 1
routes:
  - name: github-mirror
    target: https://github.com/org/repo.git
    secret: GITHUB_MIRROR
    inject: basic:x-access-token
    methods: [POST, GET]
    for: application:qits-githost-goservice
  - name: github
    target: https://api.github.com
    secret: GITHUB_READ
    inject: bearer
    methods: [GET]
`})
	table := r.current(t)
	want := GrantRoute{
		Principal: "application:qits-githost-goservice", Application: vp("qits-githost-goservice"),
		DeployedVersion: vp(commit[:12]), Name: "project-" + projectA + "-github-mirror",
		Target: "https://github.com/org/repo.git", Secret: vp("PROJECT_QITS_GITHUB_MIRROR"),
		Inject: vp("basic:x-access-token"), Methods: []string{"GET", "POST"},
		ProjectSlug: vp("qits"),
	}
	if len(table.Routes) != 2 || !reflect.DeepEqual(table.Routes[0], want) ||
		table.Routes[1].Principal != "project:"+projectA || table.Routes[1].Application != nil ||
		table.Routes[1].Name != "github" || *table.Routes[1].Secret != "PROJECT_QITS_GITHUB_READ" ||
		table.Routes[1].ProjectSlug == nil || *table.Routes[1].ProjectSlug != "qits" || len(table.Refused) != 0 {
		t.Fatalf("table %+v", table)
	}
}

func TestGrantTableCarriesProjectSlugProbeAndTokenOnPushAndShown(t *testing.T) {
	ctx := context.Background()
	r := newProjectRig(t)
	e := newFakeEgress(t)
	r.s.Egress = &peers.EgressClient{BaseURL: e.srv.URL, Tokens: staticTokens{}}

	envID := insertEnv(t, r.s.Pool, "dev")
	app, ver := "qits-dns", "2026.1228.100000"
	r.g.blob(tagBlob(app, ver, ".config/qits/egress.yml"), fakeBlob{body: `version: 1
routes:
  - name: hetzner
    target: https://api.hetzner.cloud
    secret: HETZNER_DNS
    inject: bearer
    methods: [GET, POST]
    probe: /v1/zones?per_page=1
    token:
      provider: hetzner
      description: DNS records via Hetzner Cloud API
      url: https://console.hetzner.cloud/
  - name: plain
    target: platform:projects
    methods: [GET]
`})
	r.s.Record(ctx, peers.RepositoryRef{RepoID: app}, app, ver, "")
	insertDeployment(t, r.s.Pool, app, &envID, vp(ver), "ACTIVE", time.Now().UTC())

	r.lists(t, "qits", projectA)
	r.g.project("qits", wrapper)
	r.g.blob(mainBlob("qits", wrapper), fakeBlob{sha: commit, body: `version: 1
routes:
  - name: backup-api
    target: https://api.github.com/repos/QuicklyIterateTheSoftware
    secret: GITHUB_BACKUP
    inject: bearer
    methods: [GET, PATCH]
    for: application:qits-githost-goservice
    probe: /rate_limit
    token:
      provider: github
      owner: QuicklyIterateTheSoftware
      name: qits-backup-QuicklyIterateTheSoftware
      description: Backup push and rename
      expires_in: 365
      permissions: [contents:write, administration:write]
  - name: reader
    target: https://api.github.com
    secret: GITHUB_READ
    inject: bearer
    methods: [GET]
`})

	r.s.Reconcile(ctx)
	if len(e.pushes) != 1 {
		t.Fatalf("pushes %d", len(e.pushes))
	}

	var pushed GrantTableDTO
	if err := json.Unmarshal(e.pushes[0], &pushed); err != nil {
		t.Fatalf("unmarshal pushed: %v", err)
	}
	if len(pushed.Routes) != 4 || len(pushed.Refused) != 0 {
		t.Fatalf("pushed %+v", pushed)
	}

	byName := map[string]GrantRoute{}
	for _, rt := range pushed.Routes {
		byName[rt.Name] = rt
	}

	// 1. Project for: application route carries projectSlug, probe, and token.
	backup := byName["project-"+projectA+"-backup-api"]
	if backup.Principal != "application:qits-githost-goservice" ||
		backup.ProjectSlug == nil || *backup.ProjectSlug != "qits" ||
		backup.Probe == nil || *backup.Probe != "/rate_limit" ||
		backup.Token == nil || backup.Token.Provider == nil || *backup.Token.Provider != "github" ||
		backup.Token.Owner == nil || *backup.Token.Owner != "QuicklyIterateTheSoftware" ||
		backup.Token.ExpiresIn == nil || *backup.Token.ExpiresIn != 365 ||
		!reflect.DeepEqual(backup.Token.Permissions, []string{"administration:write", "contents:write"}) {
		t.Fatalf("backup route %+v", backup)
	}

	// 2. Ordinary project route without probe/token still carries projectSlug and omits probe/token.
	reader := byName["reader"]
	if reader.Principal != "project:"+projectA || reader.ProjectSlug == nil || *reader.ProjectSlug != "qits" ||
		reader.Probe != nil || reader.Token != nil {
		t.Fatalf("reader route %+v", reader)
	}

	// 3. Application route with probe/token carries them and has nil projectSlug.
	hetzner := byName["hetzner"]
	if hetzner.Principal != "application:qits-dns" || hetzner.ProjectSlug != nil ||
		hetzner.Probe == nil || *hetzner.Probe != "/v1/zones?per_page=1" ||
		hetzner.Token == nil || hetzner.Token.Provider == nil || *hetzner.Token.Provider != "hetzner" ||
		hetzner.Token.URL == nil || *hetzner.Token.URL != "https://console.hetzner.cloud/" {
		t.Fatalf("hetzner route %+v", hetzner)
	}

	// 4. Platform route carries nil projectSlug, probe, and token.
	plain := byName["plain"]
	if plain.ProjectSlug != nil || plain.Probe != nil || plain.Token != nil {
		t.Fatalf("plain route %+v", plain)
	}

	// 5. Shown() filtered to the target application still carries projectSlug, probe, and token.
	shownApp, err := r.s.Shown(ctx, "application:qits-githost-goservice")
	if err != nil {
		t.Fatal(err)
	}
	if len(shownApp.Routes) != 1 || shownApp.Routes[0].ProjectSlug == nil || *shownApp.Routes[0].ProjectSlug != "qits" ||
		shownApp.Routes[0].Probe == nil || *shownApp.Routes[0].Probe != "/rate_limit" || shownApp.Routes[0].Token == nil {
		t.Fatalf("shownApp %+v", shownApp)
	}

	// 6. Changing probe or token metadata moves the table version and pushes again.
	v1 := pushed.Version
	r.g.blob(mainBlob("qits", wrapper), fakeBlob{sha: commit, body: `version: 1
routes:
  - name: backup-api
    target: https://api.github.com/repos/QuicklyIterateTheSoftware
    secret: GITHUB_BACKUP
    inject: bearer
    methods: [GET, PATCH]
    for: application:qits-githost-goservice
    probe: /user
    token:
      provider: github
      owner: QuicklyIterateTheSoftware
      expires_in: 90
      permissions: [contents:write]
  - name: reader
    target: https://api.github.com
    secret: GITHUB_READ
    inject: bearer
    methods: [GET]
`})
	r.s.Reconcile(ctx)
	if len(e.pushes) != 2 {
		t.Fatalf("expected second push after probe/token change, got %d", len(e.pushes))
	}
	var pushed2 GrantTableDTO
	_ = json.Unmarshal(e.pushes[1], &pushed2)
	if pushed2.Version <= v1 {
		t.Fatalf("version did not advance: %d -> %d", v1, pushed2.Version)
	}
}

// --- PdEgressGrantPushTest -----------------------------------------------------------------------

func pushRig(t *testing.T) (*Service, *fakeEgress, *logBuffer) {
	pool := testPool(t)
	e := newFakeEgress(t)
	logs := &logBuffer{}
	s := &Service{
		Pool: pool, answered: true, Log: logs.logger(),
		Egress: &peers.EgressClient{BaseURL: e.srv.URL, Tokens: staticTokens{}},
	}
	return s, e, logs
}

func TestNothingHeldIsPushedTheTableVerbatimAndTheSameVersionIsNotPushedAgain(t *testing.T) {
	ctx := context.Background()
	s, e, _ := pushRig(t)
	table, err := s.Current(ctx)
	if err != nil {
		t.Fatal(err)
	}

	s.Reconcile(ctx)
	if got := e.pushedVersions(); !reflect.DeepEqual(got, []int64{table.Version}) {
		t.Fatalf("pushed %v, want [%d]", got, table.Version)
	}
	want, _ := json.Marshal(table)
	if string(e.pushes[0]) != string(want) {
		t.Fatalf("pushed %s, want exactly %s", e.pushes[0], want)
	}
	if !strings.HasPrefix(string(e.pushes[0]), `{"version":`) || !strings.Contains(string(e.pushes[0]), `"routes":[],"refused":[]}`) {
		t.Fatalf("not the GET body's shape: %s", e.pushes[0])
	}

	s.Reconcile(ctx)
	if len(e.pushes) != 1 || e.reads != 2 {
		t.Fatalf("pushes %d reads %d: qits-egress holds this version", len(e.pushes), e.reads)
	}
}

func TestAnotherHeldVersionIsPushed(t *testing.T) {
	ctx := context.Background()
	s, e, _ := pushRig(t)
	table, _ := s.Current(ctx)
	e.hold(table.Version - 1)
	s.Reconcile(ctx)
	if got := e.pushedVersions(); !reflect.DeepEqual(got, []int64{table.Version}) {
		t.Fatalf("pushed %v", got)
	}
}

func TestANewerHeldVersionIsNothingToDo(t *testing.T) {
	ctx := context.Background()
	s, e, logs := pushRig(t)
	table, _ := s.Current(ctx)
	e.hold(table.Version + 1000)
	s.Reconcile(ctx)
	if got := e.pushedVersions(); !reflect.DeepEqual(got, []int64{table.Version}) {
		t.Fatalf("pushed %v: want once, answered 409", got)
	}
	if *e.held != table.Version+1000 {
		t.Fatalf("held %d", *e.held)
	}
	if !strings.Contains(logs.String(), "holds a newer grant table version") || strings.Contains(logs.String(), "level=WARN") {
		t.Fatalf("logs %s", logs)
	}
}

func TestAnUnreachableEgressFailsNothingAndTheNextPassPushes(t *testing.T) {
	ctx := context.Background()
	s, e, logs := pushRig(t)
	table, _ := s.Current(ctx)
	e.getFail = http.StatusServiceUnavailable

	s.Reconcile(ctx)
	s.Reconcile(ctx)
	if len(e.pushes) != 0 {
		t.Fatal("a failed read pushed")
	}
	if n := strings.Count(logs.String(), "could not read held egress grant table version"); n != 1 {
		t.Fatalf("the outage goes on quietly: warned %d times\n%s", n, logs)
	}

	e.getFail = 0
	s.Reconcile(ctx)
	if got := e.pushedVersions(); !reflect.DeepEqual(got, []int64{table.Version}) {
		t.Fatalf("pushed %v", got)
	}
	if s.pushFailing {
		t.Fatal("a successful pass did not clear the failure")
	}
}

func TestAFailedPushIsWarnedOnce(t *testing.T) {
	ctx := context.Background()
	s, e, logs := pushRig(t)
	e.putFail = http.StatusInternalServerError
	s.Reconcile(ctx)
	s.Reconcile(ctx)
	if len(e.pushes) != 2 || strings.Count(logs.String(), "could not push egress grant table") != 1 {
		t.Fatalf("pushes %d\n%s", len(e.pushes), logs)
	}
}

func TestReconcileReadsTheProjectsAndPushesTheirRoutes(t *testing.T) {
	ctx := context.Background()
	r := newProjectRig(t)
	e := newFakeEgress(t)
	r.s.Egress = &peers.EgressClient{BaseURL: e.srv.URL, Tokens: staticTokens{}}
	r.lists(t, "qits", projectA)
	r.g.project("qits", wrapper)
	r.g.blob(mainBlob("qits", wrapper), fakeBlob{body: projectGrantsYAML, sha: commit})

	r.s.Reconcile(ctx)
	if len(e.pushes) != 1 {
		t.Fatalf("pushes %d", len(e.pushes))
	}
	pushed := string(e.pushes[0])
	if !strings.Contains(pushed, `"principal":"project:`+projectA+`"`) || !strings.Contains(pushed, `"secret":"PROJECT_QITS_GITHUB_READ"`) {
		t.Fatal(pushed)
	}
}

func TestReconcileWithoutEgressOrBeforeTheProjectsAnsweredPushesNothing(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	(&Service{Pool: pool}).Reconcile(ctx) // no qits-egress client: builds, pushes nothing

	// The projects never answered: the table is built but not pushed.
	p := newFakeProjects(t)
	p.failWith(http.StatusServiceUnavailable)
	e := newFakeEgress(t)
	g := newFakeGitHost(t)
	s := &Service{
		Pool: pool, GitHost: gitHostClient(g),
		Projects: &peers.ProjectsClient{BaseURL: p.srv.URL, Tokens: staticTokens{}},
		Egress:   &peers.EgressClient{BaseURL: e.srv.URL, Tokens: staticTokens{}},
		Log:      (&logBuffer{}).logger(),
	}
	s.Reconcile(ctx)
	if e.reads != 0 || len(e.pushes) != 0 {
		t.Fatalf("reads %d pushes %d before the projects answered", e.reads, len(e.pushes))
	}
}

func TestReconcileSurvivesADatabaseError(t *testing.T) {
	pool := testPool(t)
	logs := &logBuffer{}
	e := newFakeEgress(t)
	s := &Service{Pool: pool, answered: true, Log: logs.logger(),
		Egress: &peers.EgressClient{BaseURL: e.srv.URL, Tokens: staticTokens{}}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s.Reconcile(ctx)
	if !strings.Contains(logs.String(), "failed building egress grant table") || len(e.pushes) != 0 {
		t.Fatalf("logs %s pushes %d", logs, len(e.pushes))
	}
}

// --- PdEgressSecretRedeployTest ------------------------------------------------------------------

type queued struct{ app, env, why string }

type redeployRig struct {
	s     *Service
	calls *[]queued
	envID string
	tier  string
}

func newRedeployRig(t *testing.T, debounce time.Duration) redeployRig {
	pool := testPool(t)
	tier := "egsecret-dev"
	envID := insertEnv(t, pool, tier)
	calls := &[]queued{}
	s := &Service{Pool: pool, SecretDebounce: debounce, QueueRedeploy: func(_ context.Context, app, env, why string) error {
		*calls = append(*calls, queued{app, env, why})
		return nil
	}}
	return redeployRig{s: s, calls: calls, envID: envID, tier: tier}
}

const egressApp = "qits-egress-goservice"

func (r redeployRig) settle() {
	time.Sleep(2 * time.Millisecond) // past a 1 ms debounce
	r.s.settleSecretRedeploys(context.Background())
}

func TestAPutOfASecretQueuesExactlyOneRedeployOnceTheDebounceHasPassed(t *testing.T) {
	r := newRedeployRig(t, time.Hour)
	insertDeployment(t, r.s.Pool, egressApp, &r.envID, vp("2026.1202.111111"), "ACTIVE", time.Now().UTC().Add(-time.Minute))
	r.s.NotifySettingChanged(egressApp, r.tier, "QITS_EGRESS_SECRET_X")

	r.s.settleSecretRedeploys(context.Background())
	if len(*r.calls) != 0 {
		t.Fatal("queued inside the debounce")
	}
	r.s.SecretDebounce = time.Millisecond
	r.settle()
	if want := []queued{{egressApp, r.tier, "The egress secret change"}}; !reflect.DeepEqual(*r.calls, want) {
		t.Fatalf("queued %+v", *r.calls)
	}
	r.settle()
	if len(*r.calls) != 1 {
		t.Fatal("a second tick queued more")
	}
}

func TestTwoPutsWithinTheDebounceGiveOneRedeploy(t *testing.T) {
	r := newRedeployRig(t, time.Millisecond)
	insertDeployment(t, r.s.Pool, egressApp, &r.envID, vp("1"), "ACTIVE", time.Now().UTC().Add(-time.Minute))
	r.s.NotifySettingChanged(egressApp, r.tier, "QITS_EGRESS_SECRET_X")
	r.s.NotifySettingChanged(egressApp, r.tier, "QITS_EGRESS_SECRET_Y")
	r.s.NotifySettingChanged(egressApp, r.tier, "QITS_EGRESS_SECRET_X")
	if keys := r.s.owedSecrets[r.tier].keys; len(keys) != 2 {
		t.Fatalf("owed keys %v", keys)
	}
	r.settle()
	r.settle()
	if len(*r.calls) != 1 {
		t.Fatalf("queued %d for three writes", len(*r.calls))
	}
}

func TestAWriteAfterTheRedeployQueuesOneMore(t *testing.T) {
	r := newRedeployRig(t, time.Millisecond)
	insertDeployment(t, r.s.Pool, egressApp, &r.envID, vp("1"), "ACTIVE", time.Now().UTC().Add(-time.Minute))
	r.s.NotifySettingChanged(egressApp, r.tier, "QITS_EGRESS_SECRET_X")
	r.settle()
	r.s.NotifySettingChanged(egressApp, r.tier, "QITS_EGRESS_SECRET_X")
	r.settle()
	if len(*r.calls) != 2 {
		t.Fatalf("queued %d", len(*r.calls))
	}
}

func TestADeploymentAfterTheWriteAbsorbsIt(t *testing.T) {
	r := newRedeployRig(t, time.Millisecond)
	insertDeployment(t, r.s.Pool, egressApp, &r.envID, vp("1"), "ACTIVE", time.Now().UTC().Add(-time.Minute))
	r.s.NotifySettingChanged(egressApp, r.tier, "QITS_EGRESS_SECRET_X")
	insertDeployment(t, r.s.Pool, egressApp, &r.envID, vp("2"), "QUEUED", time.Now().UTC().Add(time.Second))
	r.settle()
	if len(*r.calls) != 0 || len(r.s.owedSecrets) != 1 {
		t.Fatalf("a deployment that may still fail settles nothing: queued %+v owed %v", *r.calls, r.s.owedSecrets)
	}
	if _, err := r.s.Pool.Exec(context.Background(), "UPDATE pd_deployment SET status = 'ACTIVE' WHERE status = 'QUEUED'"); err != nil {
		t.Fatal(err)
	}
	r.settle()
	if len(*r.calls) != 0 || len(r.s.owedSecrets) != 0 {
		t.Fatalf("queued %+v owed %v", *r.calls, r.s.owedSecrets)
	}
}

func TestARolloutStillRunningFromBeforeTheWriteKeepsItOwed(t *testing.T) {
	r := newRedeployRig(t, time.Millisecond)
	insertDeployment(t, r.s.Pool, egressApp, &r.envID, vp("1"), "STARTING", time.Now().UTC().Add(-time.Minute))
	r.s.NotifySettingChanged(egressApp, r.tier, "QITS_EGRESS_SECRET_X")
	r.settle()
	if len(*r.calls) != 0 || len(r.s.owedSecrets) != 1 {
		t.Fatalf("queued %+v owed %v", *r.calls, r.s.owedSecrets)
	}
}

func TestAnotherKeyOrAnotherApplicationRedeploysNothing(t *testing.T) {
	r := newRedeployRig(t, time.Millisecond)
	r.s.NotifySettingChanged(egressApp, r.tier, "QITS_EGRESS_LOG_LEVEL")
	r.s.NotifySettingChanged("egsecret-other", r.tier, "QITS_EGRESS_SECRET_X")
	if len(r.s.owedSecrets) != 0 {
		t.Fatalf("owed %v", r.s.owedSecrets)
	}
	r.settle()
	if len(*r.calls) != 0 {
		t.Fatal("queued")
	}
}

func TestAnOwedRedeployForAnEnvironmentThatIsGoneIsDropped(t *testing.T) {
	r := newRedeployRig(t, time.Millisecond)
	r.s.NotifySettingChanged(egressApp, "no-such-tier", "QITS_EGRESS_SECRET_X")
	r.settle()
	if len(*r.calls) != 0 || len(r.s.owedSecrets) != 0 {
		t.Fatalf("queued %+v owed %v", *r.calls, r.s.owedSecrets)
	}
}

func TestADatabaseErrorKeepsTheRedeployOwed(t *testing.T) {
	r := newRedeployRig(t, time.Millisecond)
	r.s.NotifySettingChanged(egressApp, r.tier, "QITS_EGRESS_SECRET_X")
	time.Sleep(2 * time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r.s.settleSecretRedeploys(ctx)
	if len(*r.calls) != 0 || len(r.s.owedSecrets) != 1 {
		t.Fatalf("queued %+v owed %v", *r.calls, r.s.owedSecrets)
	}
}

func TestSettleWithoutAQueueOrWithTheDefaultDebounceQueuesNothing(t *testing.T) {
	r := newRedeployRig(t, 0) // the default ten seconds
	r.s.NotifySettingChanged(egressApp, r.tier, "QITS_EGRESS_SECRET_X")
	r.settle()
	if len(*r.calls) != 0 {
		t.Fatal("queued inside the default debounce")
	}
	r.s.QueueRedeploy = nil
	r.s.SecretDebounce = time.Millisecond
	r.settle()
	if len(r.s.owedSecrets) != 1 {
		t.Fatal("no queue, yet the owed redeploy was settled")
	}
}

func TestAFailedQueueIsOwedAndRetriedOnTheNextTick(t *testing.T) {
	r := newRedeployRig(t, time.Millisecond)
	logs := &logBuffer{}
	r.s.Log = logs.logger()
	queue := r.s.QueueRedeploy
	r.s.QueueRedeploy = func(context.Context, string, string, string) error { return errors.New("worker is shutting down") }
	r.s.NotifySettingChanged(egressApp, r.tier, "QITS_EGRESS_SECRET_X")
	r.settle()
	if len(r.s.owedSecrets) != 1 || !strings.Contains(logs.String(), "worker is shutting down") {
		t.Fatalf("the redeploy is owed and said so: %v %s", r.s.owedSecrets, logs)
	}
	r.s.QueueRedeploy = queue
	r.settle()
	if len(*r.calls) != 1 || len(r.s.owedSecrets) != 1 {
		t.Fatalf("queued, and owed until it is live: %+v owed %v", *r.calls, r.s.owedSecrets)
	}
}

func TestARedeployThatFailedLeavesTheSecretOwedAndIsRepeatedLater(t *testing.T) {
	r := newRedeployRig(t, time.Millisecond)
	insertDeployment(t, r.s.Pool, egressApp, &r.envID, vp("1"), "ACTIVE", time.Now().UTC().Add(-time.Minute))
	r.s.NotifySettingChanged(egressApp, r.tier, "QITS_EGRESS_SECRET_X")
	r.settle()
	insertDeployment(t, r.s.Pool, egressApp, &r.envID, vp("1"), "FAILED", time.Now().UTC().Add(time.Second))
	r.settle()
	owed := r.s.owedSecrets[r.tier]
	if len(*r.calls) != 1 || len(r.s.owedSecrets) != 1 || time.Until(owed.nextQueue) < 14*time.Minute {
		t.Fatalf("owed, and not repeated on every tick: queued %+v owed %+v", *r.calls, owed)
	}
	owed.nextQueue = time.Now().Add(-time.Second)
	r.s.owedSecrets[r.tier] = owed
	r.settle()
	if len(*r.calls) != 2 || time.Until(r.s.owedSecrets[r.tier].nextQueue) < 29*time.Minute {
		t.Fatalf("queued %+v owed %+v", *r.calls, r.s.owedSecrets)
	}
}

func TestASecretOfATierWhereEgressWasNeverDeployedOwesNothing(t *testing.T) {
	r := newRedeployRig(t, time.Millisecond)
	for _, refusal := range []error{domain.Conflict("no ACTIVE deployment to redeploy"), domain.NotFound("nothing has ever been deployed")} {
		r.s.QueueRedeploy = func(context.Context, string, string, string) error { return refusal }
		r.s.NotifySettingChanged(egressApp, r.tier, "QITS_EGRESS_SECRET_X")
		r.settle()
		if len(r.s.owedSecrets) != 0 {
			t.Fatalf("%v: owed %v; its first deployment reads the settings", refusal, r.s.owedSecrets)
		}
	}
}

func TestLogDefaultsToSlogDefault(t *testing.T) {
	if (&Service{}).log() == nil {
		t.Fatal("no logger")
	}
}
