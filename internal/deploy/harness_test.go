package deploy

// The scenario harness: one migrated database per package (pgtest), a swarm
// behind nodes-control (swarmtest), httptest servers behind every peer client, and
// a recording qits-events endpoint behind a real eventstream bus. Each test gets
// truncated tables, so tests are independent but must not run in parallel.

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/bus"
	"qits.wohlben.eu/qits-deployments-goservice/internal/certs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/dbdrops"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/egress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/hostclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/settings"
	"qits.wohlben.eu/qits-deployments-goservice/internal/splitcheck"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm/swarmtest"
	"qits.wohlben.eu/qits-deployments-goservice/internal/topology"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-eventstream-golib"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/httpx"
	"qits.wohlben.eu/qits-integrations-golib/ids"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
	"qits.wohlben.eu/qits-integrations-golib/toggles"
)

const specPath = ".config/qits/deployments.yml"

var discardLog = slog.New(slog.NewTextHandler(io.Discard, nil))

// ---------------------------------------------------------------- database

func openPool(t *testing.T) *db.Pool {
	t.Helper()
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := db.Migrate(ctx, pool, migrations.FS, db.MigrateOptions{}); err != nil {
		t.Fatal(err)
	}
	truncateAll(t, pool)
	return pool
}

// truncateAll empties every application table, so a test sees only what it seeds.
func truncateAll(t *testing.T, pool *db.Pool) {
	t.Helper()
	ctx := context.Background()
	rows, err := pool.Query(ctx, `SELECT tablename FROM pg_tables WHERE schemaname = current_schema() AND tablename LIKE 'pd\_%'`)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		names = append(names, `"`+n+`"`)
	}
	rows.Close()
	if len(names) == 0 {
		return
	}
	if _, err := pool.Exec(ctx, "TRUNCATE "+strings.Join(names, ", ")+" CASCADE"); err != nil {
		t.Fatal(err)
	}
}

// ---------------------------------------------------------------- docker

// The swarm is swarmtest.Docker, which the golden masters use too.
type (
	fakeDocker = swarmtest.Docker
	fakeSvc    = swarmtest.Service
	swarmRes   = swarmtest.Result
)

var (
	newFakeDocker = swarmtest.New
	failRes       = swarmtest.Fail
	outRes        = swarmtest.Out
	argAfter      = swarmtest.ArgAfter
)

var okRes = swarmRes{}

func argsAfter(argv []string, flag string) []string {
	var out []string
	for i := 0; i < len(argv)-1; i++ {
		if argv[i] == flag {
			out = append(out, argv[i+1])
		}
	}
	return out
}

// ---------------------------------------------------------------- peers

type staticTokens struct{}

func (staticTokens) Token(context.Context) (string, error) { return "test-token", nil }

type blobAnswer struct {
	status int
	body   string
	sha    string
}

type fakeCatalogRepo struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Component string `json:"component"`
}

// fakeGitHost serves /git/<address>/blob/<rev>/<path> from a table keyed by rev|path, the root of
// /git/<address>/tree/<rev>, and /githost/api/projects/<project>/repositories. Every rev is there,
// unless it is gone.
type fakeGitHost struct {
	*httptest.Server
	mu                  sync.Mutex
	blobs               map[string]blobAnswer
	addresses           []string
	hits                map[string]int
	gone                map[string]bool
	treeFails           int // the status of every tree read, 0 for a git host that answers
	repos               map[string]fakeCatalogRepo
	noDefaultComponents bool
	catalogFails        int
}

func newFakeGitHost(t *testing.T) *fakeGitHost {
	g := &fakeGitHost{blobs: map[string]blobAnswer{}, hits: map[string]int{}, gone: map[string]bool{}, repos: map[string]fakeCatalogRepo{}}
	g.Server = httptest.NewServer(http.HandlerFunc(g.serve))
	t.Cleanup(g.Close)
	return g
}

func (g *fakeGitHost) setComponent(repoID, repoName, component string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	key := cmp.Or(repoID, repoName)
	g.repos[key] = fakeCatalogRepo{ID: repoID, Name: repoName, Component: component}
}

func (g *fakeGitHost) ensureDefaultComponent(repoID, repoName, component string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.noDefaultComponents {
		return
	}
	key := cmp.Or(repoID, repoName)
	if _, exists := g.repos[key]; !exists && key != "" {
		g.repos[key] = fakeCatalogRepo{ID: repoID, Name: repoName, Component: component}
	}
}

func (g *fakeGitHost) serve(w http.ResponseWriter, r *http.Request) {
	esc := r.URL.EscapedPath()
	if strings.HasPrefix(esc, "/githost/api/projects/") && strings.HasSuffix(esc, "/repositories") {
		g.mu.Lock()
		fail := g.catalogFails
		list := make([]fakeCatalogRepo, 0, len(g.repos))
		for _, repo := range g.repos {
			list = append(list, repo)
		}
		g.mu.Unlock()
		if fail != 0 {
			w.WriteHeader(fail)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"repositories": list, "entries": []any{}, "wrapper": nil})
		return
	}
	rest, ok := strings.CutPrefix(esc, "/git/")
	if !ok {
		http.NotFound(w, r)
		return
	}
	if _, encRev, ok := strings.Cut(rest, "/tree/"); ok {
		rev, _ := url.PathUnescape(encRev)
		g.tree(w, rev)
		return
	}
	addr, tail, ok := strings.Cut(rest, "/blob/")
	if !ok {
		http.NotFound(w, r)
		return
	}
	encRev, path, _ := strings.Cut(tail, "/")
	rev, _ := url.PathUnescape(encRev)
	addrDec, _ := url.PathUnescape(addr)
	key := rev + "|" + path
	g.mu.Lock()
	g.addresses = append(g.addresses, addrDec)
	g.hits[key]++
	ans, found := g.blobs[key]
	found = found && !g.gone[rev]
	g.mu.Unlock()
	if !found {
		http.NotFound(w, r)
		return
	}
	if ans.sha != "" {
		w.Header().Set("Git-Commit-Sha", ans.sha)
	}
	w.WriteHeader(ans.status)
	_, _ = io.WriteString(w, ans.body)
}

func (g *fakeGitHost) tree(w http.ResponseWriter, rev string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.hits[rev+"|"]++
	switch {
	case g.treeFails != 0:
		w.WriteHeader(g.treeFails)
	case g.gone[rev]:
		w.WriteHeader(http.StatusNotFound)
	default:
		sha := rev
		if version, ok := strings.CutPrefix(rev, "refs/tags/"); ok {
			sha = "sha-" + version
		}
		w.Header().Set("Git-Commit-Sha", sha)
		_, _ = io.WriteString(w, `{"entries":[]}`)
	}
}

// lose deletes revs: "refs/tags/<version>" as the git host's clean-up does, or a commit.
func (g *fakeGitHost) lose(revs ...string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, rev := range revs {
		g.gone[rev] = true
	}
}

// file serves content as path at refs/tags/<version> and at the commit sha.
func (g *fakeGitHost) file(version, path, content, sha string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.blobs["refs/tags/"+version+"|"+path] = blobAnswer{status: 200, body: content, sha: sha}
	g.blobs[sha+"|"+path] = blobAnswer{status: 200, body: content, sha: sha}
}

// atCommit answers for path at a commit. Status 404 is that it has no such file.
func (g *fakeGitHost) atCommit(sha, path string, status int, body string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.blobs[sha+"|"+path] = blobAnswer{status: status, body: body, sha: sha}
}

// commitHits counts the reads of path at a commit.
func (g *fakeGitHost) commitHits(sha, path string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.hits[sha+"|"+path]
}

func (g *fakeGitHost) answer(version, path string, status int, body string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.blobs["refs/tags/"+version+"|"+path] = blobAnswer{status: status, body: body}
}

func (g *fakeGitHost) forget(version, path string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.blobs, "refs/tags/"+version+"|"+path)
}

func (g *fakeGitHost) hitCount(version, path string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.hits["refs/tags/"+version+"|"+path]
}

func (g *fakeGitHost) seenAddresses() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.addresses...)
}

type peerCall struct {
	Method string
	Path   string
	Body   string
}

// peerServer is an httptest server whose handler a test swaps in; it records every call.
type peerServer struct {
	*httptest.Server
	mu      sync.Mutex
	handler http.HandlerFunc
	calls   []peerCall
}

func newPeerServer(t *testing.T) *peerServer {
	p := &peerServer{}
	p.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		p.mu.Lock()
		p.calls = append(p.calls, peerCall{Method: r.Method, Path: r.URL.Path, Body: string(body)})
		h := p.handler
		p.mu.Unlock()
		if h == nil {
			http.NotFound(w, r)
			return
		}
		r.Body = io.NopCloser(strings.NewReader(string(body)))
		h(w, r)
	}))
	t.Cleanup(p.Close)
	return p
}

func (p *peerServer) handle(h http.HandlerFunc) {
	p.mu.Lock()
	p.handler = h
	p.mu.Unlock()
}

func (p *peerServer) recorded() []peerCall {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]peerCall(nil), p.calls...)
}

func jsonReply(status int, v any) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(v)
	}
}

// ---------------------------------------------------------------- events

type sentEvent struct {
	Name    string
	Payload map[string]any
	Parent  string
	ID      string
	Body    string // as it was sent
}

// eventsRecorder stands in for qits-events: it accepts every PUT and keeps the envelope.
type eventsRecorder struct {
	*httptest.Server
	mu     sync.Mutex
	events []sentEvent
	heard  func(sentEvent) // called with each event before it is answered
	down   bool            // it answers 503 and keeps nothing
}

func newEventsRecorder(t *testing.T) *eventsRecorder {
	rec := &eventsRecorder{}
	rec.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var env struct {
			Name     string  `json:"name"`
			Payload  *string `json:"payload"`
			ParentID *string `json:"parentId"`
		}
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &env)
		ev := sentEvent{Body: string(body), Name: env.Name, Payload: map[string]any{}, ID: path.Base(r.URL.Path)}
		if env.Payload != nil {
			_ = json.Unmarshal([]byte(*env.Payload), &ev.Payload)
		}
		if env.ParentID != nil {
			ev.Parent = *env.ParentID
		}
		rec.mu.Lock()
		if rec.down {
			rec.mu.Unlock()
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		rec.events = append(rec.events, ev)
		heard := rec.heard
		rec.mu.Unlock()
		if heard != nil {
			heard(ev)
		}
		w.WriteHeader(http.StatusCreated)
	}))
	t.Cleanup(rec.Close)
	return rec
}

func (r *eventsRecorder) all() []sentEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]sentEvent(nil), r.events...)
}

func (r *eventsRecorder) named(name string) []sentEvent {
	var out []sentEvent
	for _, e := range r.all() {
		if e.Name == name {
			out = append(out, e)
		}
	}
	return out
}

func (r *eventsRecorder) names() []string {
	var out []string
	for _, e := range r.all() {
		out = append(out, e.Name)
	}
	return out
}

// isDown makes qits-events refuse everything. The harness has no outbox, so such an event is lost to the bus.
func (r *eventsRecorder) isDown(down bool) {
	r.mu.Lock()
	r.down = down
	r.mu.Unlock()
}

func (r *eventsRecorder) reset() {
	r.mu.Lock()
	r.events = nil
	r.mu.Unlock()
}

// ---------------------------------------------------------------- postgres admin

type fakePg struct {
	mu    sync.Mutex
	err   error
	calls []string
}

func (p *fakePg) EnsureDatabase(_ context.Context, envName, dbName, roleName, password string, stored *string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, "db:"+dbName+"/"+roleName)
	if p.err != nil {
		return "", p.err
	}
	if stored != nil {
		return *stored, nil
	}
	return password, nil
}

func (p *fakePg) EnsureMonitorRole(_ context.Context, envName, roleName, password string, stored *string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, "monitor:"+roleName)
	if p.err != nil {
		return "", p.err
	}
	return password, nil
}

// ---------------------------------------------------------------- harness

type harness struct {
	t        *testing.T
	ctx      context.Context
	pool     *db.Pool
	q        *store.Queries
	docker   *fakeDocker
	driver   *swarm.Driver
	git      *fakeGitHost
	events   *eventsRecorder
	projects *peerServer
	release  *peerServer
	toggles  *peerServer
	artifact *peerServer
	certSrv  *peerServer
	pg       *fakePg
	nodes    *swarmtest.Nodes
	newToken func(context.Context) error // nil for none
	e        *Engine
	env      store.PdEnvironment
}

// newHarness seeds one designated tier "dev" and wires an Engine with every
// collaborator real except the swarm and the peer services.
func newHarness(t *testing.T) *harness {
	t.Helper()
	t.Setenv("QITS_EVENTSTREAM_ENABLED", "true")
	t.Setenv(domain.EnvTrustAnchors, "")
	h := &harness{t: t, ctx: context.Background()}
	h.pool = openPool(t)
	h.q = store.New(h.pool)
	shorten(t, &answerPatience, 5*time.Millisecond)
	shorten(t, &answerPause, time.Millisecond)
	shorten(t, &replacementPatience, 5*time.Millisecond)
	h.docker = newFakeDocker()
	cfg := swarm.DefaultConfig()
	cfg.HealthTimeout = time.Millisecond
	cfg.Log = discardLog
	cfg.Self = h.docker.Self
	h.driver = swarm.NewDriver(cfg)
	h.secondHome()
	h.git = newFakeGitHost(t)
	h.events = newEventsRecorder(t)
	h.projects = newPeerServer(t)
	h.release = newPeerServer(t)
	h.toggles = newPeerServer(t)
	h.artifact = newPeerServer(t)
	h.certSrv = newPeerServer(t)
	h.pg = &fakePg{}

	evBus, err := eventstream.New(eventstream.Options{
		EventsURL:      h.events.URL,
		Tokens:         staticTokens{},
		DB:             h.pool,
		Publisher:      "qits-deployments-test",
		Logger:         discardLog,
		PublishTimeout: 2 * time.Second,
		Causation:      func(ctx context.Context) string { return httpx.From(ctx).CausationID }, // as main.go
	})
	if err != nil {
		t.Fatal(err)
	}
	gitClient := &peers.GitHostClient{BaseURL: h.git.URL, Tokens: staticTokens{}, Log: discardLog}

	toggleClient, err := toggles.New(toggles.Options{
		URL: h.toggles.URL, Tokens: staticTokens{}, HTTP: httpx.NewClient(nil), CacheFor: -1, AllowedHosts: []string{h.toggles.URL}, // as main.go
	})
	if err != nil {
		t.Fatal(err)
	}

	h.e = NewEngine(&Engine{
		Pool:       h.pool,
		Driver:     h.driver,
		Topology:   &topology.Service{Pool: h.pool, Driver: h.driver, Log: discardLog},
		Settings:   &settings.Service{Pool: h.pool},
		HostClaims: &hostclaims.Checker{Pool: h.pool, Reader: h.driver, Log: discardLog},
		SplitCheck: &splitcheck.Checker{Driver: h.driver, FlatNetwork: "qits-net", PrivateNetwork: "qits-private", Log: discardLog},
		Resources:  &resources.Provisioner{Pool: h.pool, Pg: h.pg, PlatformDomain: "wohlben.eu", AdminPassword: "admin", Log: discardLog},
		DBDrops:    &dbdrops.Service{Pool: h.pool, Log: discardLog},
		Egress:     &egress.Service{Pool: h.pool, GitHost: gitClient, Log: discardLog},
		Endpoints: &endpoints.Service{Pool: h.pool, GitHost: gitClient, Published: func(ctx context.Context) ([]swarm.PublishedPort, []domain.UnknownService, bool) {
			return h.driver.PublishedPorts(ctx)
		}, Log: discardLog},
		Certs:          &certs.Manager{Pool: h.pool, Client: &peers.CertificatesClient{PublicCertURL: h.certSrv.URL + "/certificates/api/public-certificate", Tokens: staticTokens{}}, Driver: h.driver, PlatformDomain: "wohlben.eu", Log: discardLog},
		Announcer:      bus.NewAnnouncer(evBus),
		GitHost:        gitClient,
		Artifacts:      &peers.ArtifactsClient{BaseURL: h.artifact.URL, Tokens: staticTokens{}},
		Projects:       &peers.ProjectsClient{BaseURL: h.projects.URL + "/projects/api", Tokens: staticTokens{}},
		Release:        &peers.ReleaseClient{BaseURL: h.release.URL + "/release/api", Tokens: staticTokens{}},
		Toggles:        &peers.Toggles{Client: toggleClient},
		PlatformDomain: "wohlben.eu",
		Log:            discardLog,
	})
	h.env = h.seedEnv("dev", true)
	h.seedProject("proj-1", "proj-1", false)
	return h
}

// runsAs goes on as a process of the service self, with a driver that has not asked nodes-control yet.
func (h *harness) runsAs(self string) {
	h.docker.Self = self
	h.driver.Cfg.Self = self
	h.driver = swarm.NewDriver(h.driver.Cfg)
	h.secondHome()
	h.e.Driver, h.e.Topology.Driver = h.driver, h.driver
}

// seedProject records a project as its lifecycle events do.
func (h *harness) seedProject(id, slug string, environments bool) {
	h.t.Helper()
	if _, err := h.q.UpsertProject(h.ctx, store.UpsertProjectParams{
		Slug: slug, ProjectID: id, Present: true, SupportsEnvironments: environments,
		EventID: ids.New().String(), OccurredAt: time.Now().UTC(),
	}); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) seedEnv(name string, designated bool) store.PdEnvironment {
	h.t.Helper()
	env, err := h.q.InsertEnvironment(h.ctx, store.InsertEnvironmentParams{
		ID: ids.New().String(), Name: name, Network: "qits-env-" + name, Designated: designated, CreatedAt: time.Now().UTC(),
	})
	if err != nil {
		h.t.Fatal(err)
	}
	return env
}

// drain runs every queued worker operation, including those queued meanwhile, and settles what docker
// still watches.
func (h *harness) drain() {
	for {
		select {
		case fn := <-h.e.workCh:
			fn(h.ctx)
		default:
			if len(h.e.watches) == 0 {
				return
			}
			h.e.settleWatch(<-h.e.ended)
		}
	}
}

// spec serves a main deployments.yml at the tag of version.
func (h *harness) spec(version, content string) {
	h.git.file(version, specPath, content, "sha-"+version)
}

type rel struct {
	app, version, repo, project, repoName string // project defaults to the platform's own
	noProject                             bool
	runID, priority, qid                  *string
	hold                                  bool
	causation                             *string
}

func (h *harness) input(r rel) ReleaseInput {
	repo := r.repo
	if repo == "" {
		repo = "repo-" + r.app
	}
	project := r.project
	if project == "" && !r.noProject {
		project = domain.PlatformProject
	}
	return ReleaseInput{
		RunID:                     r.runID,
		Repo:                      peers.RepositoryRef{RepoID: repo, ProjectID: project, RepoName: r.repoName},
		ApplicationName:           r.app,
		Version:                   r.version,
		Priority:                  r.priority,
		DeployHold:                r.hold,
		ReleaseRequestQualifiedID: r.qid,
		CausationID:               r.causation,
		Door:                      DoorManual,
	}
}

// announce sends a release through the manual (HTTP) door and runs the worker.
func (h *harness) announce(r rel) {
	h.t.Helper()
	h.ask(h.input(r))
	h.drain()
}

// ask is what the manual door does with a release that it has read.
func (h *harness) ask(in ReleaseInput) {
	h.t.Helper()
	h.git.ensureDefaultComponent(in.Repo.RepoID, in.Repo.RepoName, cmp.Or(in.ApplicationName, in.Repo.RepoName))
	if err := h.e.Ask(h.ctx, in); err != nil {
		h.t.Fatalf("Ask: %v", err)
	}
}

// holdsOf are the releases of a name that wait, off the bus or by hand.
func (h *harness) holdsOf(app string) []*specRetry {
	h.e.retryMu.Lock()
	defer h.e.retryMu.Unlock()
	var out []*specRetry
	for _, r := range h.e.specRetries {
		if r.input.ApplicationName == app {
			out = append(out, r)
		}
	}
	return out
}

// busRelease sends a release through the durable bus door and runs the worker.
func (h *harness) busRelease(eventID string, p bus.SoftwareReleasePayload) {
	h.t.Helper()
	h.git.ensureDefaultComponent(p.RepoID, deref(p.RepoName), cmp.Or(p.PackageName, deref(p.RepoName), p.RepoID))
	if err := h.e.HandleSoftwareRelease(h.ctx, eventID, p); err != nil {
		h.t.Fatalf("HandleSoftwareRelease: %v", err)
	}
	h.drain()
}

func (h *harness) deployments(app string) []store.PdDeployment {
	h.t.Helper()
	rows, err := h.q.ListDeploymentsForPlaceDesc(h.ctx, store.ListDeploymentsForPlaceDescParams{ApplicationName: app, EnvironmentID: &h.env.ID})
	if err != nil {
		h.t.Fatal(err)
	}
	return rows
}

func (h *harness) deployment(id string) store.PdDeployment {
	h.t.Helper()
	d, err := h.q.GetDeploymentByID(h.ctx, id)
	if err != nil {
		h.t.Fatalf("deployment %s: %v", id, err)
	}
	return d
}

func (h *harness) requests(app string) []DeploymentRequestDTO {
	h.t.Helper()
	all, err := h.e.ListRequests(h.ctx, h.env.ID, app, "", "", "", false, false)
	if err != nil {
		h.t.Fatal(err)
	}
	return all
}

type depSeed struct {
	app, status, version, container, detail string
	env                                     *string
	routes, nav, browserHost, apiDocs       string
	port                                    int32
	noPort                                  bool
	commit, runID                           string
	interrupted                             bool
	noEnv                                   bool
	created                                 time.Time // zero means now
	causation                               string
	rollbackFloor, rollbackFloorReason      string
}

// seedDeployment writes a pd_deployment row directly; rows get increasing seq.
func (h *harness) seedDeployment(s depSeed) store.PdDeployment {
	h.t.Helper()
	env := s.env
	if env == nil && !s.noEnv {
		env = &h.env.ID
	}
	var port *int32
	if !s.noPort {
		p := s.port
		if p == 0 {
			p = 8080
		}
		port = &p
	}
	created := s.created
	if created.IsZero() {
		created = time.Now().UTC()
	}
	row, err := h.q.InsertDeployment(h.ctx, store.InsertDeploymentParams{
		ID: ids.New().String(), ApplicationName: s.app, EnvironmentID: env, Status: s.status,
		Version: strPtrOrNil(s.version), ContainerName: strPtrOrNil(s.container), Detail: strPtrOrNil(s.detail),
		CreatedAt: created, Routes: strPtrOrNil(s.routes), NavigationEntries: strPtrOrNil(s.nav),
		BrowserHost: strPtrOrNil(s.browserHost), ApiDocs: strPtrOrNil(s.apiDocs), UpstreamPort: port,
		CommitSha: strPtrOrNil(s.commit), RunID: strPtrOrNil(s.runID), Interrupted: s.interrupted,
		CausationID:   strPtrOrNil(s.causation),
		RollbackFloor: strPtrOrNil(s.rollbackFloor), RollbackFloorReason: strPtrOrNil(s.rollbackFloorReason),
	})
	if err != nil {
		h.t.Fatal(err)
	}
	return row
}

type reqSeed struct {
	app, version, repo, project, repoName, gate, variant, qid string
	env                                                       *string
	hold                                                      bool
	settled                                                   bool
	depID                                                     string
	noProject                                                 bool
	pkg                                                       string
}

func (h *harness) seedRequest(s reqSeed) store.PdDeploymentRequest {
	h.t.Helper()
	env := s.env
	if env == nil {
		env = &h.env.ID
	}
	gate := s.gate
	if gate == "" {
		gate = "MET"
	}
	var settled *time.Time
	if s.settled {
		now := time.Now().UTC()
		settled = &now
	}
	project := s.project
	if project == "" && !s.noProject {
		project = domain.PlatformProject
	}
	row, err := h.q.InsertDeploymentRequest(h.ctx, store.InsertDeploymentRequestParams{
		ID: ids.New().String(), ApplicationName: s.app, Version: s.version, EnvironmentID: env,
		RepoID: strPtrOrNil(s.repo), ProjectID: strPtrOrNil(project), RepoName: strPtrOrNil(s.repoName),
		QualityGate: gate, CreatedAt: time.Now().UTC(), GateSettledAt: settled, DeployHold: s.hold,
		ReleaseRequestQualifiedID: strPtrOrNil(s.qid), Variant: strPtrOrNil(s.variant),
		DeploymentID: strPtrOrNil(s.depID), PackageName: strPtrOrNil(s.pkg),
	})
	if err != nil {
		h.t.Fatal(err)
	}
	return row
}

// ---------------------------------------------------------------- small helpers

func sp(s string) *string { return &s }

func bp(b bool) *bool { return &b }

func ip(i int) *int { return &i }

func mustContain(t *testing.T, got, want string) {
	t.Helper()
	if !strings.Contains(got, want) {
		t.Fatalf("expected %q to contain %q", got, want)
	}
}

func statusOf(t *testing.T, err error) int {
	t.Helper()
	if err == nil {
		t.Fatal("expected an error, got none")
	}
	var he *domain.HTTPError
	if !errors.As(err, &he) {
		t.Fatalf("expected a domain HTTP error, got %T: %v", err, err)
	}
	return he.Status
}

func busPayload(app, version string) bus.SoftwareReleasePayload {
	return bus.SoftwareReleasePayload{RepoID: "repo-" + app, ProjectID: sp(domain.PlatformProject), Version: version, PackageName: "qits/" + app}
}

func shorten(t *testing.T, v *time.Duration, to time.Duration) {
	old := *v
	*v = to
	t.Cleanup(func() { *v = old })
}

func contextWithCancel(h *harness) (context.Context, context.CancelFunc) {
	return context.WithCancel(h.ctx)
}

// waitFor polls cond every couple of milliseconds for up to five seconds.
func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached in time")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// closedPool is a pool whose every call fails at once, for the error arms.
func closedPool(t *testing.T) *db.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.Open(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	pool.Patience, pool.Pause = time.Millisecond, time.Millisecond
	pool.Close()
	return pool
}

func repoRef(id string) peers.RepositoryRef { return peers.RepositoryRef{RepoID: id} }
