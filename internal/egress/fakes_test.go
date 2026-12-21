package egress

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/ids"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

var (
	poolOnce sync.Once
	poolVal  *db.Pool
	poolErr  error
)

// testPool opens the package's database once, migrates it, and empties the tables the egress
// code reads and writes so every test starts from nothing.
func testPool(t *testing.T) *db.Pool {
	t.Helper()
	poolOnce.Do(func() {
		ctx := context.Background()
		cfg, err := pgxpool.ParseConfig(pgtest.DSN(t))
		if err != nil {
			poolErr = err
			return
		}
		poolVal, poolErr = db.Open(ctx, cfg)
		if poolErr != nil {
			return
		}
		_, poolErr = db.Migrate(ctx, poolVal, migrations.FS, db.MigrateOptions{})
	})
	if poolErr != nil {
		t.Fatal(poolErr)
	}
	if _, err := poolVal.Exec(context.Background(),
		"TRUNCATE pd_deployment, pd_environment, pd_egress_declaration, pd_egress_grant_table CASCADE"); err != nil {
		t.Fatal(err)
	}
	return poolVal
}

func insertEnv(t *testing.T, pool *db.Pool, name string) string {
	t.Helper()
	id := ids.New().String()
	if _, err := store.New(pool).InsertEnvironment(context.Background(), store.InsertEnvironmentParams{
		ID: id, Name: name, Network: "qits-env-" + name, CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	return id
}

func insertDeployment(t *testing.T, pool *db.Pool, app string, envID *string, version *string, status string, createdAt time.Time) {
	t.Helper()
	if _, err := store.New(pool).InsertDeployment(context.Background(), store.InsertDeploymentParams{
		ID: ids.New().String(), ApplicationName: app, EnvironmentID: envID, Status: status,
		CreatedAt: createdAt, Version: version,
	}); err != nil {
		t.Fatal(err)
	}
}

type staticTokens struct{}

func (staticTokens) Token(context.Context) (string, error) { return "test-token", nil }

// fakeGitHost answers the git host's blob, project-repositories and repository-record doors.
type fakeGitHost struct {
	mu        sync.Mutex
	blobs     map[string]fakeBlob // escaped path after /git/
	wrappers  map[string][2]string
	names     map[string]string
	wrapFail  map[string]int
	wrapRaw   string // answered as it is by the project-repositories door
	reads     map[string]int
	srv       *httptest.Server
	nameCalls int
}

type fakeBlob struct {
	status int
	body   string
	sha    string
}

func newFakeGitHost(t *testing.T) *fakeGitHost {
	g := &fakeGitHost{
		blobs: map[string]fakeBlob{}, wrappers: map[string][2]string{}, names: map[string]string{},
		wrapFail: map[string]int{}, reads: map[string]int{},
	}
	g.srv = httptest.NewServer(http.HandlerFunc(g.serve))
	t.Cleanup(g.srv.Close)
	return g
}

func blobKey(address, rev, path string) string {
	return address + "/blob/" + strings.ReplaceAll(url.PathEscape(rev), "/", "%2F") + "/" + path
}

func (g *fakeGitHost) blob(key string, b fakeBlob) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.blobs[key] = b
}

func (g *fakeGitHost) project(projectID, repoID, name string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.wrappers[projectID] = [2]string{repoID, name}
}

func (g *fakeGitHost) readsOf(key string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.reads[key]
}

func (g *fakeGitHost) serve(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	defer g.mu.Unlock()
	path := r.URL.EscapedPath()
	switch {
	case strings.HasPrefix(path, "/git/"):
		key := strings.TrimPrefix(path, "/git/")
		g.reads[key]++
		b, ok := g.blobs[key]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if b.sha != "" {
			w.Header().Set("Git-Commit-Sha", b.sha)
		}
		if b.status != 0 {
			w.WriteHeader(b.status)
		}
		_, _ = io.WriteString(w, b.body)
	case strings.HasPrefix(path, "/githost/api/projects/"):
		pid := strings.TrimSuffix(strings.TrimPrefix(path, "/githost/api/projects/"), "/repositories")
		if code := g.wrapFail[pid]; code != 0 {
			w.WriteHeader(code)
			return
		}
		if g.wrapRaw != "" {
			_, _ = io.WriteString(w, g.wrapRaw)
			return
		}
		wr, ok := g.wrappers[pid]
		payload := map[string]any{"entries": []any{}, "wrapper": nil} // as qits-githost answers it
		if ok {
			payload["wrapper"] = map[string]any{"repositoryId": wr[0]}
			payload["entries"] = []any{map[string]any{"repository": map[string]any{"id": wr[0], "name": wr[1]}}}
		}
		_ = json.NewEncoder(w).Encode(payload)
	case strings.HasPrefix(path, "/githost/api/repository-records/"):
		g.nameCalls++
		id := strings.TrimPrefix(path, "/githost/api/repository-records/")
		name, ok := g.names[id]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"repository": map[string]any{"name": name}})
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

// fakeProjects answers qits-projects' listing.
type fakeProjects struct {
	mu       sync.Mutex
	projects []peers.ProjectSummary
	fail     int
	raw      string // answered as it is, in place of the listing
	srv      *httptest.Server
}

func newFakeProjects(t *testing.T) *fakeProjects {
	p := &fakeProjects{}
	p.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.fail != 0 {
			w.WriteHeader(p.fail)
			return
		}
		if p.raw != "" {
			_, _ = io.WriteString(w, p.raw)
			return
		}
		entries := []any{}
		for _, pr := range p.projects {
			entries = append(entries, map[string]any{"project": map[string]any{"id": pr.ID, "slug": pr.Slug}})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"entries": entries})
	}))
	t.Cleanup(p.srv.Close)
	return p
}

func (p *fakeProjects) set(list ...peers.ProjectSummary) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.projects = list
}

func (p *fakeProjects) answerRaw(body string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.raw = body
}

func (p *fakeProjects) failWith(code int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.fail = code
}

// fakeEgress plays qits-egress' grant-table door: it holds what it was last given, refuses an
// older version with 409, and can be told to fail.
type fakeEgress struct {
	mu      sync.Mutex
	held    *int64
	getFail int
	putFail int
	reads   int
	pushes  [][]byte
	srv     *httptest.Server
}

func newFakeEgress(t *testing.T) *fakeEgress {
	e := &fakeEgress{}
	e.srv = httptest.NewServer(http.HandlerFunc(e.serve))
	t.Cleanup(e.srv.Close)
	return e
}

func (e *fakeEgress) serve(w http.ResponseWriter, r *http.Request) {
	e.mu.Lock()
	defer e.mu.Unlock()
	switch r.Method {
	case http.MethodGet:
		e.reads++
		if e.getFail != 0 {
			w.WriteHeader(e.getFail)
			return
		}
		if e.held == nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"version": *e.held})
	case http.MethodPut:
		body, _ := io.ReadAll(r.Body)
		e.pushes = append(e.pushes, body)
		if e.putFail != 0 {
			w.WriteHeader(e.putFail)
			return
		}
		var dto struct {
			Version int64 `json:"version"`
		}
		_ = json.Unmarshal(body, &dto)
		if e.held != nil && *e.held > dto.Version {
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]any{"held": *e.held})
			return
		}
		v := dto.Version
		e.held = &v
		w.WriteHeader(http.StatusNoContent)
	}
}

func (e *fakeEgress) hold(v int64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.held = &v
}

func (e *fakeEgress) pushedVersions() []int64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := []int64{}
	for _, p := range e.pushes {
		var dto struct {
			Version int64 `json:"version"`
		}
		_ = json.Unmarshal(p, &dto)
		out = append(out, dto.Version)
	}
	return out
}

// logBuffer collects slog output for assertions.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func (l *logBuffer) logger() *slog.Logger {
	return slog.New(slog.NewTextHandler(l, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

func gitHostClient(g *fakeGitHost) *peers.GitHostClient {
	return &peers.GitHostClient{BaseURL: g.srv.URL, Tokens: staticTokens{}}
}
