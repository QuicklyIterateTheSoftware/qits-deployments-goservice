package repositorynames

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/ids"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

type token struct{}

func (token) Token(context.Context) (string, error) { return "t", nil }

// host is the git host: the names of its repositories by project and id.
type host struct {
	mu    sync.Mutex
	names map[string]map[string]string
	away  bool
	asked []string
	// answering runs after a listing was made and before it is answered.
	answering func()
}

func (h *host) set(project, id, name string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.names[project] == nil {
		h.names[project] = map[string]string{}
	}
	if h.names[project][id] = name; name == "" {
		delete(h.names[project], id)
	}
}

func (h *host) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	project := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/githost/api/projects/"), "/repositories")
	h.asked = append(h.asked, project)
	rows := []map[string]string{}
	for id, name := range h.names[project] {
		rows = append(rows, map[string]string{"id": id, "name": name})
	}
	away, answering := h.away, h.answering
	h.mu.Unlock()
	if away {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if answering != nil {
		answering()
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"repositories": rows, "entries": []any{}, "wrapper": nil})
}

type fixture struct {
	*Service
	t    *testing.T
	ctx  context.Context
	host *host
}

func start(t *testing.T) *fixture {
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
	if _, err := pool.Exec(ctx, "TRUNCATE pd_owed_release, pd_deployment_request, pd_auto_resolve"); err != nil {
		t.Fatal(err)
	}
	h := &host{names: map[string]map[string]string{}}
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	log := slog.New(slog.DiscardHandler)
	return &fixture{
		Service: &Service{Pool: pool, Log: log, GitHost: &peers.GitHostClient{BaseURL: srv.URL, Tokens: token{}, Log: log}},
		t:       t, ctx: ctx, host: h,
	}
}

func text(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// release stores an owed release and a deployment request of the repository.
func (f *fixture) release(repoID, project, name string) {
	f.t.Helper()
	q := store.New(f.Pool)
	if _, err := q.UpsertOwedRelease(f.ctx, store.UpsertOwedReleaseParams{
		ID: ids.New().String(), EventID: ids.New().String(), ApplicationName: "app", Version: "1",
		RepoID: &repoID, ProjectID: text(project), RepoName: text(name), AcceptedAt: time.Now().UTC(),
	}); err != nil {
		f.t.Fatal(err)
	}
	if _, err := q.InsertDeploymentRequest(f.ctx, store.InsertDeploymentRequestParams{
		ID: ids.New().String(), ApplicationName: "app", Version: "1", RepoID: &repoID, ProjectID: text(project), RepoName: text(name),
		QualityGate: "MET", CreatedAt: time.Now().UTC(),
	}); err != nil {
		f.t.Fatal(err)
	}
}

// want fails unless both tables have the repository under these names alone.
func (f *fixture) want(repoID string, names ...string) {
	f.t.Helper()
	for _, table := range []string{"pd_owed_release", "pd_deployment_request"} {
		var got []string
		if err := f.Pool.QueryRow(f.ctx, `SELECT array_agg(DISTINCT coalesce(repo_name, '') ORDER BY coalesce(repo_name, '')) FROM `+table+` WHERE repo_id = $1`, repoID).Scan(&got); err != nil {
			f.t.Fatal(err)
		}
		if !slices.Equal(got, names) {
			f.t.Fatalf("%s of %s: %v, want %v", table, repoID, got, names)
		}
	}
}

func (f *fixture) compare() {
	f.t.Helper()
	if err := f.Compare(f.ctx); err != nil {
		f.t.Fatal(err)
	}
}

// A rename reaches every row of the repository and no other's, with the name the git host has now,
// however late the event is. A project is filled in where none was stored, and never replaced.
func TestARenameIsFollowed(t *testing.T) {
	f := start(t)
	f.release("r1", "", "a")
	f.release("r1", "p-id", "a")
	f.release("r2", "p", "a")
	f.host.set("p", "r1", "c")
	f.host.set("p", "r2", "a")
	for range 2 {
		if err := f.Renamed(f.ctx, "p", "r1"); err != nil {
			t.Fatal(err)
		}
		f.want("r1", "c")
		f.want("r2", "a")
	}
	var projects []string
	if err := f.Pool.QueryRow(f.ctx, `SELECT array_agg(project_id ORDER BY project_id) FROM pd_owed_release WHERE repo_id = 'r1'`).Scan(&projects); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(projects, []string{"p", "p-id"}) {
		t.Fatalf("projects %v", projects)
	}
}

func TestARenameOfNothingHereAndOneTheGitHostDoesNotAnswer(t *testing.T) {
	f := start(t)
	if err := f.Renamed(f.ctx, "p", "unknown"); err != nil || len(f.host.asked) != 0 {
		t.Fatalf("%v, asked %v", err, f.host.asked)
	}
	f.release("gone", "p", "a")
	if err := f.Renamed(f.ctx, "p", "gone"); err != nil {
		t.Fatal(err)
	}
	f.want("gone", "a")
	f.host.set("p", "gone", "b")
	f.host.away = true
	if err := f.Renamed(f.ctx, "p", "gone"); err == nil {
		t.Fatal("the event is handled though the githost did not answer")
	}
	f.want("gone", "a")
	f.host.away = false
	if err := f.Renamed(f.ctx, "", "gone"); err != nil { // by the project that is stored
		t.Fatal(err)
	}
	f.want("gone", "b")
}

// The comparison corrects a rename nobody heard and a name an older replica wrote back. A deleted
// repository keeps its last name, and one that has the old name now gets nothing of the other's.
func TestTheNamesAreCompared(t *testing.T) {
	f := start(t)
	f.release("r1", "p", "a")
	f.release("r2", "p", "a")
	f.release("deleted", "p", "z")
	f.release("nameless", "p", "")
	f.release("elsewhere", "q", "a")
	f.host.set("p", "r1", "archived_a")
	f.host.set("p", "r2", "a")
	f.host.set("p", "nameless", "n")
	f.host.set("q", "elsewhere", "a")

	f.host.away = true
	f.compare()
	f.want("r1", "a")
	f.host.away, f.host.asked = false, nil

	right := func() {
		t.Helper()
		f.want("r1", "archived_a")
		f.want("r2", "a")
		f.want("deleted", "z")
		f.want("nameless", "")
		f.want("elsewhere", "a")
	}
	f.compare()
	right()
	if slices.Sort(f.host.asked); !slices.Equal(f.host.asked, []string{"p", "q"}) {
		t.Fatalf("one read per project, not %v", f.host.asked)
	}
	f.release("r1", "p", "a")
	f.want("r1", "a", "archived_a")

	// The first round of Run does it at once.
	ctx, stop := context.WithCancel(f.ctx)
	done := make(chan struct{})
	go func() { f.Run(ctx, time.Hour); close(done) }()
	defer func() { stop(); <-done }()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if left, err := store.New(f.Pool).ListStoredRepositoryNames(f.ctx, "r1"); err != nil {
			t.Fatal(err)
		} else if len(left) == 1 {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("the first round corrected nothing: %+v", left)
		}
	}
	right()
}

// A comparison whose listing is older than a rename does not put the older name back.
func TestAnOlderListingDoesNotReplaceANewerName(t *testing.T) {
	f := start(t)
	f.release("r1", "p", "a")
	f.host.set("p", "r1", "b")
	f.host.answering = func() {
		f.host.mu.Lock()
		f.host.answering = nil
		f.host.mu.Unlock()
		f.host.set("p", "r1", "c")
		if err := f.Renamed(f.ctx, "p", "r1"); err != nil {
			t.Error(err)
		}
	}
	f.compare()
	f.want("r1", "c")
}

func TestTheNameOfARepositoryNow(t *testing.T) {
	f := start(t)
	f.release("r1", "p", "a")
	f.host.set("p", "r1", "b")
	f.host.set("p", "new", "n")
	for id, want := range map[string]string{"r1": "b", "new": "n", "gone": ""} {
		if got, err := f.NameOf(f.ctx, peers.RepositoryRef{RepoID: id, ProjectID: "p", RepoName: "a"}); err != nil || got != want {
			t.Fatalf("%s: %q %v", id, got, err)
		}
	}
	f.want("r1", "b")
	f.host.away = true
	if _, err := f.NameOf(f.ctx, peers.RepositoryRef{RepoID: "r1", ProjectID: "p"}); err == nil {
		t.Fatal("no answer is no name")
	}
}
