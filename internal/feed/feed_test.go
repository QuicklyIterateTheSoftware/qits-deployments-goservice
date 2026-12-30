package feed

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

type message struct {
	Kind string
	IDs  []string
}

type fixture struct {
	t    *testing.T
	pool *db.Pool
	feed *Feed
}

func setup(t *testing.T) *fixture {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := db.Migrate(t.Context(), pool, migrations.FS, db.MigrateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), "truncate pd_deployment, pd_deployment_request, pd_move cascade"); err != nil {
		t.Fatal(err)
	}
	slugOf := func(_ context.Context, project string) string {
		return map[string]string{"id-of-qits": "qits", "id-of-shop": "shop"}[project]
	}
	return &fixture{t: t, pool: pool, feed: newFeed(t.Context(), pool, slugOf, nil, 50*time.Millisecond)}
}

func (f *fixture) sql(q string, args ...any) {
	f.t.Helper()
	if _, err := f.pool.Exec(f.t.Context(), q, args...); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) request(id, app, project string, age time.Duration, settled bool) {
	f.t.Helper()
	at := time.Now().Add(-age)
	var ended *time.Time
	if settled {
		ended = &at
	}
	f.sql(`insert into pd_deployment_request (id, application_name, version, project_id, quality_gate, created_at, gate_settled_at, deploy_hold)
		values ($1, $2, '1', $3, 'UNMET', $4, $5, true)`, id, app, project, at, ended)
}

// open is the stream of project, read to its ready.
func (f *fixture) open(project string) <-chan message {
	f.t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := f.feed.Serve(w, r, project, time.Time{}); err != nil {
			f.t.Error(err)
		}
	}))
	ctx, cancel := context.WithCancel(context.Background())
	f.t.Cleanup(func() { cancel(); srv.Close() })
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		f.t.Fatal(err)
	}
	out := make(chan message, 64)
	go func() {
		defer res.Body.Close()
		for lines := bufio.NewScanner(res.Body); lines.Scan(); {
			if data, ok := strings.CutPrefix(lines.Text(), "data:"); ok {
				var m message
				_ = json.Unmarshal([]byte(data), &m)
				out <- m
			}
		}
	}()
	if m := f.next(out); m.Kind != "ready" {
		f.t.Fatal(m)
	}
	return out
}

func (f *fixture) next(from <-chan message) message {
	f.t.Helper()
	select {
	case m := <-from:
		return m
	case <-time.After(10 * time.Second):
		f.t.Fatal("nothing came")
		return message{}
	}
}

func (f *fixture) hears(from <-chan message, what string, apps ...string) {
	f.t.Helper()
	m := f.next(from)
	slices.Sort(m.IDs)
	if m.Kind != KindDeployments || !slices.Equal(m.IDs, apps) {
		f.t.Fatalf("%s: %v, want %v", what, m, apps)
	}
}

// Each write that a page shows is told, whoever writes: here the test does, as
// the other process of a deployment would.
func TestEachChangeOfAProjectIsTold(t *testing.T) {
	f := setup(t)
	f.request("before", "old", "qits", time.Minute, false)
	s := f.open("qits")

	f.request("r1", "app", "id-of-qits", 0, false)
	f.hears(s, "a held request, stored with the project's id", "app")
	f.sql(`insert into pd_auto_resolve (request_id, revision, release_request, state, set_by, set_at) values ('r1', 'v', 'a-rr-1', 'WAITING', 'me', now())`)
	f.hears(s, "what it waits for", "app")
	f.sql(`update pd_auto_resolve set state = 'MET' where request_id = 'r1'`)
	f.hears(s, "the end of the wait", "app")
	f.sql(`update pd_deployment_request set declined_by = 'me', declined_at = now(), gate_settled_at = now() where id = 'r1'`)
	f.hears(s, "declined", "app")
	f.sql(`insert into pd_deployment (id, application_name, status, created_at) values ('d1', 'app', 'QUEUED', now())`)
	f.hears(s, "a deployment, which names no project itself", "app")
	for _, status := range []string{"STARTING", "ACTIVE", "FAILED"} {
		f.sql(`update pd_deployment set status = $1 where id = 'd1'`, status)
		f.hears(s, status, "app")
	}
	f.sql(`insert into pd_move (id, application_name, environment_id, environment_name, service, node, from_node, from_swarm, from_id, from_address, to_node, to_swarm, to_id,
		own_swarm, word_start, word_name, word_back, step, step_since, created_at, created_by)
		values ('00000000-0000-4000-8000-000000000001', 'app', 'e', 'dev', 'dev-app', '', '', '', '', '', '', '', '', '', '', '', '', 'checking', now(), now(), '')`)
	f.hears(s, "a move to another node", "app")
	for _, change := range []string{"step = 'starting'", "silent_since = now()", "silent_since = null", "step = 'done', result = 'moved'"} {
		f.sql("update pd_move set " + change)
		f.hears(s, change, "app")
	}
	f.sql(`update pd_deployment_request set approved_by = 'me' where id in ('r1', 'before')`)
	f.hears(s, "two in one frame", "app", "old")
}

// What is old and over is not looked at, but its last change is told.
func TestTheEndOfAnOldRowIsTold(t *testing.T) {
	f := setup(t)
	f.request("r", "app", "qits", 100*time.Hour, false)
	s := f.open("id-of-qits")
	f.sql(`update pd_deployment_request set gate_settled_at = now() where id = 'r'`)
	f.hears(s, "settled", "app")
	rows, err := store.New(f.pool).ListDeploymentPrints(t.Context(), time.Now().Add(-recent))
	if err != nil || len(rows) != 0 {
		t.Fatal(rows, err)
	}
}

func TestAProjectHearsNothingOfAnother(t *testing.T) {
	f := setup(t)
	shop, unknown := f.open("shop"), f.open("nobody")
	f.request("q", "of-qits", "qits", 0, false)
	f.sql(`insert into pd_deployment (id, application_name, status, created_at) values ('d', 'of-qits', 'QUEUED', now())`)
	f.sql(`insert into pd_deployment (id, application_name, status, created_at) values ('n', 'of-no-project', 'QUEUED', now())`)
	time.Sleep(300 * time.Millisecond) // some looks
	f.request("s", "of-shop", "id-of-shop", 0, false)
	f.hears(shop, "only its own", "of-shop")
	select {
	case m := <-unknown:
		t.Fatal("an unknown project heard", m)
	case <-time.After(300 * time.Millisecond):
	}
}

// A qits-projects that does not answer holds nobody up for longer than askFor, is asked once, and what
// it says later counts.
func TestASlowQitsProjectsHoldsNoPageUp(t *testing.T) {
	f := setup(t)
	answer, calls := make(chan struct{}), make(chan string, 16)
	f.feed = newFeed(t.Context(), f.pool, func(_ context.Context, project string) string {
		calls <- project
		<-answer
		return "slow"
	}, nil, 50*time.Millisecond)
	f.sql(`insert into pd_project (slug, project_id, present, supports_environments, event_id, occurred_at) values ('known', gen_random_uuid(), true, false, gen_random_uuid(), now())`)
	s := f.open("known")
	f.request("r", "of-slow", "id-of-slow", 0, false)
	if asked := <-calls; asked != "id-of-slow" {
		t.Fatal(asked)
	}
	// Its look waits now.
	began := time.Now()
	f.request("k", "of-known", "known", 0, false)
	other := f.open("known")
	if took := time.Since(began); took > askFor/2 {
		t.Fatalf("a page waited %s for another project's slug", took)
	}
	f.hears(s, "while one look waits", "of-known")

	close(answer)
	slow := f.open("slow")
	f.sql(`update pd_deployment_request set approved_by = 'me' where id in ('r', 'k')`)
	f.hears(slow, "under the slug said late", "of-slow")
	f.hears(other, "its own", "of-known")
	for len(calls) > 0 {
		if asked := <-calls; asked == "id-of-slow" {
			t.Fatal("asked again while the first answer was on its way")
		}
	}
}

// Two looks may cross: the one that read first does not undo what the later one told.
func TestAnOlderReadingIsDropped(t *testing.T) {
	f := setup(t)
	f.request("r", "app", "qits", 0, false)
	if err := f.feed.look(t.Context()); err != nil {
		t.Fatal(err)
	}
	newest := f.feed.prints
	f.feed.stored += 5
	f.sql(`update pd_deployment_request set approved_by = 'me' where id = 'r'`)
	if err := f.feed.look(t.Context()); err != nil {
		t.Fatal(err)
	}
	if f.feed.prints["r/r"] != newest["r/r"] {
		t.Fatal("an older reading replaced a newer one")
	}
}
