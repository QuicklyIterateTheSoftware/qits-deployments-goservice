package store

import (
	"context"
	"io/fs"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

func migrate(t *testing.T, files fs.FS, dsn string) *db.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.Open(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := db.Migrate(context.Background(), pool, files, db.MigrateOptions{}); err != nil {
		t.Fatal(err)
	}
	return pool
}

// migratedBefore is a database with the migrations before the one named, and the environments dev and
// empty.
func migratedBefore(t *testing.T, migration string) (*db.Pool, string) {
	t.Helper()
	dsn := pgtest.Database(t, nil)
	pool := migrate(t, migrationsBefore(t, migration), dsn)
	for _, env := range []string{"dev", "empty"} {
		if _, err := New(pool).InsertEnvironment(context.Background(), InsertEnvironmentParams{ID: env, Name: env, Network: env, CreatedAt: time.Now().UTC()}); err != nil {
			t.Fatal(err)
		}
	}
	return pool, dsn
}

func migrationsBefore(t *testing.T, migration string) fs.FS {
	t.Helper()
	before := fstest.MapFS{}
	names, err := fs.Glob(migrations.FS, "V*.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range names {
		if n < migration {
			raw, err := fs.ReadFile(migrations.FS, n)
			if err != nil {
				t.Fatal(err)
			}
			before[n] = &fstest.MapFile{Data: raw}
		}
	}
	return before
}

// V0008 on a platform that runs qits-public and the gateway: their ports are approved, those of
// nobody else, and what was read before does not end the approvals.
func TestTheMigrationApprovesTheTwoPortsThatAreOpen(t *testing.T) {
	ctx, now := context.Background(), time.Now().UTC()
	pool, dsn := migratedBefore(t, "V0008")
	q := New(pool)
	for app, status := range map[string]string{"qits-public": "ACTIVE", "qits-gateway": "ACTIVE", "qits-dns": "ACTIVE"} {
		if _, err := pool.Exec(ctx, `INSERT INTO pd_deployment (id, application_name, environment_id, status, version, created_at, interrupted) VALUES ($1, $1, 'dev', $2, '1', $3, false)`, app, status, now); err != nil {
			t.Fatal(err)
		}
	}
	if err := q.UpsertEndpointDeclaration(ctx, UpsertEndpointDeclarationParams{ApplicationName: "qits-public", Version: "1", Endpoints: []byte("[]"), ReadAt: now}); err != nil {
		t.Fatal(err)
	}

	migrate(t, migrations.FS, dsn)
	rows, err := q.ListEndpoints(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, r := range rows {
		if r.EnvironmentID != "dev" || r.ProjectSlug != "qits" || !r.Deployed {
			t.Fatalf("%+v", r)
		}
		got[r.ApplicationName] = r.Target
	}
	if len(got) != 2 || got["qits-public"] != "443/tcp" || got["qits-gateway"] != "47812/udp" {
		t.Fatalf("%v", got)
	}
	var left int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM pd_endpoint_declaration").Scan(&left); err != nil || left != 0 {
		t.Fatalf("%d, %v", left, err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM pd_endpoint_decision WHERE approved").Scan(&left); err != nil || left != 2 {
		t.Fatalf("%d, %v", left, err)
	}
	// The approval goes with its endpoint.
	if err := q.DeleteEndpoints(ctx, []string{rows[0].ID, rows[1].ID}); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM pd_endpoint_decision").Scan(&left); err != nil || left != 0 {
		t.Fatalf("%d, %v", left, err)
	}
}

// V0012: what a person refused stays refused, everything else is open, and nothing waits for a port.
func TestTheMigrationEndsTheWaitForAnApproval(t *testing.T) {
	ctx := context.Background()
	pool, dsn := migratedBefore(t, "V0012")
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	for _, e := range []struct{ id, kind, target, answer string }{
		{"waits", "https", "/a", ""}, {"approved", "https", "/b", "true"}, {"refused", "https", "/c", "false"}, {"port", "port", "1/udp", ""},
	} {
		exec(`INSERT INTO pd_endpoint (id, environment_id, project_slug, application_name, kind, target, cookies, deployed, declared_at)
		      VALUES ($1, 'dev', 'p', 'one', $2::text, $3, '{}', $2::text = 'https', now())`, e.id, e.kind, e.target)
		if e.answer != "" {
			exec(`INSERT INTO pd_endpoint_decision VALUES ($1, $2::text::boolean, 'alice', now())`, e.id, e.answer)
		}
	}
	deployment := func(id, app, status, age string) {
		t.Helper()
		exec(`INSERT INTO pd_deployment (id, application_name, environment_id, status, version, created_at) VALUES ($1, $2, 'dev', $3, '1', now() - $4::text::interval)`, id, app, status, age)
	}
	request := func(id, app string, hold bool, waiting, replaces *string, detail string) {
		t.Helper()
		exec(`INSERT INTO pd_deployment_request (id, application_name, version, environment_id, quality_gate, gate_detail, created_at, deploy_hold, waiting_endpoints, replaces_deployment_id)
		      VALUES ($1, $2, '2', 'dev', 'UNMET', $3, now() - interval '1 hour', $4, CASE WHEN $5::text IS NULL THEN NULL ELSE ARRAY[$5::text] END, $6)`, id, app, detail, hold, waiting, replaces)
	}
	port, live, gone := "port", "live", "gone"
	const waits = "held until a person approves the published port 1/udp"
	request("older", "release", false, &port, nil, waits)
	request("release", "release", false, &port, nil, waits)
	deployment("live", "rollback", "ACTIVE", "2 hours")
	request("rollback", "rollback", false, &port, &live, waits)
	deployment("failed", "rollback", "FAILED", "1 minute") // asked for again while it was held
	deployment("gone", "replaced", "SUPERSEDED", "2 hours")
	request("replaced", "replaced", false, &port, &gone, waits)
	request("overtaken", "overtaken", false, &port, nil, waits)
	deployment("later", "overtaken", "ACTIVE", "1 minute")
	request("both", "both", true, &port, nil, "held for manual approval on qits-rr-1, and "+waits)
	request("manual", "manual", true, nil, nil, "held for manual approval on qits-rr-2")

	migrate(t, migrationsBefore(t, "V0017"), dsn)
	// Not by a query of this version: it reads columns that came later.
	var still string
	if err := pool.QueryRow(ctx, `SELECT string_agg(id, ' ' ORDER BY id) FROM pd_endpoint WHERE deployed`).Scan(&still); err != nil || still != "approved refused" {
		t.Fatalf("%q %v", still, err)
	}
	type outcome struct {
		gate, detail    string
		settled, queued bool
	}
	const later = "not deployed: something later has taken its place"
	const runs = "a published port waits for nobody any more (qits-5120)"
	for id, want := range map[string]outcome{
		"older":     {"UNMET", later, true, false},
		"release":   {"MET", runs, true, true},
		"rollback":  {"MET", runs, true, false}, // its deployment has no request, as ever
		"replaced":  {"UNMET", later, true, false},
		"overtaken": {"UNMET", later, true, false},
		"both":      {"UNMET", "held for manual approval on qits-rr-1", false, false},
		"manual":    {"UNMET", "held for manual approval on qits-rr-2", false, false},
	} {
		// Not by a query of this version: it reads columns that came after V0016.
		var got outcome
		if err := pool.QueryRow(ctx, `SELECT quality_gate, gate_detail, gate_settled_at IS NOT NULL, deployment_id IS NOT NULL FROM pd_deployment_request WHERE id = $1`, id).
			Scan(&got.gate, &got.detail, &got.settled, &got.queued); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Errorf("%s: %+v, want %+v", id, got, want)
		}
	}
	var queued string
	if err := pool.QueryRow(ctx, `SELECT string_agg(application_name || '@' || version, ' ' ORDER BY application_name) FROM pd_deployment WHERE status = 'QUEUED'`).Scan(&queued); err != nil || queued != "release@2 rollback@2" {
		t.Fatalf("%q %v", queued, err)
	}
}

// V0017: what a person had refused goes with every row of its path, and nothing else does.
func TestTheMigrationEndsAPersonsRefusals(t *testing.T) {
	ctx := context.Background()
	pool, dsn := migratedBefore(t, "V0017")
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	for _, e := range []struct{ id, app, target, cookies, answer string }{
		{"refused", "one", "/a", "{}", "false"},
		{"with other cookies", "one", "/a", "{state}", ""},
		{"approved", "one", "/b", "{}", "true"},
		{"untouched", "one", "/c", "{}", ""},
		{"of another application", "two", "/a", "{}", ""},
	} {
		exec(`INSERT INTO pd_endpoint (id, environment_id, project_slug, application_name, kind, target, cookies, deployed, declared_at, access)
		      VALUES ($1, 'dev', 'p', $2, 'https', $3, $4::text::text[], false, now(), 'open')`, e.id, e.app, e.target, e.cookies)
		if e.answer != "" {
			exec(`INSERT INTO pd_endpoint_decision VALUES ($1, $2::text::boolean, 'alice', now())`, e.id, e.answer)
		}
	}
	migrate(t, migrations.FS, dsn)
	var left, decided string
	if err := pool.QueryRow(ctx, `SELECT (SELECT string_agg(id, ', ' ORDER BY id) FROM pd_endpoint), (SELECT string_agg(endpoint_id, ', ') FROM pd_endpoint_decision)`).Scan(&left, &decided); err != nil {
		t.Fatal(err)
	}
	if left != "approved, of another application, untouched" || decided != "approved" {
		t.Fatalf("%q %q", left, decided)
	}
}

// V0021: the deployer before it goes on writing paths, which then are not contested.
func TestAnOlderDeployerWritesPathsBesideTheContestedOnes(t *testing.T) {
	ctx := context.Background()
	pool, dsn := migratedBefore(t, "V0021")
	insert := func(id, target string) {
		t.Helper()
		if _, err := pool.Exec(ctx, `INSERT INTO pd_endpoint (id, environment_id, project_slug, application_name, kind, target, cookies, deployed, refused, declared_at, access, issuer)
		      VALUES ($1, 'dev', 'p', 'one', 'https', $2, '{}', true, 'it is refused', now(), 'open', false)`, id, target); err != nil {
			t.Fatal(err)
		}
	}
	insert("before", "/a")
	pool = migrate(t, migrations.FS, dsn)
	insert("after", "/b")
	rows, err := New(pool).ListEndpoints(ctx)
	if err != nil || len(rows) != 2 || rows[0].Contested || rows[1].Contested {
		t.Fatalf("%+v %v", rows, err)
	}
}

// V0022: the deployer before it goes on writing paths, which then are not on demand.
func TestAnOlderDeployerWritesPathsThatAreNotOnDemand(t *testing.T) {
	ctx := context.Background()
	pool, dsn := migratedBefore(t, "V0022")
	insert := func(id, target string) {
		t.Helper()
		if _, err := pool.Exec(ctx, `INSERT INTO pd_endpoint (id, environment_id, project_slug, application_name, kind, target, cookies, deployed, declared_at, access, issuer, contested)
		      VALUES ($1, 'dev', 'p', 'one', 'https', $2, '{}', true, now(), 'key', true, false)`, id, target); err != nil {
			t.Fatal(err)
		}
	}
	insert("before", "/a")
	pool = migrate(t, migrations.FS, dsn)
	insert("after", "/b")
	rows, err := New(pool).ListEndpoints(ctx)
	if err != nil || len(rows) != 2 || rows[0].OnDemand || rows[1].OnDemand {
		t.Fatalf("%+v %v", rows, err)
	}
}
