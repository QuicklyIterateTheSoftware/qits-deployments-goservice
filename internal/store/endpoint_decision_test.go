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

// V0008 on a platform that runs qits-public and the gateway: their ports are approved, those of
// nobody else, and what was read before does not end the approvals.
func TestTheMigrationApprovesTheTwoPortsThatAreOpen(t *testing.T) {
	ctx := context.Background()
	before := fstest.MapFS{}
	names, err := fs.Glob(migrations.FS, "V*.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range names {
		if n < "V0008" {
			raw, err := fs.ReadFile(migrations.FS, n)
			if err != nil {
				t.Fatal(err)
			}
			before[n] = &fstest.MapFile{Data: raw}
		}
	}
	migrate := func(files fs.FS, dsn string) *db.Pool {
		cfg, err := pgxpool.ParseConfig(dsn)
		if err != nil {
			t.Fatal(err)
		}
		pool, err := db.Open(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		if _, err := db.Migrate(ctx, pool, files, db.MigrateOptions{}); err != nil {
			t.Fatal(err)
		}
		return pool
	}
	dsn := pgtest.Database(t, nil)
	pool := migrate(before, dsn)
	q, now := New(pool), time.Now().UTC()
	for _, env := range []string{"dev", "empty"} {
		if _, err := q.InsertEnvironment(ctx, InsertEnvironmentParams{ID: env, Name: env, Network: env, CreatedAt: now}); err != nil {
			t.Fatal(err)
		}
	}
	for app, status := range map[string]string{"qits-public": "ACTIVE", "qits-gateway": "ACTIVE", "qits-dns": "ACTIVE"} {
		if _, err := pool.Exec(ctx, `INSERT INTO pd_deployment (id, application_name, environment_id, status, version, created_at, interrupted) VALUES ($1, $1, 'dev', $2, '1', $3, false)`, app, status, now); err != nil {
			t.Fatal(err)
		}
	}
	if err := q.UpsertEndpointDeclaration(ctx, UpsertEndpointDeclarationParams{ApplicationName: "qits-public", Version: "1", Endpoints: []byte("[]"), ReadAt: now}); err != nil {
		t.Fatal(err)
	}

	migrate(migrations.FS, dsn)
	rows, err := q.ListEndpoints(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, r := range rows {
		if r.EnvironmentID != "dev" || r.ProjectSlug != "qits" || !r.Deployed || r.Approved == nil || !*r.Approved || r.DecidedBy == nil {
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
	// The approval goes with its endpoint.
	if err := q.DeleteEndpoints(ctx, []string{rows[0].ID, rows[1].ID}); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM pd_endpoint_decision").Scan(&left); err != nil || left != 0 {
		t.Fatalf("%d, %v", left, err)
	}
}
