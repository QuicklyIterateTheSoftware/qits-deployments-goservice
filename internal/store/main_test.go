package store

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/ids"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

// tables lists every table the migration creates, so a test can start from an empty schema.
const tables = "pd_environment, pd_service, pd_service_link, pd_deployment, pd_resource, " +
	"pd_deployment_request, pd_owed_release, pd_setting, pd_decommission, " +
	"pd_egress_declaration, pd_egress_grant_table, pd_publish_owner, pd_public_declaration, " +
	"pd_public_claim_table, pd_resource_drop, pd_endpoint, pd_endpoint_declaration, pd_endpoint_decision, pd_auto_resolve"

// open returns a migrated pool onto the package's shared database.
func open(t *testing.T) *pgxpool.Pool {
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
	return pool.Pool
}

// setup returns Queries over a migrated pool whose tables are empty, with identity columns
// restarted. Tests in the package run sequentially, so each one owns the schema while it runs.
func setup(t *testing.T) (*Queries, *pgxpool.Pool) {
	t.Helper()
	pool := open(t)
	if _, err := pool.Exec(context.Background(), "TRUNCATE "+tables+" RESTART IDENTITY"); err != nil {
		t.Fatal(err)
	}
	return New(pool), pool
}

func ptr[T any](v T) *T { return &v }

func newID() string { return ids.New().String() }

// at is a fixed base instant plus whole minutes, so ordering assertions never depend on the clock.
func at(minutes int) time.Time {
	return time.Date(2026, 8, 6, 10, 0, 0, 0, time.UTC).Add(time.Duration(minutes) * time.Minute)
}

func eq[T comparable](t *testing.T, what string, got, want T) {
	t.Helper()
	if got != want {
		t.Fatalf("%s: got %v, want %v", what, got, want)
	}
}

func sval(t *testing.T, what string, got *string, want string) {
	t.Helper()
	if got == nil || *got != want {
		t.Fatalf("%s: got %v, want %q", what, got, want)
	}
}

func idsOf[T any](rows []T, id func(T) string) []string {
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		out = append(out, id(r))
	}
	return out
}

func sameIDs(t *testing.T, what string, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: got %v, want %v", what, got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("%s: got %v, want %v", what, got, want)
		}
	}
}
