package domain_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/ids"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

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
	return pool
}

func countEnvironments(t *testing.T, pool *db.Pool, name string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM pd_environment WHERE name = $1`, name).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// insertThen writes an environment row inside tx and then returns failure (nil for success):
// the failure is injected AFTER the insert, so a retried attempt really was rolled back.
func insertThen(name string, failure func(attempt int) error, attempts *int) func(pgx.Tx) error {
	return func(tx pgx.Tx) error {
		*attempts++
		if _, err := store.New(tx).InsertEnvironment(context.Background(), store.InsertEnvironmentParams{
			ID: ids.New().String(), Name: name, Network: "qits-env-" + name, CreatedAt: time.Now().UTC(),
		}); err != nil {
			return err
		}
		return failure(*attempts)
	}
}

// Ported from PdWritePatienceTest: a write that loses its connection once lands once.
func TestInTxRetriesAConnectionClassFailureAndLandsOnce(t *testing.T) {
	pool := openPool(t)
	name := "tx-" + ids.New().String()
	attempts := 0
	err := domain.InTx(context.Background(), pool, insertThen(name, func(n int) error {
		if n == 1 {
			// What a cutover throws: a connection-class SQLSTATE (08xxx).
			return &pgconn.PgError{Code: "08006", Message: "connection failure"}
		}
		return nil
	}, &attempts))
	if err != nil {
		t.Fatalf("InTx: %v", err)
	}
	if attempts != 2 {
		t.Fatalf("attempts = %d, want exactly one retry", attempts)
	}
	if n := countEnvironments(t, pool, name); n != 1 {
		t.Fatalf("rows = %d: the rolled-back attempt must leave nothing behind", n)
	}
}

// Ported from PdWritePatienceTest: a failure that is not the connection is reported at once.
func TestInTxReportsANonConnectionFailureOnTheFirstAttempt(t *testing.T) {
	pool := openPool(t)
	name := "tx-" + ids.New().String()
	attempts := 0
	boom := errors.New("not the connection")
	err := domain.InTx(context.Background(), pool, insertThen(name, func(int) error { return boom }, &attempts))
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want %v", err, boom)
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1", attempts)
	}
	if n := countEnvironments(t, pool, name); n != 0 {
		t.Fatalf("rows = %d: a failed transaction commits nothing", n)
	}
}

func TestInTxReturnsTheBeginError(t *testing.T) {
	pool := openPool(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	called := false
	err := domain.InTx(ctx, pool, func(pgx.Tx) error { called = true; return nil })
	if err == nil || called {
		t.Fatalf("a cancelled begin must fail without running fn: err=%v called=%v", err, called)
	}
}
