package lock

import (
	"context"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

func TestExecutionLockMutualExclusionAndIdempotentSchema(t *testing.T) {
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	// Prove V0001__init.sql applies cleanly AND is idempotent if tables already exist.
	n, err := db.Migrate(ctx, pool, migrations.FS, db.MigrateOptions{})
	if err != nil {
		t.Fatalf("first migrate failed: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected 1 migration applied, got %d", n)
	}

	// Simulate Java already having created tables (drop Go's schema_migrations and re-run).
	if _, err := pool.Exec(ctx, "DROP TABLE schema_migrations"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Migrate(ctx, pool, migrations.FS, db.MigrateOptions{}); err != nil {
		t.Fatalf("idempotent adopt migrate failed: %v", err)
	}

	l := &ExecutionLock{Pool: pool}
	entered := make(chan struct{})
	release := make(chan struct{})
	var secondEntered atomic.Bool

	done1 := make(chan error, 1)
	go func() {
		done1 <- l.Run(ctx, func(ctx context.Context) error {
			close(entered)
			<-release
			return nil
		})
	}()
	<-entered

	done2 := make(chan error, 1)
	go func() {
		done2 <- l.Run(ctx, func(ctx context.Context) error {
			secondEntered.Store(true)
			return nil
		})
	}()

	time.Sleep(300 * time.Millisecond)
	if secondEntered.Load() {
		t.Fatal("second caller acquired lock while first still held it")
	}

	close(release)
	if err := <-done1; err != nil {
		t.Fatalf("first caller error: %v", err)
	}
	if err := <-done2; err != nil {
		t.Fatalf("second caller error: %v", err)
	}
	if !secondEntered.Load() {
		t.Fatal("second caller did not run after release")
	}
}
