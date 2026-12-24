package topology

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

// openPool opens the package database, migrates it and empties the topology tables, so every test
// starts from nothing.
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
	if _, err := pool.Exec(ctx, `TRUNCATE pd_service_link, pd_service, pd_environment, pd_deployment CASCADE`); err != nil {
		t.Fatal(err)
	}
	return pool
}

// closedPool returns a pool that is already closed, so every query on it fails.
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
	pool.Close()
	return pool
}

// hideTable renames a table away for the rest of the test, so the queries touching it fail while
// the others still answer; the rename is undone on cleanup.
func hideTable(t *testing.T, pool *db.Pool, table string) {
	t.Helper()
	ctx := context.Background()
	if _, err := pool.Exec(ctx, fmt.Sprintf(`ALTER TABLE %s RENAME TO %s_hidden`, table, table)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), fmt.Sprintf(`ALTER TABLE %s_hidden RENAME TO %s`, table, table)); err != nil {
			t.Errorf("restore %s: %v", table, err)
		}
	})
}

func wantStatus(t *testing.T, err error, status int) {
	t.Helper()
	var he *domain.HTTPError
	if !errors.As(err, &he) {
		t.Fatalf("want HTTP %d, got %v", status, err)
	}
	if he.Status != status {
		t.Fatalf("want HTTP %d, got %d (%s)", status, he.Status, he.Message)
	}
}

func wantPlainError(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("want an error, got none")
	}
	var he *domain.HTTPError
	if errors.As(err, &he) {
		t.Fatalf("want a database error, got HTTP %d (%s)", he.Status, he.Message)
	}
}

func ptr[T any](v T) *T { return &v }

// fakeDriver records every Driver call in order.
type fakeDriver struct {
	mu         sync.Mutex
	calls      []string
	existing   []NetworkInfo
	networkErr error
	failAll    error // of the network calls
	reapErr    error // a service could not be removed
	duringReap func()
	own        string // the deployer's own service, when the environment holds it
	ownErr     error
	services   []domain.LabelledService
	silent     bool // docker does not list the services
}

func (d *fakeDriver) record(s string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls = append(d.calls, s)
}

func (d *fakeDriver) EnsureNetwork(_ context.Context, n NetworkInfo) error {
	d.record("ensureNetwork:" + n.Name + ":" + n.Kind + ":" + n.EnvironmentID)
	return d.failAll
}

func (d *fakeDriver) Networks(context.Context) ([]NetworkInfo, error) {
	d.record("networks")
	return d.existing, d.networkErr
}

func (d *fakeDriver) OwnServiceIn(context.Context, string) (string, error) {
	return d.own, d.ownErr
}

func (d *fakeDriver) LabelledServices(context.Context) ([]domain.LabelledService, bool) {
	return d.services, !d.silent
}

func (d *fakeDriver) RemoveEnvironmentContainers(_ context.Context, envID string) error {
	d.record("removeEnvironmentContainers:" + envID)
	if d.duringReap != nil {
		d.duringReap()
	}
	return d.reapErr
}

func (d *fakeDriver) DetachPlatformPlane(_ context.Context, networks []string) error {
	d.record("detachPlatformPlane:" + strings.Join(sortedCopy(networks), ","))
	return d.failAll
}

func (d *fakeDriver) RemoveNetwork(_ context.Context, name string) error {
	d.record("removeNetwork:" + name)
	return d.failAll
}

func (d *fakeDriver) snapshot() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.calls...)
}

func (d *fakeDriver) indexOf(prefix string) int {
	for i, c := range d.snapshot() {
		if strings.HasPrefix(c, prefix) {
			return i
		}
	}
	return -1
}

func (d *fakeDriver) removedNetworks() []string {
	var out []string
	for _, c := range d.snapshot() {
		if n, ok := strings.CutPrefix(c, "removeNetwork:"); ok {
			out = append(out, n)
		}
	}
	return out
}

func sortedCopy(in []string) []string {
	out := append([]string(nil), in...)
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// fakeAnnouncer records the environment events.
type fakeAnnouncer struct {
	created []domain.EnvironmentCreatedEvent
	changed []domain.EnvironmentChangedEvent
	deleted []domain.EnvironmentDeletedEvent
	err     error
}

func (a *fakeAnnouncer) EnvironmentCreated(_ context.Context, ev domain.EnvironmentCreatedEvent) error {
	a.created = append(a.created, ev)
	return a.err
}

func (a *fakeAnnouncer) EnvironmentChanged(_ context.Context, ev domain.EnvironmentChangedEvent) error {
	a.changed = append(a.changed, ev)
	return a.err
}

func (a *fakeAnnouncer) EnvironmentDeleted(_ context.Context, ev domain.EnvironmentDeletedEvent) error {
	a.deleted = append(a.deleted, ev)
	return a.err
}

// failOn installs a trigger that makes every op (INSERT, UPDATE or DELETE) on table raise, so the
// write path's error branches can be reached; the trigger is dropped on cleanup.
func failOn(t *testing.T, pool *db.Pool, table, op string) {
	t.Helper()
	ctx := context.Background()
	name := "test_fail_" + table + "_" + strings.ToLower(op)
	stmts := []string{
		`CREATE OR REPLACE FUNCTION test_fail() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected failure'; END $$`,
		fmt.Sprintf(`CREATE TRIGGER %s BEFORE %s ON %s FOR EACH ROW EXECUTE FUNCTION test_fail()`, name, op, table),
	}
	for _, s := range stmts {
		if _, err := pool.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), fmt.Sprintf(`DROP TRIGGER IF EXISTS %s ON %s`, name, table)); err != nil {
			t.Errorf("drop trigger %s: %v", name, err)
		}
	})
}

// placeOf is <environment name>:<name>, which tells two listed applications apart.
func placeOf(app ApplicationDTO) string {
	if app.EnvironmentName == nil {
		return ":" + app.Name
	}
	return *app.EnvironmentName + ":" + app.Name
}
