package reads

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/projects"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/ids"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

// newReads opens the package database, migrates it and empties every table the reads touch.
func newReads(t *testing.T) *Service {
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
	if _, err := pool.Exec(ctx, `TRUNCATE pd_service_link, pd_environment, pd_deployment, pd_deployment_request, pd_owed_release, pd_resource, pd_decommission, pd_project CASCADE`); err != nil {
		t.Fatal(err)
	}
	return &Service{Pool: pool, Projects: &projects.Directory{Pool: pool}}
}

func closedReads(t *testing.T) *Service {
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
	return &Service{Pool: pool}
}

// hideTable renames table away until the test ends, so the queries reading it fail.
func hideTable(t *testing.T, s *Service, table string) {
	t.Helper()
	if _, err := s.Pool.Exec(context.Background(), fmt.Sprintf(`ALTER TABLE %s RENAME TO %s_hidden`, table, table)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := s.Pool.Exec(context.Background(), fmt.Sprintf(`ALTER TABLE %s_hidden RENAME TO %s`, table, table)); err != nil {
			t.Errorf("restore %s: %v", table, err)
		}
	})
}

func env(t *testing.T, s *Service, name string) string {
	t.Helper()
	id := ids.New().String()
	if _, err := store.New(s.Pool).InsertEnvironment(context.Background(), store.InsertEnvironmentParams{
		ID: id, Name: name, Network: domain.BundleNetwork(name), CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	return id
}

type dep struct {
	app, status       string
	envID             *string
	version, sha      *string
	container, detail *string
	finished          *time.Time
	retired           *string
	created           time.Time // zero means now
}

// deploy inserts a deployment row; rows inserted later are newer (seq).
func deploy(t *testing.T, s *Service, d dep) string {
	t.Helper()
	id := ids.New().String()
	created := d.created
	if created.IsZero() {
		created = time.Now().UTC()
	}
	if d.container == nil && d.status == "DECOMMISSIONED" {
		ran := "dev-" + d.app // it served once
		d.container = &ran
	}
	if _, err := store.New(s.Pool).InsertDeployment(context.Background(), store.InsertDeploymentParams{
		ID: id, ApplicationName: d.app, EnvironmentID: d.envID, Status: d.status, Version: d.version, CommitSha: d.sha,
		ContainerName: d.container, Detail: d.detail, FinishedAt: d.finished, RetiredSettings: d.retired,
		CreatedAt: created,
	}); err != nil {
		t.Fatal(err)
	}
	return id
}

func wantStatus(t *testing.T, err error, status int) {
	t.Helper()
	var he *domain.HTTPError
	if !errors.As(err, &he) || he.Status != status {
		t.Fatalf("want HTTP %d, got %v", status, err)
	}
}

func wantPlainError(t *testing.T, err error) {
	t.Helper()
	var he *domain.HTTPError
	if err == nil || errors.As(err, &he) {
		t.Fatalf("want a database error, got %v", err)
	}
}

func ptr[T any](v T) *T { return &v }
