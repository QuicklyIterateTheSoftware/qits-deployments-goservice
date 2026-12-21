package resources

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

type fakePgAdmin struct {
	ensured []string
}

func (f *fakePgAdmin) EnsureDatabase(_ context.Context, server, envName, dbName, roleName, fresh string, stored *string) (string, error) {
	f.ensured = append(f.ensured, server+"/"+envName+"/"+dbName)
	if stored != nil {
		return *stored, nil
	}
	return fresh, nil
}

func (f *fakePgAdmin) EnsureMonitorRole(_ context.Context, server, envName, roleName, fresh string, stored *string) (string, error) {
	f.ensured = append(f.ensured, "monitor:"+roleName)
	if stored != nil {
		return *stored, nil
	}
	return fresh, nil
}

func TestProvisioningNoPasswordRotationAndRenameTransfer(t *testing.T) {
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
	if _, err := db.Migrate(ctx, pool, migrations.FS, db.MigrateOptions{}); err != nil {
		t.Fatal(err)
	}

	// Fixed names: start clean so the test also passes on a repeated run (-count>1).
	if _, err := pool.Exec(ctx, `DELETE FROM pd_resource WHERE environment_name = 'dev' AND application_name IN ('qits-demo', 'qits-demo-goservice', 'qits-other', 'qits-deployments', 'qits-deployments-goservice')`); err != nil {
		t.Fatal(err)
	}

	pg := &fakePgAdmin{}
	prov := &Provisioner{
		Pool:           pool,
		Pg:             pg,
		PlatformDomain: "wohlben.eu",
		AdminPassword:  "admin-secret",
	}

	resolved, err := Resolve("qits-demo", "dev", []spec.ResourceSpec{
		{Type: spec.ResourcePostgres, Name: "db"},
	})
	if err != nil {
		t.Fatal(err)
	}
	// First provision mints a password.
	b1, err := prov.EnsureAll(ctx, "qits-demo", "dev", "", spec.ExposurePrivate, resolved, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	pw1 := b1[0].Values["PASSWORD"]
	if pw1 == "" {
		t.Fatal("expected generated password")
	}

	// Second provision MUST NOT rotate password.
	b2, err := prov.EnsureAll(ctx, "qits-demo", "dev", "", spec.ExposurePrivate, resolved, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if b2[0].Values["PASSWORD"] != pw1 {
		t.Fatalf("password rotated unexpectedly: %q -> %q", pw1, b2[0].Values["PASSWORD"])
	}

	// Another app without renamed_from MUST be refused.
	resolvedOther, _ := Resolve("qits-other", "dev", []spec.ResourceSpec{
		{Type: spec.ResourcePostgres, Name: "db", Database: "qits_demo"},
	})
	if _, err := prov.EnsureAll(ctx, "qits-other", "dev", "", spec.ExposurePrivate, resolvedOther, nil, nil); err == nil {
		t.Fatal("expected cross-app collision refusal")
	}

	// Rename transfer with renamed_from transfers claim & preserves password!
	resolvedNew, _ := Resolve("qits-demo-goservice", "dev", []spec.ResourceSpec{
		{Type: spec.ResourcePostgres, Name: "db", Database: "qits_demo"},
	})
	b3, err := prov.EnsureAll(ctx, "qits-demo-goservice", "dev", "qits-demo", spec.ExposurePrivate, resolvedNew, nil, nil)
	if err != nil {
		t.Fatalf("rename transfer failed: %v", err)
	}
	if b3[0].Values["PASSWORD"] != pw1 {
		t.Fatalf("rename transfer rotated password: %q -> %q", pw1, b3[0].Values["PASSWORD"])
	}

	// BootRegister guard: skips when QITS_APPLICATION != "qits-deployments".
	t.Setenv("QITS_APPLICATION", "qits-deployments-goservice")
	t.Setenv("QITS_ENVIRONMENT", "dev")
	t.Setenv("QITS_RESOURCE_DB_URL", "jdbc:postgresql://dev-qits-oci-postgresql-private:5432/qits_deployments")
	t.Setenv("QITS_RESOURCE_DB_USERNAME", "qits_deployments")
	t.Setenv("QITS_RESOURCE_DB_PASSWORD", "secret")
	prov.BootRegister(ctx)
	envName := "dev"
	if _, err := store.New(pool).GetResourceOne(ctx, store.GetResourceOneParams{
		ApplicationName: "qits-deployments",
		EnvironmentName: &envName,
		ResourceName:    "db",
	}); err == nil {
		t.Fatal("BootRegister must skip when QITS_APPLICATION != qits-deployments")
	}
}
