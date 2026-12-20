package deploy

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/toggle"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/ids"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

func TestCompareVersions(t *testing.T) {
	if CompareVersions("2026.1220.100000", "2026.1220.95959") <= 0 {
		t.Fatal("expected numeric segment comparison: 100000 > 95959")
	}
	if CompareVersions("1.2.0", "1.2") <= 0 {
		t.Fatal("expected longer version > shorter")
	}
	if CompareVersions("2026.1.1", "2026.1.1") != 0 {
		t.Fatal("expected equal versions == 0")
	}
}

func TestHeldRequestApproveAndDeclineFlow(t *testing.T) {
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

	envID := ids.New().String()
	_, err = store.New(pool).InsertEnvironment(ctx, store.InsertEnvironmentParams{
		ID: envID, Name: "dev", Network: "qits-env-dev", Designated: true, CreatedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}

	tog := &toggle.Static{}
	tog.Active.Store(true)
	eng := NewEngine(&Engine{
		Pool:           pool,
		Toggle:         tog,
		PlatformDomain: "wohlben.eu",
	})

	// Seed a held deployment request directly.
	reqID := ids.New().String()
	repoID := "repo-1"
	qid := "qci-rr-1"
	_, err = store.New(pool).InsertDeploymentRequest(ctx, store.InsertDeploymentRequestParams{
		ID:                        reqID,
		ApplicationName:           "qits-demo",
		Version:                   "2026.1220.100000",
		EnvironmentID:             &envID,
		RepoID:                    &repoID,
		QualityGate:               "UNMET",
		CreatedAt:                 time.Now().UTC(),
		DeployHold:                true,
		ReleaseRequestQualifiedID: &qid,
	})
	if err != nil {
		t.Fatal(err)
	}

	// List by environmentId.
	list, err := eng.ListRequests(ctx, envID, "", "", "", "", false)
	if err != nil || len(list) != 1 || list[0].ID != reqID {
		t.Fatalf("ListRequests unexpected: %+v, err=%v", list, err)
	}

	// Approve creates a QUEUED deployment and settles gate to MET.
	approved, err := eng.ApproveRequest(ctx, reqID, "alice")
	if err != nil {
		t.Fatalf("ApproveRequest failed: %v", err)
	}
	if approved.DeploymentRequest.QualityGate != "MET" || approved.Deployment == nil || approved.Deployment.Status != "QUEUED" {
		t.Fatalf("unexpected approve response: %+v", approved)
	}

	// Second approve fails with 409.
	if _, err := eng.ApproveRequest(ctx, reqID, "alice"); err == nil {
		t.Fatal("expected 409 on double approve")
	}

	// Sibling decline fails with 409 because reqID on same qci-rr-1 was already approved!
	sibID := ids.New().String()
	_, err = store.New(pool).InsertDeploymentRequest(ctx, store.InsertDeploymentRequestParams{
		ID:                        sibID,
		ApplicationName:           "qits-demo-worker",
		Version:                   "2026.1220.100000",
		EnvironmentID:             &envID,
		RepoID:                    &repoID,
		QualityGate:               "UNMET",
		CreatedAt:                 time.Now().UTC(),
		DeployHold:                true,
		ReleaseRequestQualifiedID: &qid,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.DeclineRequest(ctx, sibID, "too late", "bob"); err == nil {
		t.Fatal("expected 409 declining sibling after approval on same release request")
	}
}
