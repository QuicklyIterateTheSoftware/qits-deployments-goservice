package backups_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/backups"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/projects"
	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

type staticToken string

func (s staticToken) Token(context.Context) (string, error) { return string(s), nil }

func TestPlanResolvesMultiProjectDefaultsExclusionsAndDiff(t *testing.T) {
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
	if _, err := pool.Exec(ctx, `TRUNCATE TABLE pd_environment, pd_deployment, pd_deployment_request, pd_prepared_spec, pd_resource, pd_project CASCADE`); err != nil {
		t.Fatal(err)
	}

	// Seed environments & projects.
	now := time.Now().UTC()
	if _, err := pool.Exec(ctx, `INSERT INTO pd_environment (id, name, network, designated, created_at) VALUES ('env-platform', 'platform', 'qits-net', true, $1)`, now); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO pd_project (slug, project_id, present, supports_environments, event_id, occurred_at)
		VALUES ('photos', 'proj-photos', true, false, 'ev-1', $1)`, now); err != nil {
		t.Fatal(err)
	}

	// 1) qits-release: multi-DB (db + eventstream outbox), entities.json v3 exclusions, no backup.yml -> default 7 daily.
	//    Has a newer deployment request with a changed backup.yml -> latestReleaseDiffers=true.
	releaseSpec, _ := json.Marshal(spec.Spec{
		Declared: true,
		Resources: []spec.ResourceSpec{
			{Type: spec.ResourcePostgres, Name: "db", Database: "qits_release"},
			{Type: spec.ResourcePostgres, Name: "eventstream", Database: "qits_release_eventstream"},
		},
	})
	if _, err := pool.Exec(ctx, `INSERT INTO pd_deployment (id, application_name, environment_id, commit_sha, status, created_at, version)
		VALUES ('dep-rel', 'qits-release', 'env-platform', 'sha-rel-1', 'ACTIVE', $1, '1.0.0')`, now); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO pd_prepared_spec (deployment_id, commit_sha, spec, stored_at) VALUES ('dep-rel', 'sha-rel-1', $1, $2)`, releaseSpec, now); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO pd_deployment_request (id, application_name, version, environment_id, repo_id, repo_name, project_id, quality_gate, deployment_id, created_at, commit_sha)
		VALUES ('req-rel-1', 'qits-release', '1.0.0', 'env-platform', 'repo-rel', 'qits-release-service', 'qits', 'PASSED', 'dep-rel', $1, 'sha-rel-1'),
		       ('req-rel-2', 'qits-release', '1.1.0', 'env-platform', 'repo-rel', 'qits-release-service', 'qits', 'PASSED', NULL, $2, 'sha-rel-2')`,
		now, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO pd_resource (id, application_name, environment_name, resource_name, resource_type, database_name, role_name, password, created_at, server)
		VALUES ('res-rel-1', 'qits-release', 'platform', 'db', 'postgresql', 'qits_release', 'qits_release', 'pw', $1, 'private'),
		       ('res-rel-2', 'qits-release', 'platform', 'eventstream', 'postgresql', 'qits_release_eventstream', 'qits_release_eventstream', 'pw', $1, 'private')`, now); err != nil {
		t.Fatal(err)
	}

	// 2) qits-artifacts: backup: false -> nothingToBackUp=true.
	artifactsSpec, _ := json.Marshal(spec.Spec{
		Declared:  true,
		Resources: []spec.ResourceSpec{{Type: spec.ResourcePostgres, Name: "db", Database: "qits_artifacts"}},
		Volumes:   []spec.VolumeSpec{{Scope: spec.VolumePrivate, Name: "data", Target: "/data"}},
	})
	if _, err := pool.Exec(ctx, `INSERT INTO pd_deployment (id, application_name, environment_id, commit_sha, status, created_at, version)
		VALUES ('dep-art', 'qits-artifacts', 'env-platform', 'sha-art-1', 'ACTIVE', $1, '2.0.0')`, now); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO pd_prepared_spec (deployment_id, commit_sha, spec, stored_at) VALUES ('dep-art', 'sha-art-1', $1, $2)`, artifactsSpec, now); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO pd_deployment_request (id, application_name, version, environment_id, repo_id, repo_name, project_id, quality_gate, deployment_id, created_at, commit_sha)
		VALUES ('req-art-1', 'qits-artifacts', '2.0.0', 'env-platform', 'repo-art', 'qits-artifacts-goservice', 'qits', 'PASSED', 'dep-art', $1, 'sha-art-1')`, now); err != nil {
		t.Fatal(err)
	}

	// 3) photos-gallery in project "photos": two private directories with different policies.
	photosSpec, _ := json.Marshal(spec.Spec{
		Declared: true,
		Volumes: []spec.VolumeSpec{
			{Scope: spec.VolumePrivate, Name: "pictures", Target: "/pictures"},
			{Scope: spec.VolumePrivate, Name: "thumbnails", Target: "/thumbnails"},
		},
	})
	if _, err := pool.Exec(ctx, `INSERT INTO pd_deployment (id, application_name, environment_id, commit_sha, status, created_at, version)
		VALUES ('dep-pho', 'photos-gallery', 'env-platform', 'sha-pho-1', 'ACTIVE', $1, '0.1.0')`, now); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO pd_prepared_spec (deployment_id, commit_sha, spec, stored_at) VALUES ('dep-pho', 'sha-pho-1', $1, $2)`, photosSpec, now); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO pd_deployment_request (id, application_name, version, environment_id, repo_id, repo_name, project_id, quality_gate, deployment_id, created_at, commit_sha)
		VALUES ('req-pho-1', 'photos-gallery', '0.1.0', 'env-platform', 'repo-pho', 'photos-gallery-service', 'proj-photos', 'PASSED', 'dep-pho', $1, 'sha-pho-1')`, now); err != nil {
		t.Fatal(err)
	}

	// Mock githost serving catalog components, backup.yml, and docs/entities.json.
	githostSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/githost/api/projects/qits/repositories":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"repositories": []map[string]any{
					{"id": "repo-rel", "name": "qits-release-service", "component": "qits-release"},
					{"id": "repo-art", "name": "qits-artifacts-goservice", "component": "qits-artifacts"},
				},
			})
		case r.URL.Path == "/githost/api/projects/photos/repositories":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"repositories": []map[string]any{
					{"id": "repo-pho", "name": "photos-gallery-service", "component": "gallery"},
				},
			})
		case strings.HasSuffix(r.URL.Path, "/qits/qits-release-service/blob/sha-rel-1/docs/entities.json"):
			_, _ = w.Write([]byte(`{"formatVersion":3,"entities":[{"table":"release_report_test","backedUp":false,"backupExcludedReason":"test history"},{"table":"signing_key","backedUp":true,"backupExcludedReason":null}]}`))
		case strings.HasSuffix(r.URL.Path, "/qits/qits-release-service/blob/sha-rel-2/.config/qits/backup.yml"):
			_, _ = w.Write([]byte("copies: { daily: 14 }\n"))
		case strings.HasSuffix(r.URL.Path, "/qits/qits-artifacts-goservice/blob/sha-art-1/.config/qits/backup.yml"):
			_, _ = w.Write([]byte("backup: false\nreason: images and packages are built again from git\n"))
		case strings.HasSuffix(r.URL.Path, "/photos/photos-gallery-service/blob/sha-pho-1/.config/qits/backup.yml"):
			_, _ = w.Write([]byte("copies: { daily: 7, weekly: 4 }\nfiles:\n  pictures: { copies: { daily: 7, monthly: 12 } }\n  thumbnails: { backup: false, reason: made again from the pictures }\n"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer githostSrv.Close()

	svc := &backups.Service{
		Pool:     pool,
		GitHost:  &peers.GitHostClient{BaseURL: githostSrv.URL, Tokens: staticToken("tok")},
		Projects: &projects.Directory{Pool: pool},
		NodesOf: func(context.Context) func(string) string {
			return func(service string) string { return "ubuntu-16gb-fsn1-1" }
		},
		Environment: "platform",
	}

	plan, err := svc.Plan(ctx)
	if err != nil {
		t.Fatalf("Plan failed: %v", err)
	}
	if len(plan.Components) != 3 {
		t.Fatalf("expected 3 components, got %d", len(plan.Components))
	}

	byApp := map[string]apigen.BackupComponentPlan{}
	for _, c := range plan.Components {
		byApp[c.ApplicationName] = c
	}

	// Verify photos-gallery.
	pho := byApp["photos-gallery"]
	if pho.ProjectSlug != "photos" || pho.Component != "gallery" || pho.NothingToBackUp || pho.Node != "ubuntu-16gb-fsn1-1" {
		t.Fatalf("unexpected photos plan: %+v", pho)
	}
	if len(pho.Directories) != 2 {
		t.Fatalf("expected 2 directories for photos, got %d", len(pho.Directories))
	}
	if pho.Directories[0].HostPath != "/srv/photos/gallery/pictures" || !pho.Directories[0].BackedUp || *pho.Directories[0].Copies.Monthly != 12 {
		t.Fatalf("unexpected pictures dir: %+v", pho.Directories[0])
	}
	if pho.Directories[1].HostPath != "/srv/photos/gallery/thumbnails" || pho.Directories[1].BackedUp || pho.Directories[1].Reason == nil {
		t.Fatalf("unexpected thumbnails dir: %+v", pho.Directories[1])
	}

	// Verify qits-artifacts.
	art := byApp["qits-artifacts"]
	if art.BackedUp || !art.NothingToBackUp || art.Source != apigen.BackupPolicySourceDeclared || art.Reason == nil {
		t.Fatalf("unexpected artifacts plan: %+v", art)
	}
	if len(art.Databases) != 1 || art.Databases[0].BackedUp {
		t.Fatalf("expected artifacts db excluded: %+v", art.Databases)
	}
	if len(art.Directories) != 1 || art.Directories[0].BackedUp || art.Directories[0].HostPath != "/srv/qits/qits-artifacts/data" {
		t.Fatalf("expected artifacts dir excluded with /srv path: %+v", art.Directories)
	}

	// Verify qits-release.
	rel := byApp["qits-release"]
	if !rel.BackedUp || rel.Source != apigen.BackupPolicySourceDefault || rel.NothingToBackUp {
		t.Fatalf("unexpected release plan: %+v", rel)
	}
	if !rel.LatestReleaseDiffers || rel.LatestVersion == nil || *rel.LatestVersion != "1.1.0" {
		t.Fatalf("expected latestReleaseDiffers=true (1.1.0), got differs=%v latest=%v", rel.LatestReleaseDiffers, rel.LatestVersion)
	}
	if len(rel.Databases) != 2 {
		t.Fatalf("expected 2 databases (db + eventstream), got %+v", rel.Databases)
	}
	// Primary db gets excludedTables from entities.json; eventstream does not.
	if rel.Databases[0].ResourceName != "db" || len(rel.Databases[0].ExcludedTables) != 1 || rel.Databases[0].ExcludedTables[0].Table != "release_report_test" {
		t.Fatalf("expected release_report_test excluded on primary db, got %+v", rel.Databases[0])
	}
	if rel.Databases[1].ResourceName != "eventstream" || len(rel.Databases[1].ExcludedTables) != 0 {
		t.Fatalf("expected no excluded tables on eventstream db, got %+v", rel.Databases[1])
	}
}

type stubAccessPg struct {
	backupCalls  int
	restoreCalls int
}

func (*stubAccessPg) Configured() bool { return true }
func (s *stubAccessPg) CreateBackupAccess(_ context.Context, envName string, dbs []resources.BackupDatabaseRequest, _ time.Duration) (resources.BackupAccessGrant, error) {
	s.backupCalls++
	return resources.BackupAccessGrant{GrantID: "00000000-0000-4000-8000-000000000001", EnvironmentName: envName, RoleName: "qits_backup_ro", Password: "pw"}, nil
}
func (s *stubAccessPg) CreateRestoreAccess(_ context.Context, envName string, dbs []resources.BackupDatabaseRequest, _ time.Duration) (resources.BackupAccessGrant, error) {
	s.restoreCalls++
	return resources.BackupAccessGrant{GrantID: "00000000-0000-4000-8000-000000000002", EnvironmentName: envName, RoleName: "qits_backup_rw", Password: "pw"}, nil
}
func (*stubAccessPg) RevokeBackupAccess(context.Context, string, string) error     { return nil }
func (*stubAccessPg) SweepExpiredBackupRoles(context.Context, string) (int, error) { return 0, nil }

func TestCreateDatabaseAccessModeDispatch(t *testing.T) {
	pg := &stubAccessPg{}
	svc := &backups.Service{Pg: pg, Environment: "platform"}
	ctx := context.Background()

	// Default (nil mode) -> backup.
	if _, err := svc.CreateDatabaseAccess(ctx, apigen.BackupDatabaseAccessRequest{
		Databases: []apigen.BackupDatabaseAccessItem{{Database: "qits_alpha"}},
	}); err != nil {
		t.Fatalf("default mode failed: %v", err)
	}
	if pg.backupCalls != 1 || pg.restoreCalls != 0 {
		t.Fatalf("default mode calls: backup=%d restore=%d", pg.backupCalls, pg.restoreCalls)
	}

	// Explicit mode="restore" -> restore.
	restoreMode := "restore"
	if _, err := svc.CreateDatabaseAccess(ctx, apigen.BackupDatabaseAccessRequest{
		Mode:      &restoreMode,
		Databases: []apigen.BackupDatabaseAccessItem{{Database: "qits_alpha"}},
	}); err != nil {
		t.Fatalf("restore mode failed: %v", err)
	}
	if pg.backupCalls != 1 || pg.restoreCalls != 1 {
		t.Fatalf("restore mode calls: backup=%d restore=%d", pg.backupCalls, pg.restoreCalls)
	}

	// Invalid mode -> error.
	badMode := "superuser"
	if _, err := svc.CreateDatabaseAccess(ctx, apigen.BackupDatabaseAccessRequest{
		Mode:      &badMode,
		Databases: []apigen.BackupDatabaseAccessItem{{Database: "qits_alpha"}},
	}); err == nil {
		t.Fatal("expected invalid mode to fail")
	}
}
