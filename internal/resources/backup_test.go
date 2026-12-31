package resources

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestBackupAccessLifecycleAndReadOnly(t *testing.T) {
	ctx := context.Background()
	f := newPgFixture(t)

	// Provision two databases: one we grant access to, one we do not.
	if _, err := f.EnsureDatabase(ctx, "platform", "qits_alpha", "qits_alpha", "alpha-pass", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := f.EnsureDatabase(ctx, "platform", "qits_secret", "qits_secret", "secret-pass", nil); err != nil {
		t.Fatal(err)
	}

	// Create tables & data in qits_alpha.
	alphaConn, err := f.server.Open("qits_alpha", "alpha-pass", "qits_alpha")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := alphaConn.Exec(ctx, `
		CREATE TABLE keep_me (id int PRIMARY KEY, body text);
		INSERT INTO keep_me VALUES (1, 'hello');
		CREATE TABLE skip_me (id int PRIMARY KEY, payload text);
		INSERT INTO skip_me SELECT g, repeat('x', 1000) FROM generate_series(1, 50) g;
	`); err != nil {
		t.Fatal(err)
	}
	alphaConn.Close(ctx)

	// Request backup access for qits_alpha with skip_me + non-existent table.
	grant, err := f.CreateBackupAccess(ctx, "platform", []BackupDatabaseRequest{
		{
			Database: "qits_alpha",
			ExcludedTables: []BackupTableRef{
				{Schema: "public", Table: "skip_me"},
				{Schema: "public", Table: "does_not_exist"},
			},
		},
	}, 10*time.Minute)
	if err != nil {
		t.Fatalf("CreateBackupAccess failed: %v", err)
	}
	if !strings.HasPrefix(grant.RoleName, BackupRolePrefix) || grant.Password == "" || grant.GrantID == "" {
		t.Fatalf("unexpected grant identity: %+v", grant)
	}
	if err := ValidateBackupGrantID(grant.GrantID); err != nil {
		t.Fatalf("generated grantId %q failed validation: %v", grant.GrantID, err)
	}
	if grant.RoleName != BackupRoleName(grant.GrantID) {
		t.Fatalf("expected roleName %q, got %q", BackupRoleName(grant.GrantID), grant.RoleName)
	}
	if err := ValidateBackupGrantID("0123456789abcdef"); err == nil {
		t.Fatal("expected non-UUID grantId to be rejected")
	}
	if len(grant.Databases) != 1 || grant.Databases[0].SizeBytes <= 0 {
		t.Fatalf("expected positive database size, got %+v", grant.Databases)
	}
	if len(grant.Databases[0].ExcludedTables) != 2 {
		t.Fatalf("expected 2 excluded table sizes, got %+v", grant.Databases[0].ExcludedTables)
	}
	if grant.Databases[0].ExcludedTables[0].SizeBytes <= 0 {
		t.Fatalf("expected positive size for skip_me, got %d", grant.Databases[0].ExcludedTables[0].SizeBytes)
	}
	if grant.Databases[0].ExcludedTables[1].SizeBytes != 0 {
		t.Fatalf("expected 0 size for non-existent table, got %d", grant.Databases[0].ExcludedTables[1].SizeBytes)
	}

	// Verify the backup role can SELECT from qits_alpha.
	roConn, err := f.server.Open(grant.RoleName, grant.Password, "qits_alpha")
	if err != nil {
		t.Fatalf("backup role could not connect to qits_alpha: %v", err)
	}
	var body string
	if err := roConn.QueryRow(ctx, "SELECT body FROM keep_me WHERE id = 1").Scan(&body); err != nil || body != "hello" {
		t.Fatalf("backup role SELECT failed: body=%q err=%v", body, err)
	}
	// Verify the backup role CANNOT write.
	if _, err := roConn.Exec(ctx, "INSERT INTO keep_me VALUES (2, 'nope')"); err == nil {
		t.Fatal("expected backup role INSERT to fail, but it succeeded")
	}

	// Verify the backup role CANNOT connect to unrequested qits_secret.
	if badConn, err := f.server.Open(grant.RoleName, grant.Password, "qits_secret"); err == nil {
		badConn.Close(ctx)
		t.Fatal("expected backup role to be refused CONNECT on qits_secret")
	}

	// Keep roConn open while revoking to verify active sessions are terminated cleanly.
	if err := f.RevokeBackupAccess(ctx, "platform", grant.GrantID); err != nil {
		t.Fatalf("RevokeBackupAccess failed: %v", err)
	}
	roConn.Close(ctx)

	// Revoking again is idempotent.
	if err := f.RevokeBackupAccess(ctx, "platform", grant.GrantID); err != nil {
		t.Fatalf("second RevokeBackupAccess failed: %v", err)
	}

	// Role is gone.
	if badConn, err := f.server.Open(grant.RoleName, grant.Password, "qits_alpha"); err == nil {
		badConn.Close(ctx)
		t.Fatal("expected revoked role login to fail")
	}

	// Verify SweepExpiredBackupRoles drops expired qits_backup_* roles and leaves unexpired ones.
	expiredGrant, err := f.CreateBackupAccess(ctx, "platform", []BackupDatabaseRequest{{Database: "qits_alpha"}}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	activeGrant, err := f.CreateBackupAccess(ctx, "platform", []BackupDatabaseRequest{{Database: "qits_alpha"}}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	// Backdate expiredGrant's VALID UNTIL in Postgres so sweep picks it up immediately.
	if _, err := f.Run(ctx, "platform", []string{
		"ALTER ROLE " + expiredGrant.RoleName + " VALID UNTIL '2020-01-01T00:00:00Z'",
	}); err != nil {
		t.Fatal(err)
	}
	dropped, err := f.SweepExpiredBackupRoles(ctx, "platform")
	if err != nil {
		t.Fatalf("SweepExpiredBackupRoles failed: %v", err)
	}
	if dropped != 1 {
		t.Fatalf("expected 1 expired role dropped, got %d", dropped)
	}
	if c, err := f.server.Open(activeGrant.RoleName, activeGrant.Password, "qits_alpha"); err != nil {
		t.Fatalf("expected active grant to remain valid: %v", err)
	} else {
		c.Close(ctx)
	}
	if err := f.RevokeBackupAccess(ctx, "platform", activeGrant.GrantID); err != nil {
		t.Fatal(err)
	}
}

func TestRestoreAccessTerminatesConnectionsResetsSchemasAndPreservesOwnership(t *testing.T) {
	ctx := context.Background()
	f := newPgFixture(t)

	if _, err := f.EnsureDatabase(ctx, "platform", "qits_alpha", "qits_alpha", "alpha-pass", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := f.EnsureDatabase(ctx, "platform", "qits_other", "qits_other", "other-pass", nil); err != nil {
		t.Fatal(err)
	}

	// Populate qits_alpha (both public and a custom schema) and qits_other.
	alphaConn, err := f.server.Open("qits_alpha", "alpha-pass", "qits_alpha")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := alphaConn.Exec(ctx, `
		CREATE TABLE public.keep_me (id int PRIMARY KEY, body text);
		INSERT INTO public.keep_me VALUES (1, 'post-backup-mutated'), (2, 'stale-row');
		CREATE SCHEMA extra_schema;
		CREATE TABLE extra_schema.stale_tbl (id int PRIMARY KEY);
	`); err != nil {
		t.Fatal(err)
	}
	// Intentionally keep alphaConn open to verify CreateRestoreAccess terminates it.
	defer alphaConn.Close(ctx)

	otherConn, err := f.server.Open("qits_other", "other-pass", "qits_other")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := otherConn.Exec(ctx, `CREATE TABLE public.untouched (id int PRIMARY KEY); INSERT INTO public.untouched VALUES (42);`); err != nil {
		t.Fatal(err)
	}
	otherConn.Close(ctx)

	// Refuses system databases.
	if _, err := f.CreateRestoreAccess(ctx, "platform", []BackupDatabaseRequest{{Database: "postgres"}}, 10*time.Minute); err == nil {
		t.Fatal("expected CreateRestoreAccess to refuse system database postgres")
	}

	// Request restore access for qits_alpha.
	grant, err := f.CreateRestoreAccess(ctx, "platform", []BackupDatabaseRequest{{Database: "qits_alpha"}}, 10*time.Minute)
	if err != nil {
		t.Fatalf("CreateRestoreAccess failed: %v", err)
	}
	if !strings.HasPrefix(grant.RoleName, BackupRolePrefix) || grant.Password == "" || grant.GrantID == "" {
		t.Fatalf("unexpected restore grant identity: %+v", grant)
	}

	// The previously open app connection must have been terminated.
	if _, err := alphaConn.Exec(ctx, "SELECT 1"); err == nil {
		t.Fatal("expected active app session on qits_alpha to be terminated by CreateRestoreAccess")
	}

	// The restore role must NOT be able to connect to unrequested qits_other.
	if badConn, err := f.server.Open(grant.RoleName, grant.Password, "qits_other"); err == nil {
		badConn.Close(ctx)
		t.Fatal("expected restore role to be refused CONNECT on qits_other")
	}

	// Simulate plain-SQL pg_dump (--format=plain --no-owner --no-acl) restore into qits_alpha:
	// recreating the exact same table name must succeed with zero "relation already exists" error.
	restoreConn, err := f.server.Open(grant.RoleName, grant.Password, "qits_alpha")
	if err != nil {
		t.Fatalf("restore role could not connect to qits_alpha: %v", err)
	}
	if _, err := restoreConn.Exec(ctx, `
		SELECT pg_catalog.set_config('search_path', '', false);
		CREATE TABLE public.keep_me (id int PRIMARY KEY, body text);
		INSERT INTO public.keep_me VALUES (1, 'restored-from-backup');
		CREATE SCHEMA restored_extra;
		CREATE TABLE restored_extra.notes (id int PRIMARY KEY, note text);
		INSERT INTO restored_extra.notes VALUES (1, 'ok');
	`); err != nil {
		t.Fatalf("plain-SQL restore into reset database failed: %v", err)
	}

	// Verify stale extra_schema was dropped and restored objects are owned by qits_alpha (not the ephemeral role).
	var extraExists bool
	if err := restoreConn.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname = 'extra_schema')").Scan(&extraExists); err != nil {
		t.Fatal(err)
	}
	if extraExists {
		t.Fatal("expected pre-restore extra_schema to be dropped")
	}
	var tableOwner string
	if err := restoreConn.QueryRow(ctx, "SELECT tableowner FROM pg_tables WHERE schemaname = 'public' AND tablename = 'keep_me'").Scan(&tableOwner); err != nil {
		t.Fatal(err)
	}
	if tableOwner != "qits_alpha" {
		t.Fatalf("restored table owner = %q, want qits_alpha", tableOwner)
	}
	restoreConn.Close(ctx)

	// Revoke must succeed cleanly (ephemeral role owns zero objects).
	if err := f.RevokeBackupAccess(ctx, "platform", grant.GrantID); err != nil {
		t.Fatalf("RevokeBackupAccess on restore role failed: %v", err)
	}
	if badConn, err := f.server.Open(grant.RoleName, grant.Password, "qits_alpha"); err == nil {
		badConn.Close(ctx)
		t.Fatal("expected revoked restore role login to fail")
	}

	// Component app role qits_alpha must have full read/write/DDL usability on restored objects.
	appAfter, err := f.server.Open("qits_alpha", "alpha-pass", "qits_alpha")
	if err != nil {
		t.Fatalf("app role reconnect after restore failed: %v", err)
	}
	defer appAfter.Close(ctx)
	var body string
	if err := appAfter.QueryRow(ctx, "SELECT body FROM public.keep_me WHERE id = 1").Scan(&body); err != nil || body != "restored-from-backup" {
		t.Fatalf("app SELECT after restore: body=%q err=%v", body, err)
	}
	if _, err := appAfter.Exec(ctx, "INSERT INTO public.keep_me VALUES (3, 'new-write'); ALTER TABLE public.keep_me ADD COLUMN extra text;"); err != nil {
		t.Fatalf("app write/DDL after restore failed: %v", err)
	}

	// Unrequested qits_other must be completely untouched.
	otherAfter, err := f.server.Open("qits_other", "other-pass", "qits_other")
	if err != nil {
		t.Fatal(err)
	}
	defer otherAfter.Close(ctx)
	var untouched int
	if err := otherAfter.QueryRow(ctx, "SELECT id FROM public.untouched").Scan(&untouched); err != nil || untouched != 42 {
		t.Fatalf("qits_other was affected: id=%d err=%v", untouched, err)
	}

	// Expired restore roles are swept by SweepExpiredBackupRoles.
	expGrant, err := f.CreateRestoreAccess(ctx, "platform", []BackupDatabaseRequest{{Database: "qits_alpha"}}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Run(ctx, "platform", []string{
		"ALTER ROLE " + expGrant.RoleName + " VALID UNTIL '2020-01-01T00:00:00Z'",
	}); err != nil {
		t.Fatal(err)
	}
	dropped, err := f.SweepExpiredBackupRoles(ctx, "platform")
	if err != nil || dropped != 1 {
		t.Fatalf("SweepExpiredBackupRoles on restore role: dropped=%d err=%v", dropped, err)
	}
}
