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
