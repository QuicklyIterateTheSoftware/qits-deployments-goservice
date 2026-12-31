package resources

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

const (
	// BackupRolePrefix prefixes every ephemeral read-only role minted for backups.
	BackupRolePrefix = "qits_backup_"

	DefaultBackupAccessTTL = time.Hour
	MinBackupAccessTTL     = time.Minute
	MaxBackupAccessTTL     = 4 * time.Hour
)

var (
	backupGrantIDPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
	pgIdentPattern       = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]{0,62}$`)
)

// BackupTableRef identifies a table whose size is measured during backup access issuance.
type BackupTableRef struct {
	Schema string
	Table  string
}

// BackupDatabaseRequest asks for read-only access to one database and optional excluded-table sizes.
type BackupDatabaseRequest struct {
	Database       string
	ExcludedTables []BackupTableRef
}

// BackupTableSize is the total relation size (table + indexes + TOAST) in bytes of one excluded table.
type BackupTableSize struct {
	Schema    string
	Table     string
	SizeBytes int64
}

// BackupDatabaseSize is the size of one database and its requested excluded tables.
type BackupDatabaseSize struct {
	Database       string
	SizeBytes      int64
	ExcludedTables []BackupTableSize
}

// BackupAccessGrant is a short-lived read-only Postgres role issued for a backup run.
type BackupAccessGrant struct {
	GrantID         string
	EnvironmentName string
	Host            string
	Port            int
	RoleName        string
	Password        string
	ExpiresAt       time.Time
	Databases       []BackupDatabaseSize
}

// BackupAccessProvider issues, revokes, and sweeps ephemeral Postgres backup and restore roles.
type BackupAccessProvider interface {
	Configured() bool
	CreateBackupAccess(ctx context.Context, envName string, dbs []BackupDatabaseRequest, ttl time.Duration) (BackupAccessGrant, error)
	CreateRestoreAccess(ctx context.Context, envName string, dbs []BackupDatabaseRequest, ttl time.Duration) (BackupAccessGrant, error)
	RevokeBackupAccess(ctx context.Context, envName, grantID string) error
	SweepExpiredBackupRoles(ctx context.Context, envName string) (int, error)
}

// BackupRoleName maps a validated UUID grantID to its ephemeral Postgres role name.
func BackupRoleName(grantID string) string {
	return BackupRolePrefix + strings.ReplaceAll(strings.ToLower(grantID), "-", "")
}

// ValidateBackupGrantID checks that grantID is a UUID safe to map to qits_backup_<hex>.
func ValidateBackupGrantID(grantID string) error {
	if !backupGrantIDPattern.MatchString(grantID) {
		return domain.BadRequest("invalid backup grantId: must be a UUID")
	}
	return nil
}

func validatePGIdent(val, kind string) (string, error) {
	v := strings.TrimSpace(val)
	if !pgIdentPattern.MatchString(v) {
		return "", domain.BadRequest(fmt.Sprintf("invalid %s name %q", kind, val))
	}
	return v, nil
}

// CreateBackupAccess creates a short-lived read-only Postgres role (pg_read_all_data + CONNECT on the
// requested databases, with VALID UNTIL) and measures pg_database_size and excluded-table sizes.
func (p *PgServer) CreateBackupAccess(ctx context.Context, envName string, dbs []BackupDatabaseRequest, ttl time.Duration) (BackupAccessGrant, error) {
	if !p.Configured() {
		return BackupAccessGrant{}, &domain.HTTPError{Status: 503, Message: "postgres admin credentials are not configured"}
	}
	if len(dbs) == 0 {
		return BackupAccessGrant{}, domain.BadRequest("at least one database is required")
	}
	if ttl == 0 {
		ttl = DefaultBackupAccessTTL
	}
	if ttl < MinBackupAccessTTL || ttl > MaxBackupAccessTTL {
		return BackupAccessGrant{}, domain.BadRequest(fmt.Sprintf("ttlSeconds must be between %d and %d", int(MinBackupAccessTTL.Seconds()), int(MaxBackupAccessTTL.Seconds())))
	}

	normalized := make([]BackupDatabaseRequest, 0, len(dbs))
	seen := map[string]bool{}
	dbNames := make([]string, 0, len(dbs))
	for _, req := range dbs {
		dbName, err := domain.RequireDatabaseName(req.Database)
		if err != nil {
			return BackupAccessGrant{}, domain.BadRequest(err.Error())
		}
		if seen[dbName] {
			continue
		}
		seen[dbName] = true
		dbNames = append(dbNames, dbName)

		tables := make([]BackupTableRef, 0, len(req.ExcludedTables))
		for _, tbl := range req.ExcludedTables {
			schema := strings.TrimSpace(tbl.Schema)
			if schema == "" {
				schema = "public"
			}
			schema, err := validatePGIdent(schema, "schema")
			if err != nil {
				return BackupAccessGrant{}, err
			}
			table, err := validatePGIdent(tbl.Table, "table")
			if err != nil {
				return BackupAccessGrant{}, err
			}
			tables = append(tables, BackupTableRef{Schema: schema, Table: table})
		}
		normalized = append(normalized, BackupDatabaseRequest{Database: dbName, ExcludedTables: tables})
	}

	grantID := ids.New().String()
	password, err := randomHex(32)
	if err != nil {
		return BackupAccessGrant{}, err
	}
	roleName := BackupRoleName(grantID)
	expiresAt := time.Now().UTC().Add(ttl).Truncate(time.Second)

	ctx, cancel := context.WithTimeout(ctx, p.timeout())
	defer cancel()

	s, err := p.connect(ctx, envName, MaintenanceDB, password)
	if err != nil {
		return BackupAccessGrant{}, err
	}
	defer s.close()

	// Verify all requested databases exist and measure their sizes before creating the role.
	dbSizes, err := s.databaseSizes(ctx, dbNames)
	if err != nil {
		return BackupAccessGrant{}, err
	}
	for _, name := range dbNames {
		if _, ok := dbSizes[name]; !ok {
			return BackupAccessGrant{}, domain.NotFound("database not found on server: " + name)
		}
	}

	verifier, err := scramVerifier(password)
	if err != nil {
		return BackupAccessGrant{}, err
	}
	s.secrets = append(s.secrets, verifier)

	roleIdent := pgx.Identifier{roleName}.Sanitize()
	createSQL := fmt.Sprintf(
		"CREATE ROLE %s LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD '%s' VALID UNTIL '%s'",
		roleIdent, verifier, expiresAt.Format(time.RFC3339),
	)
	if err := s.exec(ctx, "creating backup role", createSQL); err != nil {
		return BackupAccessGrant{}, err
	}
	cleanup := func() {
		_ = s.dropBackupRole(ctx, roleName)
	}
	if err := s.exec(ctx, "granting pg_read_all_data", "GRANT pg_read_all_data TO "+roleIdent); err != nil {
		cleanup()
		return BackupAccessGrant{}, err
	}
	for _, req := range normalized {
		dbIdent := pgx.Identifier{req.Database}.Sanitize()
		if err := s.exec(ctx, "granting CONNECT on "+req.Database, "GRANT CONNECT ON DATABASE "+dbIdent+" TO "+roleIdent); err != nil {
			cleanup()
			return BackupAccessGrant{}, err
		}
	}
	s.close()

	// Measure excluded-table sizes inside each database that declares any.
	results := make([]BackupDatabaseSize, 0, len(normalized))
	for _, req := range normalized {
		entry := BackupDatabaseSize{
			Database:       req.Database,
			SizeBytes:      dbSizes[req.Database],
			ExcludedTables: make([]BackupTableSize, 0, len(req.ExcludedTables)),
		}
		if len(req.ExcludedTables) > 0 {
			tableSizes, err := p.measureTables(ctx, envName, req.Database, req.ExcludedTables)
			if err != nil {
				// Best-effort revoke before returning error.
				_ = p.RevokeBackupAccess(ctx, envName, grantID)
				return BackupAccessGrant{}, err
			}
			entry.ExcludedTables = tableSizes
		}
		results = append(results, entry)
	}

	host, port := ServerHost(envName), uint16(PostgresPort)
	if p.Address != nil {
		host, port = p.Address(envName)
	}
	return BackupAccessGrant{
		GrantID:         grantID,
		EnvironmentName: envName,
		Host:            host,
		Port:            int(port),
		RoleName:        roleName,
		Password:        password,
		ExpiresAt:       expiresAt,
		Databases:       results,
	}, nil
}

// CreateRestoreAccess prepares one or more component databases for a plain-SQL restore:
// it verifies every requested database exists and is owned by a non-superuser role, mints an
// ephemeral qits_backup_<grantID> role with per-database `SET role TO <dbOwner>` (so restored
// objects are owned by the component's app role and the ephemeral role owns nothing), terminates
// active non-self connections to each requested database, and resets all non-system schemas
// (recreating `public` owned by the database owner).
func (p *PgServer) CreateRestoreAccess(ctx context.Context, envName string, dbs []BackupDatabaseRequest, ttl time.Duration) (BackupAccessGrant, error) {
	if !p.Configured() {
		return BackupAccessGrant{}, &domain.HTTPError{Status: 503, Message: "postgres admin credentials are not configured"}
	}
	if len(dbs) == 0 {
		return BackupAccessGrant{}, domain.BadRequest("at least one database is required")
	}
	if ttl == 0 {
		ttl = DefaultBackupAccessTTL
	}
	if ttl < MinBackupAccessTTL || ttl > MaxBackupAccessTTL {
		return BackupAccessGrant{}, domain.BadRequest(fmt.Sprintf("ttlSeconds must be between %d and %d", int(MinBackupAccessTTL.Seconds()), int(MaxBackupAccessTTL.Seconds())))
	}

	dbNames := make([]string, 0, len(dbs))
	seen := map[string]bool{}
	for _, req := range dbs {
		dbName, err := domain.RequireDatabaseName(req.Database)
		if err != nil {
			return BackupAccessGrant{}, domain.BadRequest(err.Error())
		}
		if isSystemDatabase(dbName) {
			return BackupAccessGrant{}, domain.BadRequest("refusing restore access to system database: " + dbName)
		}
		if seen[dbName] {
			continue
		}
		seen[dbName] = true
		dbNames = append(dbNames, dbName)
	}

	grantID := ids.New().String()
	password, err := randomHex(32)
	if err != nil {
		return BackupAccessGrant{}, err
	}
	roleName := BackupRoleName(grantID)
	expiresAt := time.Now().UTC().Add(ttl).Truncate(time.Second)

	ctx, cancel := context.WithTimeout(ctx, p.timeout())
	defer cancel()

	s, err := p.connect(ctx, envName, MaintenanceDB, password)
	if err != nil {
		return BackupAccessGrant{}, err
	}
	defer s.close()

	infoByDB, err := s.databaseOwnersAndSizes(ctx, dbNames)
	if err != nil {
		return BackupAccessGrant{}, err
	}
	for _, name := range dbNames {
		info, ok := infoByDB[name]
		if !ok {
			return BackupAccessGrant{}, domain.NotFound("database not found on server: " + name)
		}
		if info.ownerIsSuperuser {
			return BackupAccessGrant{}, domain.BadRequest("refusing restore access to superuser-owned database: " + name)
		}
	}

	verifier, err := scramVerifier(password)
	if err != nil {
		return BackupAccessGrant{}, err
	}
	s.secrets = append(s.secrets, verifier)

	roleIdent := pgx.Identifier{roleName}.Sanitize()
	createSQL := fmt.Sprintf(
		"CREATE ROLE %s LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD '%s' VALID UNTIL '%s'",
		roleIdent, verifier, expiresAt.Format(time.RFC3339),
	)
	if err := s.exec(ctx, "creating restore role", createSQL); err != nil {
		return BackupAccessGrant{}, err
	}
	cleanup := func() {
		_ = p.RevokeBackupAccess(ctx, envName, grantID)
	}

	for _, name := range dbNames {
		info := infoByDB[name]
		dbIdent := pgx.Identifier{name}.Sanitize()
		ownerIdent := pgx.Identifier{info.owner}.Sanitize()
		if err := s.exec(ctx, "granting CONNECT on "+name, "GRANT CONNECT ON DATABASE "+dbIdent+" TO "+roleIdent); err != nil {
			_ = s.dropBackupRole(ctx, roleName)
			return BackupAccessGrant{}, err
		}
		if err := s.exec(ctx, "granting owner role "+info.owner, "GRANT "+ownerIdent+" TO "+roleIdent); err != nil {
			_ = s.dropBackupRole(ctx, roleName)
			return BackupAccessGrant{}, err
		}
		if err := s.exec(ctx, "setting default role for "+name, "ALTER ROLE "+roleIdent+" IN DATABASE "+dbIdent+" SET role TO "+ownerIdent); err != nil {
			_ = s.dropBackupRole(ctx, roleName)
			return BackupAccessGrant{}, err
		}
	}

	// Terminate active non-self sessions on each target database and reset its schemas cleanly.
	for _, name := range dbNames {
		if _, err := s.conn.Exec(ctx,
			"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
			name,
		); err != nil {
			_ = s.dropBackupRole(ctx, roleName)
			return BackupAccessGrant{}, s.failed("terminating active sessions on "+name, err)
		}
	}
	s.close()

	results := make([]BackupDatabaseSize, 0, len(dbNames))
	for _, name := range dbNames {
		info := infoByDB[name]
		if err := p.resetDatabaseSchemas(ctx, envName, name, info.owner); err != nil {
			cleanup()
			return BackupAccessGrant{}, err
		}
		results = append(results, BackupDatabaseSize{
			Database:       name,
			SizeBytes:      info.sizeBytes,
			ExcludedTables: []BackupTableSize{},
		})
	}

	host, port := ServerHost(envName), uint16(PostgresPort)
	if p.Address != nil {
		host, port = p.Address(envName)
	}
	return BackupAccessGrant{
		GrantID:         grantID,
		EnvironmentName: envName,
		Host:            host,
		Port:            int(port),
		RoleName:        roleName,
		Password:        password,
		ExpiresAt:       expiresAt,
		Databases:       results,
	}, nil
}

func isSystemDatabase(name string) bool {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "postgres", "template0", "template1":
		return true
	default:
		return false
	}
}

type dbOwnerSize struct {
	owner            string
	ownerIsSuperuser bool
	sizeBytes        int64
}

func (s *pgSession) databaseOwnersAndSizes(ctx context.Context, dbNames []string) (map[string]dbOwnerSize, error) {
	quoted := make([]string, len(dbNames))
	for i, name := range dbNames {
		quoted[i] = "'" + strings.ReplaceAll(name, "'", "''") + "'"
	}
	query := "SELECT d.datname::text, pg_database_size(d.oid), r.rolname::text, r.rolsuper " +
		"FROM pg_database d JOIN pg_roles r ON r.oid = d.datdba " +
		"WHERE d.datname IN (" + strings.Join(quoted, ",") + ")"
	rows, err := s.conn.Query(ctx, query)
	if err != nil {
		return nil, s.failed("reading database owners and sizes", err)
	}
	defer rows.Close()
	out := make(map[string]dbOwnerSize, len(dbNames))
	for rows.Next() {
		var name string
		var info dbOwnerSize
		if err := rows.Scan(&name, &info.sizeBytes, &info.owner, &info.ownerIsSuperuser); err != nil {
			return nil, s.failed("scanning database owners and sizes", err)
		}
		out[name] = info
	}
	if err := rows.Err(); err != nil {
		return nil, s.failed("iterating database owners and sizes", err)
	}
	return out, nil
}

func (p *PgServer) resetDatabaseSchemas(ctx context.Context, envName, dbName, ownerRole string) error {
	in, err := p.connect(ctx, envName, dbName)
	if err != nil {
		return err
	}
	defer in.close()

	schemas, err := in.names(ctx, "listing schemas in "+dbName,
		"SELECT nspname::text FROM pg_namespace WHERE nspname NOT LIKE 'pg_%' AND nspname <> 'information_schema' ORDER BY 1")
	if err != nil {
		return err
	}
	for _, sch := range schemas {
		schIdent := pgx.Identifier{sch}.Sanitize()
		if err := in.exec(ctx, "dropping schema "+sch+" in "+dbName, "DROP SCHEMA IF EXISTS "+schIdent+" CASCADE"); err != nil {
			return err
		}
	}
	ownerIdent := pgx.Identifier{ownerRole}.Sanitize()
	if err := in.exec(ctx, "recreating schema public in "+dbName, "CREATE SCHEMA public AUTHORIZATION "+ownerIdent); err != nil {
		return err
	}
	return in.exec(ctx, "granting pg_toast usage in "+dbName, "GRANT USAGE ON SCHEMA pg_toast TO "+ownerIdent)
}

// RevokeBackupAccess terminates sessions of qits_backup_<grantID>, revokes its grants, and drops the role.
// It is idempotent: revoking an already-dropped grant succeeds.
func (p *PgServer) RevokeBackupAccess(ctx context.Context, envName, grantID string) error {
	if err := ValidateBackupGrantID(grantID); err != nil {
		return err
	}
	if !p.Configured() {
		return &domain.HTTPError{Status: 503, Message: "postgres admin credentials are not configured"}
	}
	ctx, cancel := context.WithTimeout(ctx, p.timeout())
	defer cancel()

	s, err := p.connect(ctx, envName, MaintenanceDB)
	if err != nil {
		return err
	}
	defer s.close()
	return s.dropBackupRole(ctx, BackupRoleName(grantID))
}

// SweepExpiredBackupRoles drops every qits_backup_* role whose VALID UNTIL has passed.
func (p *PgServer) SweepExpiredBackupRoles(ctx context.Context, envName string) (int, error) {
	if !p.Configured() {
		return 0, nil
	}
	ctx, cancel := context.WithTimeout(ctx, p.timeout())
	defer cancel()

	s, err := p.connect(ctx, envName, MaintenanceDB)
	if err != nil {
		return 0, err
	}
	defer s.close()

	expired, err := s.names(ctx, "listing expired backup roles",
		"SELECT rolname::text FROM pg_roles WHERE rolname LIKE 'qits_backup_%' AND rolvaliduntil IS NOT NULL AND rolvaliduntil < now() ORDER BY 1")
	if err != nil {
		return 0, err
	}
	dropped := 0
	for _, roleName := range expired {
		if err := s.dropBackupRole(ctx, roleName); err != nil {
			p.log().Warn("failed to drop expired backup role", "role", roleName, "environment", envName, "error", err)
			continue
		}
		dropped++
	}
	return dropped, nil
}

func (s *pgSession) databaseSizes(ctx context.Context, dbNames []string) (map[string]int64, error) {
	quoted := make([]string, len(dbNames))
	for i, name := range dbNames {
		quoted[i] = "'" + strings.ReplaceAll(name, "'", "''") + "'"
	}
	query := "SELECT datname::text, pg_database_size(oid) FROM pg_database WHERE datname IN (" + strings.Join(quoted, ",") + ")"
	rows, err := s.conn.Query(ctx, query)
	if err != nil {
		return nil, s.failed("measuring database sizes", err)
	}
	defer rows.Close()
	out := make(map[string]int64, len(dbNames))
	for rows.Next() {
		var name string
		var size int64
		if err := rows.Scan(&name, &size); err != nil {
			return nil, s.failed("reading database sizes", err)
		}
		out[name] = size
	}
	if err := rows.Err(); err != nil {
		return nil, s.failed("iterating database sizes", err)
	}
	return out, nil
}

func (p *PgServer) measureTables(ctx context.Context, envName, dbName string, tables []BackupTableRef) ([]BackupTableSize, error) {
	in, err := p.connect(ctx, envName, dbName)
	if err != nil {
		return nil, err
	}
	defer in.close()

	out := make([]BackupTableSize, 0, len(tables))
	for _, tbl := range tables {
		var size int64
		err := in.conn.QueryRow(ctx,
			"SELECT COALESCE(pg_total_relation_size(c.oid), 0) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname = $2",
			tbl.Schema, tbl.Table,
		).Scan(&size)
		if err != nil && err != pgx.ErrNoRows {
			return nil, in.failed("measuring table "+tbl.Schema+"."+tbl.Table, err)
		}
		out = append(out, BackupTableSize{
			Schema:    tbl.Schema,
			Table:     tbl.Table,
			SizeBytes: size,
		})
	}
	return out, nil
}

func (s *pgSession) dropBackupRole(ctx context.Context, roleName string) error {
	if !strings.HasPrefix(roleName, BackupRolePrefix) {
		return fmt.Errorf("refusing to drop non-backup role %q", roleName)
	}
	there, err := s.names(ctx, "looking for backup role", "SELECT rolname::text FROM pg_roles WHERE rolname = $1", roleName)
	if err != nil {
		return err
	}
	if len(there) == 0 {
		return nil
	}
	// Terminate any active sessions so DROP ROLE succeeds cleanly.
	if _, err := s.conn.Exec(ctx, "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = $1 AND pid <> pg_backend_pid()", roleName); err != nil {
		return s.failed("terminating sessions of backup role", err)
	}
	roleIdent := pgx.Identifier{roleName}.Sanitize()
	// Revoke CONNECT on all connectable databases.
	revokeAll := fmt.Sprintf(`DO $$
DECLARE d name;
BEGIN
  FOR d IN SELECT datname FROM pg_database WHERE datallowconn AND NOT datistemplate LOOP
    EXECUTE format('REVOKE CONNECT ON DATABASE %%I FROM %s', d);
  END LOOP;
END
$$`, roleIdent)
	if err := s.exec(ctx, "revoking database connect from backup role", revokeAll); err != nil {
		return err
	}
	if err := s.exec(ctx, "revoking pg_read_all_data from backup role", "REVOKE pg_read_all_data FROM "+roleIdent); err != nil {
		return err
	}
	return s.exec(ctx, "dropping backup role", "DROP ROLE IF EXISTS "+roleIdent)
}

func randomHex(nBytes int) (string, error) {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generating random token: %w", err)
	}
	return hex.EncodeToString(b), nil
}
