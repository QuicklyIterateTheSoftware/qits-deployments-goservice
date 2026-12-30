package resources

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
)

const (
	// pgJobTimeout is how long one job on a database server may take.
	pgJobTimeout = 2 * time.Minute
	// pgConnectTimeout is how long one connection may take to be made.
	pgConnectTimeout = 10 * time.Second
)

// PgServer sends SQL to the database server of an environment, signed in as its superuser (qits-5766).
// Each job has a connection of its own. Each statement is a call of its own outside a transaction, since
// CREATE DATABASE and DROP DATABASE refuse one.
//
// No password is ever in a statement, a URL, a log line or an error. An error is domain.NotReached unless
// the server itself refused.
type PgServer struct {
	User     string // postgres when blank
	Password string
	Log      *slog.Logger
	// Timeout bounds one job; zero means 2 minutes.
	Timeout time.Duration
	// Address is where the server of an environment listens; nil means ServerHost and PostgresPort.
	Address func(envName string) (host string, port uint16)
}

// PgRefusal is an answer of the server that is an error, in the server's words.
type PgRefusal struct {
	Code string // the SQLSTATE
	text string
}

func (r *PgRefusal) Error() string { return r.text }

// Configured reports whether there is a password to sign in with.
func (p *PgServer) Configured() bool { return p != nil && strings.TrimSpace(p.Password) != "" }

// AdminUser is the superuser that p signs in as.
func (p *PgServer) AdminUser() string {
	if p != nil && strings.TrimSpace(p.User) != "" {
		return p.User
	}
	return "postgres"
}

func (p *PgServer) log() *slog.Logger {
	if p.Log != nil {
		return p.Log
	}
	return slog.Default()
}

func (p *PgServer) timeout() time.Duration {
	if p.Timeout > 0 {
		return p.Timeout
	}
	return pgJobTimeout
}

// SignIn signs in to the server of envName and asks it something.
func (p *PgServer) SignIn(ctx context.Context, envName string) error {
	ctx, cancel := context.WithTimeout(ctx, p.timeout())
	defer cancel()
	s, err := p.connect(ctx, envName, MaintenanceDB)
	if err != nil {
		return err
	}
	defer s.close()
	return s.exec(ctx, "asking the server", "SELECT 1")
}

// Databases lists every database on the server of envName.
func (p *PgServer) Databases(ctx context.Context, envName string) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, p.timeout())
	defer cancel()
	s, err := p.connect(ctx, envName, MaintenanceDB)
	if err != nil {
		return nil, err
	}
	defer s.close()
	return s.names(ctx, "listing the databases", "SELECT datname FROM pg_database ORDER BY 1")
}

// Run runs statements in order and stops at the first error. ran is false when it is certain that none ran.
func (p *PgServer) Run(ctx context.Context, envName string, statements []string) (ran bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, p.timeout())
	defer cancel()
	s, err := p.connect(ctx, envName, MaintenanceDB)
	if err != nil {
		return false, err
	}
	defer s.close()
	for _, st := range statements {
		if err := s.exec(ctx, st, st); err != nil {
			return true, err
		}
	}
	return true, nil
}

// EnsureDatabase makes the role and its database, or brings those that are there to the same state. A
// stored password is never changed. The answer is the password in effect.
func (p *PgServer) EnsureDatabase(ctx context.Context, envName, dbName, roleName, freshPassword string, storedPassword *string) (string, error) {
	inEffect, err := freshPassword, checkNames(dbName, roleName)
	if storedPassword != nil {
		inEffect = *storedPassword
	}
	if err == nil {
		err = p.ensureDatabase(ctx, envName, dbName, roleName, inEffect, storedPassword != nil)
	}
	if err != nil {
		return "", fmt.Errorf("provisioning database %s in %s failed: %w", dbName, envName, err)
	}
	return inEffect, nil
}

func (p *PgServer) ensureDatabase(ctx context.Context, envName, dbName, roleName, password string, stored bool) error {
	ctx, cancel := context.WithTimeout(ctx, p.timeout())
	defer cancel()
	s, err := p.connect(ctx, envName, MaintenanceDB, password)
	if err != nil {
		return err
	}
	defer s.close()
	if err := s.ensureRole(ctx, roleName, password, stored); err != nil {
		return err
	}
	database, role := pgx.Identifier{dbName}.Sanitize(), pgx.Identifier{roleName}.Sanitize()
	revoke := func() error {
		return s.exec(ctx, "closing the database to other roles", "REVOKE ALL ON DATABASE "+database+" FROM public")
	}
	if err := lookAgain(func() (looked bool, err error) {
		db, err := s.database(ctx, dbName)
		if err != nil {
			return false, err
		}
		if db != nil && db.connLimit == -2 {
			// Postgres marks a database datconnlimit = -2 while dropping it; a crash mid-drop leaves it invalid.
			p.log().Warn("a half-dropped database was found and will be dropped before recreating it",
				"environment", envName, "database", dbName)
			if err := s.exec(ctx, "finishing the drop of an invalid database", "DROP DATABASE IF EXISTS "+database); err != nil {
				return true, err
			}
			db = nil
		}
		if db == nil {
			if err := s.exec(ctx, "creating the database", "CREATE DATABASE "+database+" OWNER "+role); err != nil {
				return false, err
			}
			return true, revoke()
		}
		if err := s.exec(ctx, "giving the database to its role", "ALTER DATABASE "+database+" OWNER TO "+role); err != nil {
			return true, err
		}
		if db.owner != roleName {
			p.log().Warn("a database had another owner and was taken over",
				"environment", envName, "database", dbName, "role", roleName, "previousOwner", db.owner)
		}
		if stored && db.hasACL {
			return true, nil
		}
		// An earlier try may have ended right after CREATE DATABASE. Then every role may still connect.
		return true, revoke()
	}); err != nil {
		return err
	}
	if err := s.exec(ctx, "letting pg_monitor connect", "GRANT CONNECT ON DATABASE "+database+" TO pg_monitor"); err != nil {
		return err
	}
	s.close()

	in, err := p.connect(ctx, envName, dbName, password)
	if err != nil {
		return err
	}
	defer in.close()
	return in.exec(ctx, "granting the use of pg_toast", "GRANT USAGE ON SCHEMA pg_toast TO "+role)
}

// EnsureMonitorRole makes a role that may read the statistics of the whole server.
func (p *PgServer) EnsureMonitorRole(ctx context.Context, envName, roleName, freshPassword string, storedPassword *string) (string, error) {
	inEffect, err := freshPassword, checkNames(roleName)
	if storedPassword != nil {
		inEffect = *storedPassword
	}
	if err == nil {
		err = p.ensureMonitorRole(ctx, envName, roleName, inEffect, storedPassword != nil)
	}
	if err != nil {
		return "", fmt.Errorf("provisioning monitor role %s in %s failed: %w", roleName, envName, err)
	}
	return inEffect, nil
}

func (p *PgServer) ensureMonitorRole(ctx context.Context, envName, roleName, password string, stored bool) error {
	ctx, cancel := context.WithTimeout(ctx, p.timeout())
	defer cancel()
	s, err := p.connect(ctx, envName, MaintenanceDB, password)
	if err != nil {
		return err
	}
	defer s.close()
	if err := s.ensureRole(ctx, roleName, password, stored); err != nil {
		return err
	}
	if err := s.exec(ctx, "granting pg_monitor", "GRANT pg_monitor TO "+pgx.Identifier{roleName}.Sanitize()); err != nil {
		return err
	}
	if err := s.exec(ctx, "letting pg_monitor connect to every database", grantConnectEverywhere); err != nil {
		return err
	}
	return lookAgain(func() (bool, error) {
		return false, s.exec(ctx, "creating the extension pg_stat_statements", "CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
	})
}

const grantConnectEverywhere = `DO $$
DECLARE d name;
BEGIN
  FOR d IN SELECT datname FROM pg_database WHERE datallowconn AND NOT datistemplate LOOP
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO pg_monitor', d);
  END LOOP;
END
$$`

// checkNames refuses a name that no resource can have.
func checkNames(names ...string) error {
	for _, n := range names {
		if _, err := domain.RequireDatabaseName(n); err != nil {
			return err
		}
	}
	return nil
}

// lookAgain runs try once more when what it wanted to create came to be meanwhile. final ends it whatever
// the error is.
func lookAgain(try func() (final bool, err error)) error {
	final, err := try()
	if err == nil || final || !alreadyThere(err) {
		return err
	}
	_, err = try()
	return err
}

func alreadyThere(err error) bool {
	var r *PgRefusal
	if !errors.As(err, &r) {
		return false
	}
	switch r.Code {
	case "42P04", "42710", "23505": // duplicate_database, duplicate_object, unique_violation
		return true
	}
	return false
}

// pgSession is one connection of one job.
type pgSession struct {
	conn    *pgx.Conn
	secrets []string
}

func (p *PgServer) connect(ctx context.Context, envName, database string, secrets ...string) (*pgSession, error) {
	host, port := ServerHost(envName), uint16(PostgresPort)
	if p.Address != nil {
		host, port = p.Address(envName)
	}
	s := &pgSession{secrets: append([]string{p.Password}, secrets...)}
	cfg, err := pgx.ParseConfig(fmt.Sprintf("host=%s port=%d sslmode=prefer", host, port))
	if err != nil {
		return nil, errors.New(redact(err.Error(), s.secrets...))
	}
	cfg.User, cfg.Password, cfg.Database = p.AdminUser(), p.Password, database
	cfg.ConnectTimeout = pgConnectTimeout
	cfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	cfg.RuntimeParams["application_name"] = "qits-deployments"
	// The simple protocol of pgx needs it, and a server may have another default.
	cfg.RuntimeParams["client_encoding"] = "UTF8"
	// The server ends a statement too that this side has given up.
	cfg.RuntimeParams["statement_timeout"] = strconv.FormatInt(p.timeout().Milliseconds(), 10)
	if s.conn, err = pgx.ConnectConfig(ctx, cfg); err != nil {
		return nil, s.failed("connecting to "+host, err)
	}
	return s, nil
}

func (s *pgSession) close() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = s.conn.Close(ctx)
}

// exec runs one statement. what names it in an error, as the statement itself may hold a verifier.
func (s *pgSession) exec(ctx context.Context, what, sql string) error {
	if _, err := s.conn.Exec(ctx, sql); err != nil {
		return s.failed(what, err)
	}
	return nil
}

// pgDatabase is what pg_database says about one database.
type pgDatabase struct {
	owner     string
	hasACL    bool
	connLimit int32
}

// database reads the owner, whether explicit rights are set, and connection limit of dbName.
func (s *pgSession) database(ctx context.Context, dbName string) (*pgDatabase, error) {
	rows, err := s.conn.Query(ctx,
		"SELECT pg_get_userbyid(datdba)::text, datacl IS NOT NULL, datconnlimit FROM pg_database WHERE datname = $1", dbName)
	if err == nil {
		var out []pgDatabase
		out, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (pgDatabase, error) {
			var d pgDatabase
			return d, row.Scan(&d.owner, &d.hasACL, &d.connLimit)
		})
		if err == nil {
			if len(out) == 0 {
				return nil, nil
			}
			return &out[0], nil
		}
	}
	return nil, s.failed("looking for the database", err)
}

// names reads one column of text.
func (s *pgSession) names(ctx context.Context, what, sql string, args ...any) ([]string, error) {
	rows, err := s.conn.Query(ctx, sql, args...)
	if err == nil {
		var out []string
		if out, err = pgx.CollectRows(rows, pgx.RowTo[string]); err == nil {
			return out, nil
		}
	}
	return nil, s.failed(what, err)
}

// ensureRole makes the role, or gives one that is there the password unless that is stored.
func (s *pgSession) ensureRole(ctx context.Context, roleName, password string, stored bool) error {
	role := pgx.Identifier{roleName}.Sanitize()
	return lookAgain(func() (bool, error) {
		there, err := s.names(ctx, "looking for the role", "SELECT rolname::text FROM pg_roles WHERE rolname = $1", roleName)
		if err != nil || len(there) > 0 && stored {
			return true, err
		}
		verifier, err := scramVerifier(password)
		if err != nil {
			return true, err
		}
		s.secrets = append(s.secrets, verifier)
		if len(there) > 0 {
			return true, s.exec(ctx, "setting the password of the role", "ALTER ROLE "+role+" WITH LOGIN PASSWORD '"+verifier+"'")
		}
		return false, s.exec(ctx, "creating the role", "CREATE ROLE "+role+" LOGIN PASSWORD '"+verifier+"'")
	})
}

// failed is err without a password, and domain.NotReached unless the server refused.
func (s *pgSession) failed(what string, err error) error {
	var answer *pgconn.PgError
	if !errors.As(err, &answer) {
		return domain.NotReached(fmt.Errorf("%s: %s", what, redact(strings.Join(strings.Fields(err.Error()), " "), s.secrets...)))
	}
	text := answer.Error()
	if answer.Detail != "" {
		text += ": " + answer.Detail
	}
	err = fmt.Errorf("%s: %w", what, &PgRefusal{Code: answer.Code, text: redact(text, s.secrets...)})
	if serverAway(answer.Code) {
		return domain.NotReached(err)
	}
	return err
}

// serverAway reports whether an answer says only that the server cannot be asked now.
func serverAway(code string) bool {
	switch code {
	case "57P01", "57P02", "57P03", // it shuts down, crashed or starts
		"53300", // too many connections
		"57014": // a statement that took too long
		return true
	}
	return strings.HasPrefix(code, "08")
}

func redact(text string, secrets ...string) string {
	out := text
	for _, s := range secrets {
		if s != "" {
			out = strings.ReplaceAll(out, s, "***")
		}
	}
	return out
}
