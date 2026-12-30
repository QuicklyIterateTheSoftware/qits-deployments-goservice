package resources

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/pgservertest"
)

// PgServer against a real Postgres (qits-5766).

const adminPassword = "the-admin-password"

type pgFixture struct {
	*PgServer
	server *pgservertest.Server
	proxy  *pgservertest.Proxy
	logs   *bytes.Buffer
}

func newPgFixture(t *testing.T) *pgFixture {
	t.Helper()
	f := &pgFixture{server: pgservertest.New(t, adminPassword), logs: &bytes.Buffer{}}
	f.proxy = pgservertest.NewProxy(t, fmt.Sprintf("127.0.0.1:%d", f.server.Port))
	f.PgServer = &PgServer{Password: adminPassword, Address: f.proxy.Address, Log: slog.New(slog.NewTextHandler(f.logs, nil))}
	return f
}

func sqlState(err error) string {
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		return pe.Code
	}
	return ""
}

func (f *pgFixture) logsIn(t *testing.T, role, password, database string) {
	t.Helper()
	c, err := f.server.Open(role, password, database)
	if err != nil {
		t.Fatalf("%s cannot connect to %s: %v", role, database, err)
	}
	defer c.Close(context.Background())
	if _, err := c.Exec(context.Background(), "CREATE TABLE IF NOT EXISTS mine (id int)"); err != nil {
		t.Fatalf("%s cannot work in %s: %v", role, database, err)
	}
}

// state is all that a server has about its databases, roles, rights and extensions. Of a password it has
// the kind.
func state(s *pgservertest.Server) []string {
	out := s.Rows("postgres", `SELECT 'database ' || datname || ' of ' || pg_get_userbyid(datdba) || ' ' ||
		(to_jsonb(d) - ARRAY['oid', 'datname', 'datdba', 'datfrozenxid', 'datminmxid'])::text FROM pg_database d ORDER BY datname`)
	out = append(out, s.Rows("postgres", `SELECT 'role ' || rolname || ' ' || (to_jsonb(a) - ARRAY['oid', 'rolpassword'])::text || ' ' ||
		COALESCE(regexp_replace(rolpassword, '[A-Za-z0-9+/]{20,}=*', '…', 'g'), 'no password') FROM pg_authid a ORDER BY rolname`)...)
	out = append(out, s.Rows("postgres", `SELECT 'member ' || member::regrole || ' of ' || roleid::regrole || ' by ' || grantor::regrole || ' ' ||
		admin_option || inherit_option || set_option FROM pg_auth_members ORDER BY 1`)...)
	out = append(out, s.Rows("postgres", `SELECT 'setting ' || setdatabase || ' ' || setrole || ' ' || setconfig::text FROM pg_db_role_setting ORDER BY 1`)...)
	for _, db := range s.Rows("postgres", "SELECT datname::text FROM pg_database WHERE datallowconn ORDER BY 1") {
		for _, r := range s.Rows(db, `SELECT 'schema ' || nspname || ' of ' || nspowner::regrole || ' ' || COALESCE(nspacl::text, '-') FROM pg_namespace
			UNION ALL SELECT 'extension ' || extname || ' ' || extversion || ' of ' || extowner::regrole || ' in ' || extnamespace::regnamespace FROM pg_extension
			UNION ALL SELECT 'default right ' || defaclrole::regrole || ' ' || defaclacl::text FROM pg_default_acl ORDER BY 1`) {
			out = append(out, db+": "+r)
		}
	}
	return out
}

// psqlDatabase sends what the psql container sent until qits-5766.
func psqlDatabase(s *pgservertest.Server, name, password string, stored bool) {
	psqlRole(s, name, password, stored)
	if len(s.Rows("postgres", "SELECT datname::text FROM pg_database WHERE datname = '"+name+"'")) > 0 {
		s.Exec("postgres", "ALTER DATABASE "+name+" OWNER TO "+name+";")
	} else {
		s.Exec("postgres", "CREATE DATABASE "+name+" OWNER "+name+";", "REVOKE ALL ON DATABASE "+name+" FROM public;")
	}
	s.Exec("postgres", "GRANT CONNECT ON DATABASE "+name+" TO pg_monitor;")
	s.Exec(name, "GRANT USAGE ON SCHEMA pg_toast TO "+name+";")
}

func psqlRole(s *pgservertest.Server, name, password string, stored bool) {
	switch there := len(s.Rows("postgres", "SELECT rolname::text FROM pg_roles WHERE rolname = '"+name+"'")) > 0; {
	case !there:
		s.Exec("postgres", "CREATE ROLE "+name+" LOGIN PASSWORD '"+password+"';")
	case !stored:
		s.Exec("postgres", "ALTER ROLE "+name+" WITH LOGIN PASSWORD '"+password+"';")
	}
}

func psqlMonitor(s *pgservertest.Server, name, password string, stored bool) {
	psqlRole(s, name, password, stored)
	s.Exec("postgres", "GRANT pg_monitor TO "+name+";", `
DO $$
DECLARE d name;
BEGIN
  FOR d IN SELECT datname FROM pg_database WHERE datallowconn AND NOT datistemplate LOOP
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO pg_monitor', d);
  END LOOP;
END
$$;`, "CREATE EXTENSION IF NOT EXISTS pg_stat_statements;")
}

// Two servers, one with the statements of before and one with those of PgServer, are the same after each step.
func TestAServerIsLeftAsThePsqlContainersLeftIt(t *testing.T) {
	old, f := pgservertest.New(t, adminPassword), newPgFixture(t)
	ctx := context.Background()
	both := func(database string, statements ...string) {
		old.Exec(database, statements...)
		f.server.Exec(database, statements...)
	}
	database := func(name string, stored bool) {
		t.Helper()
		pw := "password-of-" + name
		var s *string
		if stored {
			s = &pw
		}
		psqlDatabase(old, name, pw, stored)
		if got, err := f.EnsureDatabase(ctx, "dev", name, name, pw, s); err != nil || got != pw {
			t.Fatalf("%q %v", got, err)
		}
		f.logsIn(t, name, pw, name)
		both(name, "DROP TABLE IF EXISTS mine")
	}
	monitor := func(stored bool) {
		t.Helper()
		pw := "password-of-monitor"
		var s *string
		if stored {
			s = &pw
		}
		psqlMonitor(old, "qits_db_monitor", pw, stored)
		if got, err := f.EnsureMonitorRole(ctx, "dev", "qits_db_monitor", pw, s); err != nil || got != pw {
			t.Fatalf("%q %v", got, err)
		}
		f.logsIn(t, "qits_db_monitor", pw, "qits_a")
	}
	for _, step := range []struct {
		name string
		do   func()
	}{
		{"nothing yet", func() {}},
		{"a new application", func() { database("qits_a", false) }},
		{"its next deployment", func() { database("qits_a", true) }},
		{"another one", func() { database("qits_b", false) }},
		{"its row is gone", func() { database("qits_b", false) }},
		{"another owner, and tables", func() {
			both("postgres", "CREATE ROLE old_owner", "ALTER DATABASE qits_b OWNER TO old_owner", "GRANT CONNECT ON DATABASE qits_b TO old_owner")
			both("qits_b", "CREATE TABLE t (id int)", "ALTER TABLE t OWNER TO old_owner")
			database("qits_b", true)
		}},
		{"the database is gone, the password stored", func() {
			both("postgres", "DROP DATABASE qits_b")
			database("qits_b", true)
		}},
		{"role and database are gone, the password stored", func() {
			both("postgres", "DROP DATABASE qits_b", "DROP ROLE qits_b")
			database("qits_b", true)
		}},
		{"open rights of before, the password stored", func() { // the release changes no right of what is there
			both("postgres", "GRANT CONNECT ON DATABASE qits_b TO public")
			database("qits_b", true)
		}},
		{"a role that monitors", func() {
			// The table that logsIn makes is in the database of another role.
			both("qits_a", "GRANT CREATE ON SCHEMA public TO public")
			monitor(false)
			both("qits_a", "DROP TABLE IF EXISTS mine")
		}},
		{"and again", func() { monitor(true); both("qits_a", "DROP TABLE IF EXISTS mine") }},
	} {
		step.do()
		before, now := state(old), state(f.server)
		for i := range max(len(before), len(now)) {
			if i >= len(before) || i >= len(now) || before[i] != now[i] {
				t.Fatalf("%s: line %d differs\nbefore: %q\nnow:    %q", step.name, i, before[min(i, len(before)-1)], now[min(i, len(now)-1)])
			}
		}
	}
}

func TestTheSameCallTwiceChangesNothing(t *testing.T) {
	f := newPgFixture(t)
	ctx := context.Background()
	all := func() []string {
		return append(state(f.server), f.server.Rows("postgres", "SELECT rolname || ' ' || rolpassword FROM pg_authid WHERE rolpassword IS NOT NULL ORDER BY 1")...)
	}
	began := time.Now()
	pw, err := f.EnsureDatabase(ctx, "dev", "qits_a", "qits_a", "first-password", nil)
	created := time.Since(began)
	if err != nil || pw != "first-password" {
		t.Fatalf("%q %v", pw, err)
	}
	f.logsIn(t, "qits_a", pw, "qits_a")
	f.server.Exec("qits_a", "INSERT INTO mine VALUES (1)")
	before := all()
	began = time.Now()
	again, err := f.EnsureDatabase(ctx, "dev", "qits_a", "qits_a", "second-password", &pw)
	t.Logf("created in %s, checked in %s", created, time.Since(began))
	if err != nil || again != pw {
		t.Fatalf("the stored password stays in effect: %q %v", again, err)
	}
	if now := all(); !slices.Equal(before, now) {
		t.Fatalf("before:\n%s\nnow:\n%s", strings.Join(before, "\n"), strings.Join(now, "\n"))
	}
	if n := f.server.Rows("qits_a", "SELECT count(*)::text FROM mine"); n[0] != "1" {
		t.Fatal("the data is gone")
	}
	if open := f.server.Rows("postgres", "SELECT datname::text FROM pg_stat_activity WHERE application_name = 'qits-deployments'"); len(open) != 0 {
		t.Fatalf("connections left: %v", open)
	}
}

func TestARoleCannotConnectToTheDatabaseOfAnother(t *testing.T) {
	f := newPgFixture(t)
	for _, name := range []string{"qits_a", "qits_b"} {
		if _, err := f.EnsureDatabase(context.Background(), "dev", name, name, "password-of-"+name, nil); err != nil {
			t.Fatal(err)
		}
	}
	f.logsIn(t, "qits_a", "password-of-qits_a", "qits_a")
	if c, err := f.server.Open("qits_a", "password-of-qits_a", "qits_b"); sqlState(err) != "42501" {
		t.Fatalf("connected: %v %v", c, err)
	}
}

// However a try ends, the next one makes a database that works and that no other role reaches.
// Both fresh (no stored password) and returning (stored password) tries must leave the database closed to public.
func TestATryAfterOneThatWasInterruptedAnywhere(t *testing.T) {
	f := newPgFixture(t)
	ctx := context.Background()
	f.server.Exec("postgres", "CREATE ROLE stranger LOGIN PASSWORD 'stranger-password'")
	steps := 0
	for _, stored := range []bool{false, true} {
		for _, what := range []pgservertest.What{pgservertest.Lose, pgservertest.PassLose} {
			for i := 0; ; i++ {
				var storedPW *string
				wantPW := "second-password"
				firstPW := "first-password"
				prefix := "qits_x"
				if stored {
					pw := "stored-password"
					storedPW, firstPW, wantPW, prefix = &pw, pw, pw, "qits_s"
				}
				name := fmt.Sprintf("%s%d_%d", prefix, what, i)
				n, at := 0, ""
				f.proxy.On(func(st string) pgservertest.What {
					if n++; n == i+1 {
						at = st
						return what
					}
					return pgservertest.Pass
				})
				_, err := f.EnsureDatabase(ctx, "dev", name, name, firstPW, storedPW)
				f.proxy.On(nil)
				if at == "" {
					if err != nil {
						t.Fatal(err)
					}
					steps = i
					break
				}
				if !domain.IsNotReached(err) {
					t.Fatalf("stored=%v interrupted at %q: %v", stored, at, err)
				}
				if _, err := f.EnsureDatabase(ctx, "dev", name, name, wantPW, storedPW); err != nil {
					t.Fatalf("stored=%v the try after %q: %v", stored, at, err)
				}
				f.logsIn(t, name, wantPW, name)
				if _, err := f.server.Open("stranger", "stranger-password", name); sqlState(err) != "42501" {
					t.Fatalf("stored=%v interrupted at %q, every role may connect: %v", stored, at, err)
				}
			}
		}
	}
	if steps < 7 {
		t.Fatalf("only %d statements", steps)
	}
}

// qits-5872: a crash mid-DROP DATABASE leaves the database invalid (datconnlimit = -2); EnsureDatabase
// finishes dropping it and recreates it cleanly, closed to public.
func TestAHalfDroppedDatabaseIsDroppedAndRecreated(t *testing.T) {
	f := newPgFixture(t)
	ctx := context.Background()
	f.server.Exec("postgres", "CREATE ROLE stranger LOGIN PASSWORD 'stranger-password'")
	for _, stored := range []bool{false, true} {
		name := "qits_half_fresh"
		var storedPW *string
		pw := "app-password"
		if stored {
			name = "qits_half_stored"
			storedPW = &pw
		}
		f.logs.Reset()
		f.server.Exec("postgres", "CREATE ROLE "+name+" LOGIN PASSWORD '"+pw+"'", "CREATE DATABASE "+name+" OWNER "+name)
		f.server.Exec("postgres", "UPDATE pg_database SET datconnlimit = -2 WHERE datname = '"+name+"'")
		got, err := f.EnsureDatabase(ctx, "dev", name, name, pw, storedPW)
		if err != nil || got != pw {
			t.Fatalf("stored=%v: %q %v", stored, got, err)
		}
		if !strings.Contains(f.logs.String(), "half-dropped database") {
			t.Fatalf("stored=%v: expected warning in logs, got %s", stored, f.logs.String())
		}
		f.logsIn(t, name, pw, name)
		if _, err := f.server.Open("stranger", "stranger-password", name); sqlState(err) != "42501" {
			t.Fatalf("stored=%v: every role may connect: %v", stored, err)
		}
	}
}

// Somebody else makes the same thing between the look and the statement.
func TestWhatIsAlreadyThereIsNoFailure(t *testing.T) {
	f := newPgFixture(t)
	f.proxy.On(func(st string) pgservertest.What {
		switch {
		case strings.HasPrefix(st, "CREATE ROLE"):
			f.server.Exec("postgres", "CREATE ROLE qits_a LOGIN PASSWORD 'of-the-other'")
		case strings.HasPrefix(st, "CREATE DATABASE"):
			f.server.Exec("postgres", "CREATE DATABASE qits_a")
		}
		return pgservertest.Pass
	})
	if _, err := f.EnsureDatabase(context.Background(), "dev", "qits_a", "qits_a", "my-password", nil); err != nil {
		t.Fatal(err)
	}
	f.logsIn(t, "qits_a", "my-password", "qits_a")
	if acl := f.server.Rows("postgres", "SELECT datacl::text FROM pg_database WHERE datname = 'qits_a'"); strings.Contains(acl[0], "{=") || strings.Contains(acl[0], ",=") {
		t.Fatalf("open to all: %s", acl)
	}
}

func TestADatabaseThatIsTakenOverIsLogged(t *testing.T) {
	f := newPgFixture(t)
	ctx := context.Background()
	f.server.Exec("postgres", "CREATE ROLE old_owner", "CREATE DATABASE qits_a OWNER old_owner")
	pw := "a-password"
	if _, err := f.EnsureDatabase(ctx, "dev", "qits_a", "qits_a", pw, nil); err != nil {
		t.Fatal(err)
	}
	if got := f.logs.String(); strings.Count(got, "level=WARN") != 1 || !strings.Contains(got, "previousOwner=old_owner") || !strings.Contains(got, "database=qits_a") {
		t.Fatalf("logged %s", got)
	}
	f.logs.Reset()
	if _, err := f.EnsureDatabase(ctx, "dev", "qits_a", "qits_a", pw, &pw); err != nil || f.logs.Len() != 0 {
		t.Fatalf("nothing to say the next time: %v %s", err, f.logs)
	}
}

// A refused statement is in the log of Postgres, and its words are in the error. Neither has a password.
func TestNoPasswordLeavesTheProcess(t *testing.T) {
	f := newPgFixture(t)
	ctx := context.Background()
	const weakPassword, rolePassword, stored = "weak-admin-password", "the-role-password", "the-stored-password"
	f.server.Exec("postgres", "CREATE ROLE weak LOGIN PASSWORD '"+weakPassword+"'", "CREATE ROLE qits_there")
	weak := *f.PgServer
	weak.User, weak.Password = "weak", weakPassword
	kept := stored
	var said []string
	refused := func(words string, err error) {
		t.Helper()
		var r *PgRefusal
		if !errors.As(err, &r) || r.Code != "42501" || domain.IsNotReached(err) || !strings.Contains(err.Error(), words) {
			t.Fatalf("%v", err)
		}
		said = append(said, err.Error())
	}
	_, err := weak.EnsureDatabase(ctx, "dev", "qits_a", "qits_a", rolePassword, nil)
	refused("creating the role: ERROR: permission denied to create role (SQLSTATE 42501)", err)
	_, err = weak.EnsureDatabase(ctx, "dev", "qits_a", "qits_a", rolePassword, &kept)
	refused("permission denied to create role", err)
	_, err = weak.EnsureDatabase(ctx, "dev", "qits_there", "qits_there", rolePassword, nil)
	refused("setting the password of the role: ERROR: permission denied to alter role", err)
	_, err = weak.EnsureMonitorRole(ctx, "dev", "qits_a_monitor", rolePassword, nil)
	refused("provisioning monitor role qits_a_monitor in dev failed: creating the role: ERROR: permission denied", err)

	// And without a refusal.
	if _, err := f.EnsureDatabase(ctx, "dev", "qits_a", "qits_a", rolePassword, nil); err != nil {
		t.Fatal(err)
	}
	wrong := *f.PgServer
	wrong.Password = "the-wrong-password"
	if err := wrong.SignIn(ctx, "dev"); err == nil {
		t.Fatal("signed in")
	} else {
		said = append(said, err.Error())
	}

	serverLog := f.server.Log()
	if n := strings.Count(serverLog, "STATEMENT:  CREATE ROLE"); n != 3 {
		t.Fatalf("the log of Postgres has %d refused statements:\n%s", n, serverLog)
	}
	for where, text := range map[string]string{
		"a statement": strings.Join(f.proxy.Statements(), "\n"), "the log of Postgres": serverLog,
		"an error": strings.Join(said, "\n"), "the log of the service": f.logs.String(),
	} {
		for _, secret := range []string{adminPassword, weakPassword, rolePassword, stored, "the-wrong-password"} {
			if strings.Contains(text, secret) {
				t.Errorf("%s has %q:\n%s", where, secret, text)
			}
		}
	}
	if strings.Contains(strings.Join(said, "\n"), "SCRAM-SHA-256$") {
		t.Errorf("a verifier in an error: %q", said)
	}

	// This test would see one: the log has the password of a statement with one.
	c, err := f.server.Open("weak", weakPassword, "postgres")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	if _, err := c.Exec(ctx, "CREATE ROLE other PASSWORD '"+rolePassword+"'", pgx.QueryExecModeSimpleProtocol); err == nil {
		t.Fatal("not refused")
	}
	if !strings.Contains(f.server.Log(), rolePassword) {
		t.Fatal("the log of Postgres has no refused statements")
	}
}

// An error that repeats a verifier or a password is redacted.
func TestAnErrorIsRedacted(t *testing.T) {
	s := &pgSession{secrets: []string{"pw", "SCRAM-SHA-256$4096:x"}}
	for _, err := range []error{
		&pgconn.PgError{Severity: "ERROR", Code: "42601", Message: "near pw", Detail: "SCRAM-SHA-256$4096:x"},
		errors.New("lost pw and SCRAM-SHA-256$4096:x"),
	} {
		if got := s.failed("asking", err).Error(); strings.Contains(got, "pw") || strings.Contains(got, "SCRAM") || !strings.Contains(got, "***") {
			t.Error(got)
		}
	}
}

// qits-5570: only the server's answer is a refusal. Anything else may work a little later.
func TestAServerThatCannotBeReachedIsNoRefusal(t *testing.T) {
	f := newPgFixture(t)
	ctx := context.Background()
	ensure := func(p PgServer) error {
		_, err := p.EnsureDatabase(ctx, "dev", "qits_a", "qits_a", "a-password", nil)
		return err
	}
	away := func(name string, err error, words string) {
		t.Helper()
		if !domain.IsNotReached(err) || !strings.Contains(err.Error(), words) {
			t.Errorf("%s: %v", name, err)
		}
	}
	at := func(prefix string, do func() pgservertest.What) {
		f.proxy.On(func(st string) pgservertest.What {
			if strings.HasPrefix(st, prefix) {
				return do()
			}
			return pgservertest.Pass
		})
	}

	unknown := *f.PgServer
	unknown.Address = nil
	unknown.Timeout = 20 * time.Second
	away("no such host", ensure(unknown), "connecting to dev-qits-oci-postgresql-private")

	at("CREATE DATABASE", func() pgservertest.What { return pgservertest.Lose })
	away("the connection is lost", ensure(*f.PgServer), "creating the database")

	at("CREATE DATABASE", func() pgservertest.What {
		f.server.Rows("postgres", "SELECT pg_terminate_backend(pid)::text FROM pg_stat_activity WHERE application_name = 'qits-deployments'")
		return pgservertest.Pass
	})
	away("the connection is ended", ensure(*f.PgServer), "creating the database")

	at("CREATE DATABASE", func() pgservertest.What { return pgservertest.Hold })
	slow := *f.PgServer
	slow.Timeout = 500 * time.Millisecond
	began := time.Now()
	away("no answer", ensure(slow), "creating the database")
	if took := time.Since(began); took > 10*time.Second {
		t.Errorf("it took %s", took)
	}
	f.proxy.On(nil)

	// qits-5872: PgServer.connect sets server-side statement_timeout; a slow query is cancelled by Postgres
	// with SQLSTATE 57014 and surfaced as domain.NotReached.
	stmtTimeout := *f.PgServer
	stmtTimeout.Timeout = 200 * time.Millisecond
	sess, err := stmtTimeout.connect(ctx, "dev", MaintenanceDB)
	if err != nil {
		t.Fatalf("connect for statement_timeout: %v", err)
	}
	defer sess.close()
	err = sess.exec(ctx, "sleeping", "SELECT pg_sleep(5)")
	var refusal *PgRefusal
	if !domain.IsNotReached(err) || !errors.As(err, &refusal) || refusal.Code != "57014" {
		t.Errorf("statement_timeout: want NotReached with SQLSTATE 57014, got %v", err)
	}

	var held []*pgx.Conn
	for range pgservertest.MaxConnections + 1 {
		c, err := f.server.Open("postgres", adminPassword, "postgres")
		if err != nil {
			break
		}
		held = append(held, c)
	}
	away("no connection is free", ensure(*f.PgServer), "SQLSTATE 53300")
	for _, c := range held {
		c.Close(ctx)
	}

	direct := *f.PgServer
	direct.Address = f.server.Address
	f.server.Stop()
	away("the server is down", ensure(direct), "connection refused")
	f.server.Start()
	if err := ensure(direct); err != nil {
		t.Errorf("it is back: %v", err)
	}

	wrong := *f.PgServer
	wrong.Password = "wrong"
	if err := ensure(wrong); err == nil || domain.IsNotReached(err) || !strings.Contains(err.Error(), "password authentication failed") {
		t.Errorf("a wrong password: %v", err)
	}
	if _, err := f.EnsureDatabase(ctx, "dev", "postgres", "postgres", "a-password", nil); err == nil || domain.IsNotReached(err) || !strings.Contains(err.Error(), "Invalid database name") {
		t.Errorf("a name that no resource has: %v", err)
	}
	if _, err := f.EnsureMonitorRole(ctx, "dev", `x"; DROP`, "a-password", nil); err == nil || domain.IsNotReached(err) {
		t.Errorf("a name that no resource has: %v", err)
	}
	f.logsIn(t, "postgres", adminPassword, "postgres")
}

func TestWhichAnswersSayThatTheServerIsAway(t *testing.T) {
	for code, want := range map[string]bool{
		"08000": true, "08006": true, "57P01": true, "57P02": true, "57P03": true, "53300": true, "57014": true,
		"28P01": false, "42501": false, "55006": false, "42P04": false, "3D000": false, "53100": false, "XX000": false,
	} {
		err := (&pgSession{}).failed("asking", &pgconn.PgError{Severity: "ERROR", Code: code, Message: "no"})
		if domain.IsNotReached(err) != want {
			t.Errorf("%s: %v", code, err)
		}
	}
}

func TestTheAdminIsPostgresUnlessItIsNamed(t *testing.T) {
	var none *PgServer
	if none.AdminUser() != "postgres" || (&PgServer{User: " "}).AdminUser() != "postgres" || (&PgServer{User: "root"}).AdminUser() != "root" {
		t.Fatal("user")
	}
	if none.Configured() || (&PgServer{Password: " "}).Configured() || !(&PgServer{Password: "x"}).Configured() {
		t.Fatal("configured")
	}
	if (&PgServer{}).timeout() != 2*time.Minute {
		t.Fatal("a job ends after two minutes")
	}
}
