package dbdrops

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/ids"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

// The retired-database sweep (qits-4313). realSQL runs the sweep's statements on the test's own
// Postgres server, so every drop below is a real DROP DATABASE and DROP ROLE.

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

// --- a fake docker -------------------------------------------------------------------------------

type call struct {
	Env  []string
	Args []string
}

// fakeDocker answers RunningImage for the hosts in running and runs one-shot scripts.
type fakeDocker struct {
	mu        sync.Mutex
	calls     []call
	running   map[string]string // service -> image
	waitOut   string
	logsOut   string // output of a plain `logs <name>`
	logsFails bool
	logsErr   error
	runExit   int
	inspect   swarm.CmdResult
}

func (d *fakeDocker) Run(_ context.Context, env []string, _ string, _ string, args ...string) (swarm.CmdResult, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls = append(d.calls, call{Env: append([]string(nil), env...), Args: append([]string(nil), args...)})
	switch args[0] {
	case "service":
		if img, ok := d.running[args[len(args)-1]]; ok {
			return swarm.CmdResult{Stdout: img + "|||"}, nil
		}
		return swarm.CmdResult{ExitCode: 1, Stderr: "no such service"}, nil
	case "run":
		return swarm.CmdResult{ExitCode: d.runExit}, nil
	case "container":
		return d.inspect, nil
	case "wait":
		out := d.waitOut
		if out == "" {
			out = "0"
		}
		return swarm.CmdResult{Stdout: out}, nil
	case "logs":
		if len(args) == 2 {
			if d.logsErr != nil {
				return swarm.CmdResult{}, d.logsErr
			}
			if d.logsFails {
				return swarm.CmdResult{ExitCode: 1, Stderr: "no such container admin-pw"}, nil
			}
			return swarm.CmdResult{Stdout: d.logsOut}, nil
		}
		return swarm.CmdResult{Stdout: "ERROR: database is being accessed by other users admin-pw"}, nil
	case "rm":
		return swarm.CmdResult{}, nil
	}
	return swarm.CmdResult{ExitCode: 1}, errors.New("unexpected docker call")
}

func (d *fakeDocker) verbs(verb string) [][]string {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out [][]string
	for _, c := range d.calls {
		if c.Args[0] == verb {
			out = append(out, c.Args)
		}
	}
	return out
}

// --- the deployer's database ---------------------------------------------------------------------

type fixture struct {
	t      *testing.T
	pool   *db.Pool
	q      *store.Queries
	envID  string
	env    string
	docker *fakeDocker
	svc    *Service
}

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
	return pool
}

// newFixture starts from empty tables, so tests sharing the package database do not see each
// other's environments.
func newFixture(t *testing.T) *fixture {
	t.Helper()
	pool := openPool(t)
	if _, err := pool.Exec(context.Background(), `TRUNCATE pd_environment, pd_resource, pd_deployment, pd_deployment_request CASCADE`); err != nil {
		t.Fatal(err)
	}
	f := &fixture{t: t, pool: pool, q: store.New(pool), envID: ids.New().String(), env: "dev",
		docker: &fakeDocker{running: map[string]string{}}}
	if _, err := f.q.InsertEnvironment(context.Background(), store.InsertEnvironmentParams{
		ID: f.envID, Name: f.env, Network: "qits-net", Designated: true, CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	f.svc = &Service{Pool: pool, Driver: swarm.NewDriver(swarm.Config{}, f.docker), AdminPassword: "admin-pw"}
	return f
}

func (f *fixture) claim(application, env, name, database string) string {
	f.t.Helper()
	id := ids.New().String()
	if _, err := f.q.InsertResource(context.Background(), store.InsertResourceParams{
		ID: id, ApplicationName: application, EnvironmentName: &env, ResourceName: name, ResourceType: resources.TypePostgres,
		DatabaseName: &database, RoleName: &database, Password: "pw", CreatedAt: time.Now().UTC(), Server: resources.ServerPrivate,
	}); err != nil {
		f.t.Fatal(err)
	}
	return id
}

func (f *fixture) deployment(application, status string, ver *string) string {
	f.t.Helper()
	id := ids.New().String()
	if _, err := f.q.InsertDeployment(context.Background(), store.InsertDeploymentParams{
		ID: id, ApplicationName: application, EnvironmentID: &f.envID, Status: status, CreatedAt: time.Now().UTC(), Version: ver,
	}); err != nil {
		f.t.Fatal(err)
	}
	return id
}

func s(v string) *string { return &v }

func (f *fixture) serverRunning() {
	f.docker.running[resources.ServerHost(f.env)] = "registry.example/qits/pg:1"
}

// --- log capture ---------------------------------------------------------------------------------

type logLine struct {
	level slog.Level
	msg   string
	attrs map[string]string
}

type logRecorder struct {
	mu    sync.Mutex
	lines []logLine
	pre   []slog.Attr
}

func (r *logRecorder) Enabled(context.Context, slog.Level) bool { return true }
func (r *logRecorder) Handle(_ context.Context, rec slog.Record) error {
	l := logLine{level: rec.Level, msg: rec.Message, attrs: map[string]string{}}
	for _, a := range r.pre {
		l.attrs[a.Key] = a.Value.String()
	}
	rec.Attrs(func(a slog.Attr) bool { l.attrs[a.Key] = a.Value.String(); return true })
	r.mu.Lock()
	r.lines = append(r.lines, l)
	r.mu.Unlock()
	return nil
}
func (r *logRecorder) WithAttrs(as []slog.Attr) slog.Handler {
	return &logView{root: r, pre: append(append([]slog.Attr(nil), r.pre...), as...)}
}
func (r *logRecorder) WithGroup(string) slog.Handler { return r }

// logView shares the root's lines but carries its own attributes.
type logView struct {
	root *logRecorder
	pre  []slog.Attr
}

func (v *logView) Enabled(context.Context, slog.Level) bool { return true }
func (v *logView) Handle(ctx context.Context, rec slog.Record) error {
	r := &logRecorder{pre: v.pre}
	_ = r.Handle(ctx, rec)
	v.root.mu.Lock()
	v.root.lines = append(v.root.lines, r.lines...)
	v.root.mu.Unlock()
	return nil
}
func (v *logView) WithAttrs(as []slog.Attr) slog.Handler {
	return &logView{root: v.root, pre: append(append([]slog.Attr(nil), v.pre...), as...)}
}
func (v *logView) WithGroup(string) slog.Handler { return v }

// find returns the lines whose message contains msg and whose attributes hold every pair in want.
func (r *logRecorder) find(msg string, want map[string]string) []logLine {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []logLine
next:
	for _, l := range r.lines {
		if !strings.Contains(l.msg, msg) {
			continue
		}
		for k, v := range want {
			if l.attrs[k] != v {
				continue next
			}
		}
		out = append(out, l)
	}
	return out
}

// --- a real database server ------------------------------------------------------------------------

type realSQL struct {
	t        *testing.T
	mu       sync.Mutex
	execs    [][]string
	fail     error
	listFail error
}

func (r *realSQL) conn(ctx context.Context) *pgx.Conn {
	c, err := pgx.Connect(ctx, pgtest.DSN(r.t))
	if err != nil {
		r.t.Fatal(err)
	}
	return c
}

func (r *realSQL) Exec(ctx context.Context, envName string, statements []string) error {
	r.mu.Lock()
	r.execs = append(r.execs, append([]string{envName}, statements...))
	fail := r.fail
	r.mu.Unlock()
	if fail != nil {
		return fail
	}
	c := r.conn(ctx)
	defer c.Close(ctx)
	for _, st := range statements {
		if _, err := c.Exec(ctx, st); err != nil {
			return err
		}
	}
	return nil
}

func (r *realSQL) Databases(ctx context.Context, _ string) ([]string, error) {
	if r.listFail != nil {
		return nil, r.listFail
	}
	c := r.conn(ctx)
	defer c.Close(ctx)
	rows, err := c.Query(ctx, `SELECT datname FROM pg_database`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func (r *realSQL) admin(sql string) {
	r.t.Helper()
	ctx := context.Background()
	c := r.conn(ctx)
	defer c.Close(ctx)
	if _, err := c.Exec(ctx, sql); err != nil {
		r.t.Fatal(err)
	}
}

func (r *realSQL) exists(kind, name string) bool {
	r.t.Helper()
	ctx := context.Background()
	c := r.conn(ctx)
	defer c.Close(ctx)
	q := `SELECT count(*) FROM pg_database WHERE datname = $1`
	if kind == "role" {
		q = `SELECT count(*) FROM pg_roles WHERE rolname = $1`
	}
	var n int
	if err := c.QueryRow(ctx, q, name).Scan(&n); err != nil {
		r.t.Fatal(err)
	}
	return n == 1
}

// create makes a real database and a role of the same name, both removed when the test ends.
func (r *realSQL) create(name string) {
	r.t.Helper()
	r.admin(fmt.Sprintf(`CREATE ROLE %s LOGIN`, name))
	r.admin(fmt.Sprintf(`CREATE DATABASE %s OWNER %s`, name, name))
	r.t.Cleanup(func() {
		ctx := context.Background()
		c, err := pgx.Connect(ctx, pgtest.DSN(r.t))
		if err != nil {
			return
		}
		defer c.Close(ctx)
		_, _ = c.Exec(ctx, `DROP DATABASE IF EXISTS `+name)
		_, _ = c.Exec(ctx, `DROP ROLE IF EXISTS `+name)
	})
}

// --- fixture ---------------------------------------------------------------------------------------

type dropFixture struct {
	*fixture
	sql  *realSQL
	logs *logRecorder
}

func newDropFixture(t *testing.T) *dropFixture {
	t.Helper()
	f := newFixture(t)
	if _, err := f.pool.Exec(context.Background(), `TRUNCATE pd_resource_drop`); err != nil {
		t.Fatal(err)
	}
	d := &dropFixture{fixture: f, sql: &realSQL{t: t}, logs: &logRecorder{}}
	f.svc.ServerSQL = d.sql
	f.svc.Log = slog.New(d.logs)
	return d
}

// unique returns a fresh lower-case name, so tests sharing the server never collide.
func unique(prefix string) string {
	return prefix + "_" + strings.ToLower(strings.ReplaceAll(ids.New().String(), "-", ""))[:12]
}

// retire seeds app with an older SUPERSEDED deployment under a DECOMMISSIONED newest one.
func (d *dropFixture) retire(application string) {
	d.deployment(application, "SUPERSEDED", s("1"))
	d.deployment(application, "DECOMMISSIONED", s("2"))
}

// due gives the resource a drop date in the past.
func (d *dropFixture) due(resourceID string) {
	d.t.Helper()
	if _, err := d.pool.Exec(context.Background(),
		`INSERT INTO pd_resource_drop (resource_id, drop_after, marked_at, reason) VALUES ($1, $2, $2, 'retired')
		 ON CONFLICT (resource_id) DO UPDATE SET drop_after = EXCLUDED.drop_after`,
		resourceID, time.Now().UTC().Add(-time.Minute)); err != nil {
		d.t.Fatal(err)
	}
}

func (d *dropFixture) rowExists(id string) bool {
	var n int
	if err := d.pool.QueryRow(context.Background(), `SELECT count(*) FROM pd_resource WHERE id = $1`, id).Scan(&n); err != nil {
		d.t.Fatal(err)
	}
	return n == 1
}

func (d *dropFixture) dropDate(id string) (store.PdResourceDrop, bool) {
	r, err := d.q.GetResourceDrop(context.Background(), id)
	if errors.Is(err, pgx.ErrNoRows) {
		return r, false
	}
	if err != nil {
		d.t.Fatal(err)
	}
	return r, true
}

// --- acceptance --------------------------------------------------------------------------------------

// AC 1: retiring gives each Postgres resource a drop date seven days later.
func TestMarkRetiredGivesADropDateSevenDaysOut(t *testing.T) {
	d := newDropFixture(t)
	one := d.claim("gone", d.env, "db", "qits_gone")
	two := d.claim("gone", d.env, "events", "qits_gone_events")
	other := d.claim("other", d.env, "db", "qits_other")
	before := time.Now().UTC().Add(-time.Millisecond) // Postgres keeps microseconds
	if err := d.svc.MarkRetired(context.Background(), "gone", d.env, nil); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{one, two} {
		r, ok := d.dropDate(id)
		if !ok || r.Reason != DropReasonRetired {
			t.Fatalf("%s: %+v %v", id, r, ok)
		}
		if lead := r.DropAfter.Sub(before); lead < DefaultDropDelay || lead > DefaultDropDelay+time.Minute {
			t.Fatalf("drop date %s is not seven days out", r.DropAfter)
		}
	}
	if _, ok := d.dropDate(other); ok {
		t.Fatal("another application's resource keeps no date")
	}
	if len(d.logs.find("gets a drop date", map[string]string{"application": "gone", "resourceId": one})) != 1 {
		t.Fatal("the mark is logged")
	}
}

// AC 2: the sweep dates retired applications that have no date yet, and drops nothing yet.
func TestTheSweepDatesApplicationsRetiredEarlier(t *testing.T) {
	d := newDropFixture(t)
	name := unique("qits_t_early")
	d.sql.create(name)
	d.retire("early")
	id := d.claim("early", d.env, "db", name)
	before := time.Now().UTC().Add(-time.Millisecond) // Postgres keeps microseconds

	d.svc.SweepRetiredDatabases(context.Background())

	r, ok := d.dropDate(id)
	if !ok || r.Reason != DropReasonFound || r.DropAfter.Sub(before) < DefaultDropDelay {
		t.Fatalf("date %+v %v", r, ok)
	}
	if !d.sql.exists("database", name) || !d.rowExists(id) || len(d.sql.execs) != 0 {
		t.Fatal("nothing is dropped before the date")
	}
}

// AC 3 and 11: after the date, the database and its role are dropped and the row goes, and the
// log says what went and why.
func TestTheSweepDropsDatabaseAndRoleAfterTheDate(t *testing.T) {
	d := newDropFixture(t)
	name := unique("qits_t_gone")
	d.sql.create(name)
	d.retire("gone")
	id := d.claim("gone", d.env, "db", name)
	d.due(id)

	d.svc.SweepRetiredDatabases(context.Background())

	if d.sql.exists("database", name) || d.sql.exists("role", name) {
		t.Fatal("database and role are dropped")
	}
	if d.rowExists(id) {
		t.Fatal("row deleted")
	}
	if _, ok := d.dropDate(id); ok {
		t.Fatal("date cleared with the row")
	}
	if len(d.sql.execs) != 1 || d.sql.execs[0][0] != "dev" {
		t.Fatalf("execs %v", d.sql.execs)
	}
	fields := map[string]string{"application": "gone", "environment": "dev", "database": name, "role": name, "resourceId": id}
	if len(d.logs.find("sweep: dropped", fields)) != 1 {
		t.Fatalf("drop logged: %+v", d.logs.lines)
	}
	if got := d.logs.find("resource row deleted", fields); len(got) != 1 || !strings.Contains(got[0].attrs["reason"], "retired") {
		t.Fatalf("row deletion logged: %+v", got)
	}
}

// AC 4: a database another row also claims is never dropped; only the retired row goes.
func TestASharedDatabaseIsKeptAndOnlyTheRetiredRowGoes(t *testing.T) {
	d := newDropFixture(t)
	name := unique("qits_t_shared")
	d.sql.create(name)
	d.retire("java-app")
	retired := d.claim("java-app", d.env, "db", name)
	d.deployment("go-app", "ACTIVE", s("1"))
	live := d.claim("go-app", d.env, "db", name)
	d.due(retired)

	d.svc.SweepRetiredDatabases(context.Background())

	if !d.sql.exists("database", name) || !d.sql.exists("role", name) {
		t.Fatal("the shared database and role stay")
	}
	if d.rowExists(retired) || !d.rowExists(live) {
		t.Fatal("only the retired row goes")
	}
	if len(d.sql.execs) != 0 {
		t.Fatalf("nothing runs on the server: %v", d.sql.execs)
	}
	if got := d.logs.find("resource row deleted", map[string]string{"application": "java-app", "database": name}); len(got) != 1 || !strings.Contains(got[0].attrs["reason"], "also claimed by go-app") {
		t.Fatalf("logged %+v", got)
	}
}

// A role another row still uses is kept even when the database goes.
func TestASharedRoleIsKept(t *testing.T) {
	d := newDropFixture(t)
	name := unique("qits_t_role")
	d.sql.create(name)
	d.retire("gone")
	retired := d.claim("gone", d.env, "db", name)
	other := unique("qits_t_other")
	ctx := context.Background()
	if _, err := d.q.InsertResource(ctx, store.InsertResourceParams{
		ID: ids.New().String(), ApplicationName: "live", EnvironmentName: &d.env, ResourceName: "db", ResourceType: resources.TypePostgres,
		DatabaseName: &other, RoleName: &name, Password: "pw", CreatedAt: time.Now().UTC(), Server: resources.ServerPrivate,
	}); err != nil {
		t.Fatal(err)
	}
	d.due(retired)

	d.svc.SweepRetiredDatabases(ctx)

	if d.sql.exists("database", name) || !d.sql.exists("role", name) || d.rowExists(retired) {
		t.Fatal("the database goes, the shared role stays")
	}
	if len(d.logs.find("sweep: dropped", map[string]string{"roleKeptFor": "live"})) != 1 {
		t.Fatal("the kept role is logged")
	}
}

// noEnvClaim seeds a row with no environment, as boot registration leaves for the deployer itself.
func (d *dropFixture) noEnvClaim(application, database, role string) string {
	d.t.Helper()
	id := ids.New().String()
	if _, err := d.q.InsertResource(context.Background(), store.InsertResourceParams{
		ID: id, ApplicationName: application, ResourceName: "db-" + id, ResourceType: resources.TypePostgres,
		DatabaseName: &database, RoleName: &role, Password: "pw", CreatedAt: time.Now().UTC(), Server: resources.ServerPrivate,
	}); err != nil {
		d.t.Fatal(err)
	}
	return id
}

// A row with no environment claims its database in every environment, as the
// provisioner holds: the database and role stay, only the retired row goes.
func TestADatabaseClaimedByARowWithNoEnvironmentIsKept(t *testing.T) {
	d := newDropFixture(t)
	name := unique("qits_t_noenv")
	d.sql.create(name)
	d.retire("java-app")
	retired := d.claim("java-app", d.env, "db", name)
	boot := d.noEnvClaim("boot-app", name, unique("qits_t_bootrole"))
	d.due(retired)

	d.svc.SweepRetiredDatabases(context.Background())

	if !d.sql.exists("database", name) || !d.sql.exists("role", name) {
		t.Fatal("the database and its role stay")
	}
	if d.rowExists(retired) || !d.rowExists(boot) || len(d.sql.execs) != 0 {
		t.Fatalf("only the retired row goes: execs %v", d.sql.execs)
	}
	if got := d.logs.find("resource row deleted", map[string]string{"database": name}); len(got) != 1 || !strings.Contains(got[0].attrs["reason"], "also claimed by boot-app") {
		t.Fatalf("logged %+v", got)
	}
}

func TestARoleClaimedByARowWithNoEnvironmentIsKept(t *testing.T) {
	d := newDropFixture(t)
	name := unique("qits_t_noenvrole")
	d.sql.create(name)
	d.retire("gone")
	retired := d.claim("gone", d.env, "db", name)
	d.noEnvClaim("boot-app", unique("qits_t_bootdb"), name)
	d.due(retired)

	d.svc.SweepRetiredDatabases(context.Background())

	if d.sql.exists("database", name) || !d.sql.exists("role", name) || d.rowExists(retired) {
		t.Fatal("the database goes, the role stays")
	}
	if len(d.logs.find("sweep: dropped", map[string]string{"database": name, "roleKeptFor": "boot-app"})) != 1 {
		t.Fatal("the kept role is logged")
	}
}

// AC 5: a held database is never dropped, its role stays and its row stays.
func TestAHeldDatabaseIsNeverDropped(t *testing.T) {
	d := newDropFixture(t)
	name := unique("qits_t_held")
	d.sql.create(name)
	d.retire("gone")
	id := d.claim("gone", d.env, "db", name)
	d.due(id)
	d.svc.DropHold = []string{"qits_other", name}

	d.svc.SweepRetiredDatabases(context.Background())
	d.svc.SweepRetiredDatabases(context.Background())

	if !d.sql.exists("database", name) || !d.sql.exists("role", name) || !d.rowExists(id) {
		t.Fatal("held: database, role and row stay")
	}
	if _, ok := d.dropDate(id); !ok {
		t.Fatal("the date stays, so the drop runs once the hold is lifted")
	}
	if len(d.sql.execs) != 0 || len(d.logs.find("held by QITS_DEPLOYMENTS_DATABASE_DROP_HOLD", map[string]string{"database": name})) != 2 {
		t.Fatal("nothing runs; the hold is logged each sweep")
	}

	d.svc.DropHold = nil
	d.svc.SweepRetiredDatabases(context.Background())
	if d.sql.exists("database", name) || d.rowExists(id) {
		t.Fatal("dropped once the hold is lifted")
	}
}

// qits-5690: the databases of one retired application are held without a setting, and let go again.
func TestARetiredApplicationsDatabaseIsHeldUntilTheHoldEnds(t *testing.T) {
	d := newDropFixture(t)
	ctx := context.Background()
	yes, no := true, false
	name, otherName := unique("qits_t_kept"), unique("qits_t_other")
	d.sql.create(name)
	d.sql.create(otherName)
	d.retire("gone")
	d.retire("other")
	id, other := d.claim("gone", d.env, "db", name), d.claim("other", d.env, "db", otherName)
	d.due(id)
	d.due(other)
	mark := func(keep *bool) PlannedDrop {
		t.Helper()
		if err := d.svc.MarkRetired(ctx, "gone", d.env, keep); err != nil {
			t.Fatal(err)
		}
		planned, err := d.svc.Planned(ctx, "gone", d.env)
		if err != nil || len(planned) != 1 || planned[0].Database != name {
			t.Fatalf("planned %+v %v", planned, err)
		}
		return planned[0]
	}

	if p := mark(&yes); !p.Held || p.DropAfter != nil {
		t.Fatalf("held: %+v", p)
	}
	d.svc.SweepRetiredDatabases(ctx)
	if !d.sql.exists("database", name) || !d.sql.exists("role", name) || !d.rowExists(id) {
		t.Fatal("held: database, role and row stay")
	}
	if d.sql.exists("database", otherName) || d.rowExists(other) {
		t.Fatal("the hold is of one application only")
	}

	if p := mark(nil); !p.Held {
		t.Fatalf("retiring again keeps the hold: %+v", p)
	}
	if p := mark(&no); p.Held || p.DropAfter == nil || time.Until(*p.DropAfter) < DefaultDropDelay-time.Minute {
		t.Fatalf("the end of a hold gives a new date: %+v", p)
	}
	first := mark(nil).DropAfter
	if again := mark(&no).DropAfter; !again.Equal(*first) {
		t.Fatalf("ending no hold moves no date: %s, %s", first, again)
	}
}

// A deployment that brings the application back ends the hold.
func TestAHoldEndsWithTheRetirement(t *testing.T) {
	d := newDropFixture(t)
	yes := true
	d.retire("back")
	id := d.claim("back", d.env, "db", unique("qits_t_back"))
	if err := d.svc.MarkRetired(context.Background(), "back", d.env, &yes); err != nil {
		t.Fatal(err)
	}
	d.deployment("back", "ACTIVE", s("3"))
	d.svc.SweepRetiredDatabases(context.Background())
	if _, ok := d.dropDate(id); ok {
		t.Fatal("an application that is deployed has no hold")
	}
}

// holdsBeforeDrop holds the application's databases once the sweep has listed what is due.
type holdsBeforeDrop struct {
	*realSQL
	hold func()
}

func (h holdsBeforeDrop) Databases(ctx context.Context, envName string) ([]string, error) {
	h.hold()
	return h.realSQL.Databases(ctx, envName)
}

func TestAHoldInTheMiddleOfASweepStillCounts(t *testing.T) {
	d := newDropFixture(t)
	yes := true
	name := unique("qits_t_late")
	d.sql.create(name)
	d.retire("late")
	id := d.claim("late", d.env, "db", name)
	d.due(id)
	d.svc.ServerSQL = holdsBeforeDrop{d.sql, func() {
		if err := d.svc.MarkRetired(context.Background(), "late", d.env, &yes); err != nil {
			t.Error(err)
		}
	}}
	d.svc.SweepRetiredDatabases(context.Background())
	if !d.sql.exists("database", name) || !d.rowExists(id) {
		t.Fatal("the hold came before the drop")
	}
}

// weekLater lets seven days pass for every date; a hold has none.
func (d *dropFixture) weekLater() {
	d.t.Helper()
	if _, err := d.pool.Exec(context.Background(), `UPDATE pd_resource_drop SET drop_after = now() - interval '1 minute' WHERE reason <> 'held'`); err != nil {
		d.t.Fatal(err)
	}
}

// A release of a held application that waits, is skipped or fails ends no hold, or the next sweep
// would give the database a date that nobody asked for.
func TestAHoldSurvivesAReleaseThatDoesNotGoLive(t *testing.T) {
	for _, status := range []string{"SPEC_UNREADABLE", "FAILED", "DECLARATION_REFUSED", "IMAGE_MISSING", "ROLLED_BACK", "QUEUED", "STARTING"} {
		t.Run(status, func(t *testing.T) {
			d := newDropFixture(t)
			ctx, yes := context.Background(), true
			name := unique("qits_t_skip")
			d.sql.create(name)
			d.retire("gone")
			id := d.claim("gone", d.env, "db", name)
			if err := d.svc.MarkRetired(ctx, "gone", d.env, &yes); err != nil {
				t.Fatal(err)
			}
			row := d.deployment("gone", status, s("3"))
			d.svc.SweepRetiredDatabases(ctx)
			if status == "QUEUED" || status == "STARTING" { // and then it fails
				if err := d.q.UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{ID: row, Status: "FAILED"}); err != nil {
					t.Fatal(err)
				}
				d.svc.SweepRetiredDatabases(ctx)
			}
			d.deployment("gone", "DECOMMISSIONED", s("4")) // the next one is skipped
			d.svc.SweepRetiredDatabases(ctx)
			d.weekLater()
			d.svc.SweepRetiredDatabases(ctx)
			if r, ok := d.dropDate(id); !ok || r.Reason != DropReasonHeld || !d.sql.exists("database", name) {
				t.Fatalf("the hold is gone: %+v %v", r, ok)
			}
		})
	}
}

// The deployment that ran before the application was held ends no hold either.
func TestAHoldOfAnApplicationThatIsNotRetiredYetStays(t *testing.T) {
	d := newDropFixture(t)
	yes := true
	d.deployment("live", "ACTIVE", s("1"))
	id := d.claim("live", d.env, "db", unique("qits_t_live"))
	if err := d.svc.MarkRetired(context.Background(), "live", d.env, &yes); err != nil {
		t.Fatal(err)
	}
	d.svc.SweepRetiredDatabases(context.Background())
	if r, ok := d.dropDate(id); !ok || r.Reason != DropReasonHeld {
		t.Fatalf("the hold is gone: %+v %v", r, ok)
	}
}

// duringDrop runs before the statements; failing keeps them from running.
type duringDrop struct {
	*realSQL
	before  func()
	failing bool
}

func (h duringDrop) Exec(ctx context.Context, envName string, statements []string) error {
	h.before()
	if h.failing {
		return errors.New("no")
	}
	return h.realSQL.Exec(ctx, envName, statements)
}

func TestAHoldDuringTheDropIsRefused(t *testing.T) {
	d := newDropFixture(t)
	ctx, yes := context.Background(), true
	name := unique("qits_t_race")
	d.sql.create(name)
	d.retire("late")
	id := d.claim("late", d.env, "db", name)
	d.due(id)
	var refused error
	d.svc.ServerSQL = duringDrop{realSQL: d.sql, before: func() { refused = d.svc.MarkRetired(ctx, "late", d.env, &yes) }, failing: true}
	d.svc.SweepRetiredDatabases(ctx)
	if refused == nil {
		t.Fatal("a hold is promised while the database is being dropped")
	}
	// The drop failed and the database is there, so it can be held again.
	if err := d.svc.MarkRetired(ctx, "late", d.env, &yes); err != nil || !d.sql.exists("database", name) {
		t.Fatal(err)
	}
	d.svc.SweepRetiredDatabases(ctx)
	if !d.sql.exists("database", name) {
		t.Fatal("held")
	}
}

// An application that is released again while the sweep runs keeps its database.
func TestADeploymentRecordedDuringTheSweepKeepsTheDatabase(t *testing.T) {
	for _, status := range []string{"QUEUED", "ACTIVE", "FAILED"} {
		t.Run(status, func(t *testing.T) {
			d := newDropFixture(t)
			name := unique("qits_t_mid")
			d.sql.create(name)
			d.retire("back")
			id := d.claim("back", d.env, "db", name)
			d.due(id)
			d.svc.ServerSQL = holdsBeforeDrop{d.sql, sync.OnceFunc(func() { d.deployment("back", status, s("3")) })}
			d.svc.SweepRetiredDatabases(context.Background())
			if !d.sql.exists("database", name) || !d.rowExists(id) {
				t.Fatal("dropped under a new deployment")
			}
		})
	}
}

// A drop that never reached the server leaves the database free to be held.
func TestADropThatRanNothingCanStillBeHeld(t *testing.T) {
	yes := true
	for name, c := range map[string]struct {
		set  func(f *fixture)
		held bool
	}{
		"the server is not running":  {func(f *fixture) { f.docker.running = map[string]string{} }, true},
		"the server does not answer": {func(f *fixture) { f.docker.waitOut = exitNoServer }, true},
		"the container was never made": {func(f *fixture) {
			f.docker.runExit, f.docker.inspect = 125, swarm.CmdResult{ExitCode: 1, Stderr: "Error: No such container: x"}
		}, true},
		"the container was made": {func(f *fixture) { f.docker.runExit = 125 }, false},
		"a statement failed":     {func(f *fixture) { f.docker.waitOut = "1" }, false},
	} {
		t.Run(name, func(t *testing.T) {
			d := newDropFixture(t)
			d.svc.ServerSQL = nil
			d.serverRunning()
			c.set(d.fixture)
			d.retire("down")
			d.due(d.claim("down", d.env, "db", "qits_down"))
			d.svc.SweepRetiredDatabases(context.Background())
			err := d.svc.MarkRetired(context.Background(), "down", d.env, &yes)
			if c.held && err != nil || !c.held && !errors.Is(err, ErrDropping) {
				t.Fatalf("hold: %v", err)
			}
		})
	}
}

// Of two retired claimants the last one takes the database with it, so its answer has the date.
func TestARetiredClaimantKeepsNoDatabase(t *testing.T) {
	d := newDropFixture(t)
	ctx, yes := context.Background(), true
	name := unique("qits_t_two")
	d.sql.create(name)
	d.retire("a")
	d.retire("b")
	a := d.claim("a", d.env, "db", name)
	d.claim("b", d.env, "db", name)
	planned := func(app string, keep *bool) PlannedDrop {
		t.Helper()
		if err := d.svc.MarkRetired(ctx, app, d.env, keep); err != nil {
			t.Fatal(err)
		}
		p, err := d.svc.Planned(ctx, app, d.env)
		if err != nil || len(p) != 1 {
			t.Fatalf("%+v %v", p, err)
		}
		return p[0]
	}
	if p := planned("a", nil); p.DropAfter != nil || !strings.Contains(p.KeptBecause, "claimed by b, and kept only as long as that lasts") {
		t.Fatalf("b is not retired yet: %+v", p)
	}
	b := planned("b", nil)
	if b.DropAfter == nil {
		t.Fatalf("both are retired: %+v", b)
	}
	if p := planned("a", nil); p.DropAfter == nil || !p.DropAfter.Equal(*b.DropAfter) {
		t.Fatalf("it goes with the last one, at %s: %+v", b.DropAfter, p)
	}
	if planned("b", &yes); planned("a", nil).DropAfter != nil {
		t.Fatal("b holds it")
	}
	d.weekLater()
	d.svc.SweepRetiredDatabases(ctx)
	if !d.sql.exists("database", name) || d.rowExists(a) {
		t.Fatal("only the row of a goes")
	}
}

// What the sweep will not drop is not announced as deleted.
func TestPlannedNamesWhyADatabaseIsKept(t *testing.T) {
	d := newDropFixture(t)
	d.svc.DropHold = []string{"qits_setting"}
	d.claim("gone", d.env, "a", "qits_setting")
	d.claim("gone", d.env, "b", "qits_shared")
	d.claim("successor", d.env, "db", "qits_shared")
	d.claim("gone", d.env, "c", d.svc.ownDatabase())
	if err := d.svc.MarkRetired(context.Background(), "gone", d.env, nil); err != nil {
		t.Fatal(err)
	}
	planned, err := d.svc.Planned(context.Background(), "gone", d.env)
	if err != nil || len(planned) != 3 {
		t.Fatalf("%+v %v", planned, err)
	}
	want := map[string]string{"qits_setting": "DROP_HOLD", "qits_shared": "claimed by successor", d.svc.ownDatabase(): "the deployer's own"}
	for _, p := range planned {
		if p.DropAfter != nil || p.Held || !strings.Contains(p.KeptBecause, want[p.Database]) {
			t.Errorf("%+v", p)
		}
	}
}

// AC 6: a row whose database no longer exists is deleted at its date.
func TestAStaleRowIsDeletedAtItsDate(t *testing.T) {
	d := newDropFixture(t)
	name := unique("qits_t_stale")
	d.retire("gone")
	id := d.claim("gone", d.env, "db", name)
	d.due(id)

	d.svc.SweepRetiredDatabases(context.Background())

	if d.rowExists(id) {
		t.Fatal("stale row deleted")
	}
	// The database is not there, so only the role drop runs; the role is gone too and that succeeds.
	if len(d.sql.execs) != 1 || len(d.sql.execs[0]) != 2 || !strings.HasPrefix(d.sql.execs[0][1], "DROP ROLE IF EXISTS") {
		t.Fatalf("execs %v", d.sql.execs)
	}
	if got := d.logs.find("resource row deleted", map[string]string{"database": name}); len(got) != 1 || !strings.Contains(got[0].attrs["reason"], "stale") {
		t.Fatalf("logged %+v", got)
	}
}

// AC 7: a deploy before the date cancels the drop.
func TestADeployBeforeTheDateCancelsTheDrop(t *testing.T) {
	d := newDropFixture(t)
	name := unique("qits_t_back")
	d.sql.create(name)
	d.retire("back")
	id := d.claim("back", d.env, "db", name)
	d.due(id)
	d.deployment("back", "QUEUED", s("3"))

	d.svc.SweepRetiredDatabases(context.Background())

	if !d.sql.exists("database", name) || !d.rowExists(id) {
		t.Fatal("kept")
	}
	if _, ok := d.dropDate(id); ok {
		t.Fatal("date removed")
	}
	if len(d.logs.find("drop cancelled", map[string]string{"application": "back", "database": name})) != 1 {
		t.Fatal("the cancel is logged")
	}
}

// AC 8: a failed drop stays due and is tried again on the next sweep.
func TestAFailedRetiredDropIsTriedAgain(t *testing.T) {
	d := newDropFixture(t)
	name := unique("qits_t_retry")
	d.sql.create(name)
	d.retire("gone")
	id := d.claim("gone", d.env, "db", name)
	d.due(id)
	d.sql.fail = errors.New("server busy")

	d.svc.SweepRetiredDatabases(context.Background())
	if !d.sql.exists("database", name) || !d.rowExists(id) {
		t.Fatal("kept after a failure")
	}
	if _, ok := d.dropDate(id); !ok {
		t.Fatal("still due")
	}
	if got := d.logs.find("drop failed, tried again next sweep", map[string]string{"database": name}); len(got) != 1 || got[0].level != slog.LevelWarn || got[0].attrs["error"] != "server busy" {
		t.Fatalf("logged %+v", got)
	}

	d.sql.fail = nil
	d.svc.SweepRetiredDatabases(context.Background())
	if d.sql.exists("database", name) || d.rowExists(id) {
		t.Fatal("dropped on the next sweep")
	}
}

// AC 9: dropping a database and role that are both gone succeeds. With the server's list
// unknown, the drop runs blind and IF EXISTS makes it succeed.
func TestDroppingWhatIsGoneSucceeds(t *testing.T) {
	d := newDropFixture(t)
	name := unique("qits_t_blind")
	d.retire("gone")
	id := d.claim("gone", d.env, "db", name)
	d.due(id)
	d.sql.listFail = errors.New("cannot list")

	d.svc.SweepRetiredDatabases(context.Background())

	if d.rowExists(id) {
		t.Fatal("row deleted")
	}
	if len(d.sql.execs) != 1 || len(d.sql.execs[0]) != 3 || !strings.HasPrefix(d.sql.execs[0][1], "DROP DATABASE IF EXISTS") {
		t.Fatalf("execs %v", d.sql.execs)
	}
	if len(d.logs.find("could not list the databases", nil)) == 0 {
		t.Fatal("the failed listing is logged")
	}
}

// AC 10: a database with no row is reported and never dropped. System databases are not
// reported.
func TestADatabaseWithNoRowIsReportedNotDropped(t *testing.T) {
	d := newDropFixture(t)
	orphan := unique("qits_t_orphan")
	claimed := unique("qits_t_claimed")
	noEnv := unique("qits_t_noenvonly")
	for _, n := range []string{orphan, claimed, noEnv} {
		d.sql.create(n)
	}
	d.claim("live", d.env, "db", claimed)
	d.noEnvClaim("boot-app", noEnv, noEnv)

	d.svc.SweepRetiredDatabases(context.Background())

	if !d.sql.exists("database", orphan) || len(d.sql.execs) != 0 {
		t.Fatal("never dropped")
	}
	if got := d.logs.find("has no resource row", map[string]string{"database": orphan, "environment": "dev"}); len(got) != 1 || got[0].level != slog.LevelWarn {
		t.Fatalf("reported %+v", got)
	}
	if len(d.logs.find("has no resource row", map[string]string{"database": claimed})) != 0 {
		t.Fatal("a claimed database is not reported")
	}
	if len(d.logs.find("has no resource row", map[string]string{"database": noEnv})) != 0 {
		t.Fatal("a database a row with no environment claims is not reported")
	}
	for _, quiet := range []string{"postgres", "template1"} {
		if len(d.logs.find("has no resource row", map[string]string{"database": quiet})) != 0 {
			t.Fatalf("%s is not reported", quiet)
		}
	}
}

// --- edges -----------------------------------------------------------------------------------------

func TestNamesThatAreNotSafeAreLeftAlone(t *testing.T) {
	d := newDropFixture(t)
	d.retire("gone")
	badDB := d.claim("gone", d.env, "db", `bad'name`)
	d.due(badDB)
	ctx := context.Background()
	good := unique("qits_t_good")
	badRole := ids.New().String()
	if _, err := d.q.InsertResource(ctx, store.InsertResourceParams{
		ID: badRole, ApplicationName: "gone", EnvironmentName: &d.env, ResourceName: "other", ResourceType: resources.TypePostgres,
		DatabaseName: &good, RoleName: s(`bad"role`), Password: "pw", CreatedAt: time.Now().UTC(), Server: resources.ServerPrivate,
	}); err != nil {
		t.Fatal(err)
	}
	d.due(badRole)

	d.svc.SweepRetiredDatabases(ctx)

	if !d.rowExists(badDB) || !d.rowExists(badRole) || len(d.sql.execs) != 0 {
		t.Fatalf("left alone: execs %v", d.sql.execs)
	}
	if len(d.logs.find("database name is not safe", nil)) != 1 || len(d.logs.find("role name is not safe", nil)) != 1 {
		t.Fatal("logged")
	}
}

func TestTheDeployersOwnDatabaseIsNeverDropped(t *testing.T) {
	d := newDropFixture(t)
	own := d.svc.ownDatabase()
	if own == "" {
		t.Fatal("the pool names its database")
	}
	d.retire("old-deployer")
	id := d.claim("old-deployer", d.env, "db", own)
	d.due(id)
	d.svc.SweepRetiredDatabases(context.Background())
	if len(d.sql.execs) != 0 || !d.rowExists(id) || !d.sql.exists("database", own) {
		t.Fatalf("kept: %v", d.sql.execs)
	}
	if len(d.logs.find("the deployer's own database", map[string]string{"database": own})) != 1 {
		t.Fatal("logged")
	}
	if (&Service{}).ownDatabase() != "" {
		t.Fatal("no pool, no name")
	}
}

func TestTheAdminRoleAndSystemNamesAreNeverDropped(t *testing.T) {
	d := newDropFixture(t)
	d.retire("gone")
	ctx := context.Background()
	id := ids.New().String()
	if _, err := d.q.InsertResource(ctx, store.InsertResourceParams{
		ID: id, ApplicationName: "gone", EnvironmentName: &d.env, ResourceName: "db", ResourceType: resources.TypePostgres,
		DatabaseName: s("template1"), RoleName: s("postgres"), Password: "pw", CreatedAt: time.Now().UTC(), Server: resources.ServerPrivate,
	}); err != nil {
		t.Fatal(err)
	}
	d.due(id)
	d.svc.SweepRetiredDatabases(ctx)
	if len(d.sql.execs) != 0 || d.rowExists(id) {
		t.Fatalf("only the row goes: %v", d.sql.execs)
	}
}

func TestTheSweepNeedsAServer(t *testing.T) {
	f := newFixture(t)
	f.svc.Driver = nil
	f.svc.SweepRetiredDatabases(context.Background())
	f.svc.Driver, f.svc.AdminPassword = swarm.NewDriver(swarm.Config{}, f.docker), " "
	f.svc.SweepRetiredDatabases(context.Background())
	if len(f.docker.calls) != 0 {
		t.Fatalf("calls %+v", f.docker.calls)
	}
	if f.svc.dropDelay() != DefaultDropDelay || (&Service{DropDelay: time.Hour}).dropDelay() != time.Hour {
		t.Fatal("delay")
	}
	if deref(nil) != "" {
		t.Fatal("deref")
	}
	if (&Service{}).adminUser() != "postgres" || (&Service{AdminUser: "admin"}).adminUser() != "admin" {
		t.Fatal("admin user")
	}
	if (&Service{}).network() != "qits-private" || (&Service{PrivateNetwork: "priv"}).network() != "priv" {
		t.Fatal("network")
	}
}

func TestStoreFailuresStopTheSweepQuietly(t *testing.T) {
	d := newDropFixture(t)
	d.pool.Close()
	d.svc.SweepRetiredDatabases(context.Background())
	if err := d.svc.MarkRetired(context.Background(), "a", "dev", nil); err == nil {
		t.Fatal("mark fails on a closed pool")
	}
	for _, keep := range []bool{true, false} {
		if err := d.svc.MarkRetired(context.Background(), "a", "dev", &keep); err == nil {
			t.Fatal("a hold that is not stored is an error")
		}
	}
	if _, err := d.svc.Planned(context.Background(), "a", "dev"); err == nil {
		t.Fatal("planned fails on a closed pool")
	}
	if len(d.logs.find("could not clear drop dates of gone resources", nil)) != 1 {
		t.Fatalf("logged %+v", d.logs.lines)
	}
}

// --- the psql container ----------------------------------------------------------------------------

func TestContainerSQLRunsPsqlInTheServersImage(t *testing.T) {
	f := newFixture(t)
	f.serverRunning()
	c := containerSQL{s: f.svc}
	ctx := context.Background()

	if err := c.Exec(ctx, f.env, []string{`DROP DATABASE IF EXISTS "qits_x";`, `DROP ROLE IF EXISTS "qits_x";`}); err != nil {
		t.Fatal(err)
	}
	runs := f.docker.verbs("run")
	if len(runs) != 1 {
		t.Fatalf("runs %v", runs)
	}
	args := strings.Join(runs[0], " ")
	for _, want := range []string{
		"--name qits-dbdrop-drop-retired-", "--network qits-private", "-e PGHOST=dev-qits-oci-postgresql-private",
		"registry.example/qits/pg:1 -c set -eu",
		`-d postgres -c 'DROP DATABASE IF EXISTS "qits_x";'`, `-d postgres -c 'DROP ROLE IF EXISTS "qits_x";'`,
	} {
		if !strings.Contains(args, want) {
			t.Errorf("argv lacks %q: %s", want, args)
		}
	}
	if strings.Contains(args, "admin-pw") {
		t.Fatal("the password stays out of argv")
	}

	if err := c.Exec(ctx, "prod", []string{"SELECT 1;"}); !errors.Is(err, errServerNotRunning) {
		t.Fatalf("not running: %v", err)
	}
	if _, err := c.Databases(ctx, "prod"); !errors.Is(err, errServerNotRunning) {
		t.Fatalf("not running: %v", err)
	}
}

func TestContainerSQLListsDatabasesFromTheContainerOutput(t *testing.T) {
	f := newFixture(t)
	f.serverRunning()
	f.docker.logsOut = "postgres\ntemplate0\n\n qits_a \nqits_b\n"
	c := containerSQL{s: f.svc}
	names, err := c.Databases(context.Background(), f.env)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(names, ",") != "postgres,template0,qits_a,qits_b" {
		t.Fatalf("names %q", names)
	}
	args := strings.Join(f.docker.verbs("run")[0], " ")
	if !strings.Contains(args, "--name qits-dbdrop-list-databases-") || !strings.Contains(args, "-At -c 'SELECT datname FROM pg_database ORDER BY 1'") {
		t.Fatalf("argv %s", args)
	}
	if logs := f.docker.verbs("logs"); len(logs) != 1 || len(logs[0]) != 2 {
		t.Fatalf("logs %v", logs)
	}

	f.docker.logsFails = true
	if _, err := c.Databases(context.Background(), f.env); err == nil || strings.Contains(err.Error(), "admin-pw") {
		t.Fatalf("a failed read: %v", err)
	}
	f.docker.logsFails, f.docker.logsErr = false, errors.New("docker gone")
	if _, err := c.Databases(context.Background(), f.env); err == nil {
		t.Fatal("a docker error")
	}
	f.docker.logsErr, f.docker.waitOut = nil, "1"
	if _, err := c.Databases(context.Background(), f.env); err == nil {
		t.Fatal("psql failed")
	}
}

// qits-5496: the image declares a volume, so each container has an unnamed one, which goes with it.
func TestThePsqlContainerIsRemovedWithItsUnnamedVolume(t *testing.T) {
	for name, waitOut := range map[string]string{"psql succeeds": "0", "psql fails": "3"} {
		d := &fakeDocker{running: map[string]string{resources.ServerHost("dev"): "pg:18"}, waitOut: waitOut}
		c := containerSQL{s: &Service{Driver: swarm.NewDriver(swarm.Config{}, d), AdminPassword: "admin-pw"}}
		_ = c.Exec(context.Background(), "dev", []string{"SELECT 1;"})
		_, _ = c.Databases(context.Background(), "dev")
		runs, rms := d.verbs("run"), d.verbs("rm")
		if len(runs) != 2 || len(rms) != 2 {
			t.Fatalf("%s: run %v, rm %v", name, runs, rms)
		}
		for i, run := range runs {
			if !slices.Equal(rms[i], []string{"rm", "-f", "-v", run[3]}) {
				t.Errorf("%s: rm %v of %s", name, rms[i], run[3])
			}
			// It mounts no volume of anybody else.
			for _, arg := range run {
				if arg == "-v" || strings.HasPrefix(arg, "--volume") || strings.HasPrefix(arg, "--mount") {
					t.Errorf("%s: argv %v", name, run)
				}
			}
		}
	}
}

// The sweep through the container path: the database listing and the drop both run as one-shot
// containers.
func TestTheSweepRunsThroughContainersByDefault(t *testing.T) {
	f := newFixture(t)
	if _, err := f.pool.Exec(context.Background(), `TRUNCATE pd_resource_drop`); err != nil {
		t.Fatal(err)
	}
	f.serverRunning()
	f.docker.logsOut = "postgres\nqits_gone\n"
	f.deployment("gone", "DECOMMISSIONED", s("1"))
	id := f.claim("gone", f.env, "db", "qits_gone")
	if _, err := f.pool.Exec(context.Background(), `INSERT INTO pd_resource_drop VALUES ($1, $2, $2, 'retired')`, id, time.Now().UTC().Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}

	f.svc.SweepRetiredDatabases(context.Background())

	var names []string
	for _, r := range f.docker.verbs("run") {
		names = append(names, r[3])
	}
	if len(names) != 2 || !strings.HasPrefix(names[0], "qits-dbdrop-list-databases-") || !strings.HasPrefix(names[1], "qits-dbdrop-drop-retired-") {
		t.Fatalf("containers %v", names)
	}
	var n int
	_ = f.pool.QueryRow(context.Background(), `SELECT count(*) FROM pd_resource WHERE id = $1`, id).Scan(&n)
	if n != 0 {
		t.Fatal("row deleted")
	}
}
