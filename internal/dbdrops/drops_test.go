package dbdrops

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/pgservertest"
	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/ids"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

// The retired-database sweep (qits-4313). realSQL runs the sweep's statements on the test's own
// Postgres server, so every drop below is a real DROP DATABASE and DROP ROLE.

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

// --- the deployer's database ---------------------------------------------------------------------

type fixture struct {
	t     *testing.T
	pool  *db.Pool
	q     *store.Queries
	envID string
	env   string
	svc   *Service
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
	f := &fixture{t: t, pool: pool, q: store.New(pool), envID: ids.New().String(), env: "dev"}
	if _, err := f.q.InsertEnvironment(context.Background(), store.InsertEnvironmentParams{
		ID: f.envID, Name: f.env, Network: "qits-net", Designated: true, CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	f.svc = &Service{Pool: pool}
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

// realSQL is the service's own ServerSQL on the test's server.
type realSQL struct {
	t        *testing.T
	mu       sync.Mutex
	execs    [][]string
	fail     error
	listFail error
}

func (r *realSQL) direct() directSQL {
	cfg, err := pgx.ParseConfig(pgtest.DSN(r.t))
	if err != nil {
		r.t.Fatal(err)
	}
	return directSQL{&resources.PgServer{User: cfg.User, Password: cfg.Password,
		Address: func(string) (string, uint16) { return cfg.Host, cfg.Port }}}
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
	return r.direct().Exec(ctx, envName, statements)
}

func (r *realSQL) Databases(ctx context.Context, envName string) ([]string, error) {
	if r.listFail != nil {
		return nil, r.listFail
	}
	return r.direct().Databases(ctx, envName)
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
	if got := d.logs.find("has no resource row", map[string]string{"database": name}); len(got) != 0 {
		t.Fatalf("a dropped database is not one without a row: %+v", got) // qits-5766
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

// ownServer has the sweep work on a server that the test can stop, behind a proxy that can lose statements.
func (d *dropFixture) ownServer(names ...string) (*pgservertest.Server, *pgservertest.Proxy) {
	d.t.Helper()
	server := pgservertest.New(d.t, "admin-pw")
	proxy := pgservertest.NewProxy(d.t, fmt.Sprintf("127.0.0.1:%d", server.Port))
	d.svc.ServerSQL = nil
	d.svc.Server = &resources.PgServer{Password: "admin-pw", Address: proxy.Address}
	for _, n := range names {
		server.Exec("postgres", "CREATE ROLE "+n+" LOGIN", "CREATE DATABASE "+n+" OWNER "+n)
	}
	return server, proxy
}

func has(server *pgservertest.Server, name string) (database, role bool) {
	return len(server.Rows("postgres", "SELECT datname::text FROM pg_database WHERE datname = '"+name+"'")) == 1,
		len(server.Rows("postgres", "SELECT rolname::text FROM pg_roles WHERE rolname = '"+name+"'")) == 1
}

// A drop that began nothing leaves the database free to be held. One of which nobody knows how it ended
// does not, and the next sweep ends it.
func TestADropThatRanNothingCanStillBeHeld(t *testing.T) {
	yes := true
	dropping := func(what pgservertest.What) func(*pgservertest.Server, *pgservertest.Proxy, *dropFixture) {
		return func(_ *pgservertest.Server, proxy *pgservertest.Proxy, _ *dropFixture) {
			proxy.On(func(st string) pgservertest.What {
				if strings.HasPrefix(st, "DROP DATABASE") {
					return what
				}
				return pgservertest.Pass
			})
		}
	}
	for name, c := range map[string]struct {
		set  func(*pgservertest.Server, *pgservertest.Proxy, *dropFixture)
		held bool
	}{
		"the server is not running": {func(s *pgservertest.Server, _ *pgservertest.Proxy, _ *dropFixture) { s.Stop() }, true},
		"it stops after the list": {func(s *pgservertest.Server, _ *pgservertest.Proxy, d *dropFixture) {
			d.svc.ServerSQL = beforeExec{directSQL{d.svc.Server}, sync.OnceFunc(s.Stop)}
		}, true},
		"a wrong password": {func(_ *pgservertest.Server, _ *pgservertest.Proxy, d *dropFixture) {
			wrong := *d.svc.Server
			wrong.Password = "wrong"
			d.svc.Server = &wrong
		}, true},
		"a connection is open": {func(s *pgservertest.Server, _ *pgservertest.Proxy, d *dropFixture) {
			c, err := s.Open("postgres", "admin-pw", "qits_down")
			if err != nil {
				d.t.Fatal(err)
			}
			d.t.Cleanup(func() { c.Close(context.Background()) })
		}, true},
		"the connection is lost before": {dropping(pgservertest.Lose), false},
		"the connection is lost after":  {dropping(pgservertest.PassLose), false},
		"the server does not answer it": {func(s *pgservertest.Server, p *pgservertest.Proxy, d *dropFixture) {
			dropping(pgservertest.Hold)(s, p, d)
			d.svc.Server.Timeout = time.Second
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			d := newDropFixture(t)
			server, proxy := d.ownServer("qits_down", "qits_next")
			right := d.svc.Server
			d.retire("down")
			d.retire("next")
			id, next := d.claim("down", d.env, "db", "qits_down"), d.claim("next", d.env, "db", "qits_next")
			d.due(id)
			c.set(server, proxy, d)

			d.svc.SweepRetiredDatabases(context.Background())
			if !d.rowExists(id) || !d.rowExists(next) {
				t.Fatal("the row stays")
			}
			err := d.svc.MarkRetired(context.Background(), "down", d.env, &yes)
			if c.held && err != nil || !c.held && !errors.Is(err, ErrDropping) {
				t.Fatalf("hold: %v", err)
			}
			for _, l := range d.logs.lines {
				if strings.Contains(l.attrs["error"], "admin-pw") {
					t.Fatalf("logged %+v", l)
				}
			}
			if c.held {
				return
			}
			proxy.On(nil)
			right.Timeout = 0
			d.svc.SweepRetiredDatabases(context.Background())
			if db, role := has(server, "qits_down"); db || role || d.rowExists(id) {
				t.Fatalf("the next sweep ends it: database %v, role %v", db, role)
			}
		})
	}
}

// qits-5779: a database stuck in dropping is unclaimed when added to QITS_DEPLOYMENTS_DATABASE_DROP_HOLD,
// unblocking deployment approvals and holds while keeping the database and resource row.
func TestADropHoldUnclaimsAStuckDroppingRow(t *testing.T) {
	d := newDropFixture(t)
	ctx, yes := context.Background(), true
	server, proxy := d.ownServer("qits_stuck")
	d.retire("stuck")
	id := d.claim("stuck", d.env, "db", "qits_stuck")
	d.due(id)

	// Sweep 1: lose the connection on DROP DATABASE so the row stays in dropping.
	proxy.On(func(st string) pgservertest.What {
		if strings.HasPrefix(st, "DROP DATABASE") {
			return pgservertest.Lose
		}
		return pgservertest.Pass
	})
	d.svc.SweepRetiredDatabases(ctx)

	before, ok := d.dropDate(id)
	if !ok || before.Reason != DropReasonDropping {
		t.Fatalf("expected dropping after unclear failure: %+v %v", before, ok)
	}
	if err := d.svc.MarkRetired(ctx, "stuck", d.env, &yes); !errors.Is(err, ErrDropping) {
		t.Fatalf("expected ErrDropping before DropHold: %v", err)
	}
	tx, err := d.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	err = KeepForDeployment(ctx, store.New(tx), "stuck", d.env)
	_ = tx.Rollback(ctx)
	if !errors.Is(err, ErrDropping) {
		t.Fatalf("expected KeepForDeployment ErrDropping before DropHold: %v", err)
	}

	// Operator adds the database to QITS_DEPLOYMENTS_DATABASE_DROP_HOLD; next sweep unclaims it.
	proxy.On(nil)
	d.svc.DropHold = []string{"qits_stuck"}
	d.svc.SweepRetiredDatabases(ctx)

	after, ok := d.dropDate(id)
	if !ok || after.Reason != DropReasonRetired || !after.DropAfter.Equal(before.DropAfter) {
		t.Fatalf("expected unclaimed to retired with same drop_after: %+v (was %+v) %v", after, before, ok)
	}
	if dbExists, roleExists := has(server, "qits_stuck"); !dbExists || !roleExists || !d.rowExists(id) {
		t.Fatalf("database, role and row must stay: db=%v role=%v row=%v", dbExists, roleExists, d.rowExists(id))
	}

	// Deployment approval (KeepForDeployment) now succeeds (tested in a rolled-back tx).
	tx, err = d.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	err = KeepForDeployment(ctx, store.New(tx), "stuck", d.env)
	_ = tx.Rollback(ctx)
	if err != nil {
		t.Fatalf("KeepForDeployment after DropHold sweep: %v", err)
	}

	// MarkRetired(..., keep=true) also succeeds now.
	if err := d.svc.MarkRetired(ctx, "stuck", d.env, &yes); err != nil {
		t.Fatalf("MarkRetired(keep=true) after DropHold sweep: %v", err)
	}
	if r, ok := d.dropDate(id); !ok || r.Reason != DropReasonHeld {
		t.Fatalf("expected held: %+v %v", r, ok)
	}
}

// qits-5779: once a prior sweep leaves a row in dropping (e.g. database deleted, role drop failed),
// a subsequent sweep where nothing runs must never unclaim it back to retired.
func TestARowAlreadyDroppingIsNeverUnclaimedOnLaterFailure(t *testing.T) {
	d := newDropFixture(t)
	ctx, yes := context.Background(), true
	server, _ := d.ownServer("qits_gone_db")
	// Give the role another database so DROP DATABASE succeeds on qits_gone_db but DROP ROLE fails.
	server.Exec("postgres", "CREATE DATABASE qits_role_blocker OWNER qits_gone_db")
	d.retire("half")
	id := d.claim("half", d.env, "db", "qits_gone_db")
	d.due(id)

	// Sweep 1: database is deleted, role drop fails -> row stays in dropping.
	d.svc.SweepRetiredDatabases(ctx)
	if dbExists, roleExists := has(server, "qits_gone_db"); dbExists || !roleExists {
		t.Fatalf("expected db gone and role still present: db=%v role=%v", dbExists, roleExists)
	}
	if r, ok := d.dropDate(id); !ok || r.Reason != DropReasonDropping {
		t.Fatalf("expected dropping after sweep 1: %+v %v", r, ok)
	}

	// Sweep 2: server stops after Databases() so Exec fails with errNothingRan.
	d.svc.ServerSQL = beforeExec{directSQL{d.svc.Server}, sync.OnceFunc(server.Stop)}
	d.svc.SweepRetiredDatabases(ctx)

	if r, ok := d.dropDate(id); !ok || r.Reason != DropReasonDropping {
		t.Fatalf("row must remain dropping after sweep 2 errNothingRan: %+v %v", r, ok)
	}
	if err := d.svc.MarkRetired(ctx, "half", d.env, &yes); !errors.Is(err, ErrDropping) {
		t.Fatalf("MarkRetired(keep=true) must still return ErrDropping: %v", err)
	}
}

// beforeExec runs before once the list is read.
type beforeExec struct {
	directSQL
	before func()
}

func (b beforeExec) Exec(ctx context.Context, envName string, statements []string) error {
	b.before()
	return b.directSQL.Exec(ctx, envName, statements)
}

// A server that is away holds up the deployments behind the sweep once, not for each database.
func TestASweepAsksAServerThatIsAwayOnlyOnce(t *testing.T) {
	for _, at := range []string{"SELECT datname", "DROP DATABASE"} {
		t.Run(at, func(t *testing.T) {
			d := newDropFixture(t)
			names := []string{"qits_one", "qits_two", "qits_three"}
			_, proxy := d.ownServer(names...)
			d.svc.Server.Timeout = 300 * time.Millisecond
			for _, n := range names {
				d.retire(n)
				d.due(d.claim(n, d.env, "db", n))
			}
			proxy.On(func(st string) pgservertest.What {
				if strings.HasPrefix(st, at) {
					return pgservertest.Hold
				}
				return pgservertest.Pass
			})
			d.svc.SweepRetiredDatabases(context.Background())
			held := 0
			for _, st := range proxy.Statements() {
				if strings.HasPrefix(st, at) {
					held++
				}
			}
			if held != 1 {
				t.Fatalf("asked %d times: %q", held, proxy.Statements())
			}
		})
	}
}

// Whoever is connected to a retired database still uses it, so it is not dropped under them.
func TestADatabaseWithAnOpenConnectionIsDroppedByALaterSweep(t *testing.T) {
	d := newDropFixture(t)
	server, _ := d.ownServer("qits_used")
	d.retire("gone")
	id := d.claim("gone", d.env, "db", "qits_used")
	d.due(id)
	c, err := server.Open("postgres", "admin-pw", "qits_used")
	if err != nil {
		t.Fatal(err)
	}
	d.svc.SweepRetiredDatabases(context.Background())
	if db, role := has(server, "qits_used"); !db || !role || !d.rowExists(id) {
		t.Fatalf("kept: database %v, role %v", db, role)
	}
	if err := c.Ping(context.Background()); err != nil {
		t.Fatalf("the connection was ended: %v", err)
	}
	if got := d.logs.find("drop failed, tried again next sweep", map[string]string{"database": "qits_used"}); len(got) != 1 ||
		!strings.Contains(got[0].attrs["error"], "SQLSTATE 55006") || !strings.Contains(got[0].attrs["error"], "1 other session") {
		t.Fatalf("logged %+v", d.logs.lines)
	}
	c.Close(context.Background())
	d.svc.SweepRetiredDatabases(context.Background())
	if db, role := has(server, "qits_used"); db || role || d.rowExists(id) {
		t.Fatalf("dropped by the next sweep: database %v, role %v", db, role)
	}
}

// Postgres leaves a database that it cannot connect to any more when a drop is interrupted.
func TestADatabaseThatPostgresCallsInvalidIsDropped(t *testing.T) {
	d := newDropFixture(t)
	server, _ := d.ownServer("qits_half")
	server.Exec("postgres", "UPDATE pg_database SET datconnlimit = -2 WHERE datname = 'qits_half'")
	d.retire("gone")
	id := d.claim("gone", d.env, "db", "qits_half")
	d.due(id)
	d.svc.SweepRetiredDatabases(context.Background())
	if db, role := has(server, "qits_half"); db || role || d.rowExists(id) {
		t.Fatalf("database %v, role %v", db, role)
	}
}

// qits-5872: a row already in 'dropping' (e.g. after a crash left the database half-dropped) is not
// unmarked by a newer non-live deployment row such as FAILED, so the next sweep finishes dropping it.
func TestADroppingRowIsNotDiscardedByAFailedDeployment(t *testing.T) {
	d := newDropFixture(t)
	ctx := context.Background()
	server, proxy := d.ownServer("qits_half_drop")
	d.retire("gone")
	id := d.claim("gone", d.env, "db", "qits_half_drop")
	d.due(id)

	// Sweep 1: lose the connection on DROP DATABASE so the row stays in 'dropping',
	// and mark the database invalid as Postgres does after a mid-drop crash.
	proxy.On(func(st string) pgservertest.What {
		if strings.HasPrefix(st, "DROP DATABASE") {
			return pgservertest.Lose
		}
		return pgservertest.Pass
	})
	d.svc.SweepRetiredDatabases(ctx)
	proxy.On(nil)
	server.Exec("postgres", "UPDATE pg_database SET datconnlimit = -2 WHERE datname = 'qits_half_drop'")

	if r, ok := d.dropDate(id); !ok || r.Reason != DropReasonDropping {
		t.Fatalf("expected dropping after sweep 1: %+v %v", r, ok)
	}

	// A newer FAILED deployment row arrives before the next sweep.
	d.deployment("gone", "FAILED", s("3"))

	// Sweep 2: UnmarkLiveResourceDrops must leave 'dropping' alone and the sweep must finish the drop.
	d.svc.SweepRetiredDatabases(ctx)
	if db, role := has(server, "qits_half_drop"); db || role || d.rowExists(id) {
		t.Fatalf("expected sweep 2 to finish dropping half-dropped database: db=%v role=%v row=%v", db, role, d.rowExists(id))
	}
	if _, ok := d.dropDate(id); ok {
		t.Fatal("expected drop date to be cleared once dropped")
	}
}

func TestAFaultOfTheServerLeavesTheDropOpen(t *testing.T) {
	for code, open := range map[string]bool{"XX000": true, "58030": true, "53100": true, "55006": false, "42501": false, "2BP01": false, "": false} {
		if got := mayHaveDropped(fmt.Errorf("x: %w", &resources.PgRefusal{Code: code})); got != open {
			t.Errorf("%q: %v", code, got)
		}
	}
	if mayHaveDropped(errors.New("x")) {
		t.Error("any other error")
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
	d := newDropFixture(t)
	d.retire("gone")
	id := d.claim("gone", d.env, "db", "qits_gone")
	d.svc.ServerSQL = nil
	for _, server := range []*resources.PgServer{nil, {Password: " "}} {
		d.svc.Server = server
		d.svc.SweepRetiredDatabases(context.Background())
	}
	if _, ok := d.dropDate(id); ok {
		t.Fatal("nothing is swept without a server")
	}
	if d.svc.dropDelay() != DefaultDropDelay || (&Service{DropDelay: time.Hour}).dropDelay() != time.Hour {
		t.Fatal("delay")
	}
	if deref(nil) != "" {
		t.Fatal("deref")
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
