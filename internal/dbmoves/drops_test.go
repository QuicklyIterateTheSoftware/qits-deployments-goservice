package dbmoves

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-integrations-golib/ids"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

// The retired-database sweep (qits-4313). realSQL runs the sweep's statements on the test's own
// Postgres server, so every drop below is a real DROP DATABASE and DROP ROLE.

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

func (r *realSQL) Exec(ctx context.Context, server, envName string, statements []string) error {
	r.mu.Lock()
	r.execs = append(r.execs, append([]string{server + "@" + envName}, statements...))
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

func (r *realSQL) Databases(ctx context.Context, _, _ string) ([]string, error) {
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
	one := d.claim("gone", d.env, "db", "qits_gone", resources.ServerPrivate)
	two := d.claim("gone", d.env, "events", "qits_gone_events", resources.ServerPrivate)
	other := d.claim("other", d.env, "db", "qits_other", resources.ServerPrivate)
	before := time.Now().UTC().Add(-time.Millisecond) // Postgres keeps microseconds
	if err := d.svc.MarkRetired(context.Background(), "gone", d.env); err != nil {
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
	id := d.claim("early", d.env, "db", name, resources.ServerPrivate)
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
	id := d.claim("gone", d.env, "db", name, resources.ServerPrivate)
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
	if len(d.sql.execs) != 1 || d.sql.execs[0][0] != "private@dev" {
		t.Fatalf("execs %v", d.sql.execs)
	}
	fields := map[string]string{"application": "gone", "environment": "dev", "server": "private", "database": name, "role": name, "resourceId": id}
	if len(d.logs.find("sweep: dropped", fields)) != 1 {
		t.Fatalf("drop logged: %+v", d.logs.lines)
	}
	if got := d.logs.find("resource row deleted", fields); len(got) != 1 || !strings.Contains(got[0].attrs["reason"], "retired") {
		t.Fatalf("row deletion logged: %+v", got)
	}
}

// AC 4: a database also claimed on the same server is never dropped; only the retired row goes.
func TestASharedDatabaseIsKeptAndOnlyTheRetiredRowGoes(t *testing.T) {
	d := newDropFixture(t)
	name := unique("qits_t_shared")
	d.sql.create(name)
	d.retire("java-app")
	retired := d.claim("java-app", d.env, "db", name, resources.ServerPrivate)
	d.deployment("go-app", "ACTIVE", s("1"))
	live := d.claim("go-app", d.env, "db", name, resources.ServerPrivate)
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

// The same database name on the other server is a different database: it does not count.
func TestTheSameNameOnTheOtherServerIsNotShared(t *testing.T) {
	d := newDropFixture(t)
	name := unique("qits_t_other")
	d.sql.create(name)
	d.retire("gone")
	retired := d.claim("gone", d.env, "db", name, resources.ServerPrivate)
	d.deployment("live", "ACTIVE", s("1"))
	d.claim("live", d.env, "db", name, resources.ServerPublic)
	d.due(retired)

	d.svc.SweepRetiredDatabases(context.Background())

	if d.sql.exists("database", name) || d.rowExists(retired) {
		t.Fatal("dropped: the live claim is on another server")
	}
}

// A role another row still uses is kept even when the database goes.
func TestASharedRoleIsKept(t *testing.T) {
	d := newDropFixture(t)
	name := unique("qits_t_role")
	d.sql.create(name)
	d.retire("gone")
	retired := d.claim("gone", d.env, "db", name, resources.ServerPrivate)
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
func (d *dropFixture) noEnvClaim(application, database, role, server string) string {
	d.t.Helper()
	id := ids.New().String()
	if _, err := d.q.InsertResource(context.Background(), store.InsertResourceParams{
		ID: id, ApplicationName: application, ResourceName: "db-" + id, ResourceType: resources.TypePostgres,
		DatabaseName: &database, RoleName: &role, Password: "pw", CreatedAt: time.Now().UTC(), Server: server,
	}); err != nil {
		d.t.Fatal(err)
	}
	return id
}

// A row with no environment claims its database on that server in every environment, as the
// provisioner holds: the database and role stay, only the retired row goes.
func TestADatabaseClaimedByARowWithNoEnvironmentIsKept(t *testing.T) {
	d := newDropFixture(t)
	name := unique("qits_t_noenv")
	d.sql.create(name)
	d.retire("java-app")
	retired := d.claim("java-app", d.env, "db", name, resources.ServerPublic)
	boot := d.noEnvClaim("boot-app", name, unique("qits_t_bootrole"), resources.ServerPublic)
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
	retired := d.claim("gone", d.env, "db", name, resources.ServerPrivate)
	d.noEnvClaim("boot-app", unique("qits_t_bootdb"), name, resources.ServerPrivate)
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
	id := d.claim("gone", d.env, "db", name, resources.ServerPrivate)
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

// AC 6: a row whose database no longer exists is deleted at its date.
func TestAStaleRowIsDeletedAtItsDate(t *testing.T) {
	d := newDropFixture(t)
	name := unique("qits_t_stale")
	d.retire("gone")
	id := d.claim("gone", d.env, "db", name, resources.ServerPublic)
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
	id := d.claim("back", d.env, "db", name, resources.ServerPrivate)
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
	id := d.claim("gone", d.env, "db", name, resources.ServerPrivate)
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
	id := d.claim("gone", d.env, "db", name, resources.ServerPrivate)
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

// AC 10: a database with no row is reported and never dropped. Kept move copies and system
// databases are not reported.
func TestADatabaseWithNoRowIsReportedNotDropped(t *testing.T) {
	d := newDropFixture(t)
	orphan := unique("qits_t_orphan")
	kept := unique("qits_t_kept")
	claimed := unique("qits_t_claimed")
	noEnv := unique("qits_t_noenvonly")
	for _, n := range []string{orphan, kept, claimed, noEnv} {
		d.sql.create(n)
	}
	d.claim("live", d.env, "db", claimed, resources.ServerPrivate)
	d.noEnvClaim("boot-app", noEnv, noEnv, resources.ServerPublic)
	d.noEnvClaim("boot-app", noEnv, noEnv, resources.ServerPrivate)
	d.stage("MOVED", func(p *store.InsertDatabaseMoveParams) { p.KeptDatabase = &kept })

	d.svc.SweepRetiredDatabases(context.Background())

	if !d.sql.exists("database", orphan) || len(d.sql.execs) != 0 {
		t.Fatal("never dropped")
	}
	for _, server := range []string{"public", "private"} {
		got := d.logs.find("has no resource row", map[string]string{"database": orphan, "server": server, "environment": "dev"})
		if len(got) != 1 || got[0].level != slog.LevelWarn {
			t.Fatalf("%s: reported %+v", server, got)
		}
	}
	if len(d.logs.find("has no resource row", map[string]string{"database": claimed, "server": "private"})) != 0 {
		t.Fatal("a claimed database is not reported on its own server")
	}
	for _, server := range []string{"public", "private"} {
		if len(d.logs.find("has no resource row", map[string]string{"database": noEnv, "server": server})) != 0 {
			t.Fatalf("%s: a database a row with no environment claims is not reported", server)
		}
	}
	for _, quiet := range []string{kept, "postgres", "template1"} {
		if len(d.logs.find("has no resource row", map[string]string{"database": quiet})) != 0 {
			t.Fatalf("%s is not reported", quiet)
		}
	}
}

// --- edges -----------------------------------------------------------------------------------------

func TestNamesThatAreNotSafeAreLeftAlone(t *testing.T) {
	d := newDropFixture(t)
	d.retire("gone")
	badDB := d.claim("gone", d.env, "db", `bad'name`, resources.ServerPrivate)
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
	id := d.claim("old-deployer", d.env, "db", own, resources.ServerPrivate)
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
}

func TestStoreFailuresStopTheSweepQuietly(t *testing.T) {
	d := newDropFixture(t)
	d.pool.Close()
	d.svc.SweepRetiredDatabases(context.Background())
	if err := d.svc.MarkRetired(context.Background(), "a", "dev"); err == nil {
		t.Fatal("mark fails on a closed pool")
	}
	if len(d.logs.find("could not clear drop dates of gone resources", nil)) != 1 {
		t.Fatalf("logged %+v", d.logs.lines)
	}
}

// --- the psql container ----------------------------------------------------------------------------

func TestContainerSQLRunsPsqlInTheServersImage(t *testing.T) {
	f := newFixture(t)
	f.privateRunning()
	c := containerSQL{s: f.svc}
	ctx := context.Background()

	if err := c.Exec(ctx, resources.ServerPrivate, f.env, []string{`DROP DATABASE IF EXISTS "qits_x";`, `DROP ROLE IF EXISTS "qits_x";`}); err != nil {
		t.Fatal(err)
	}
	runs := f.docker.verbs("run")
	if len(runs) != 1 {
		t.Fatalf("runs %v", runs)
	}
	args := strings.Join(runs[0], " ")
	for _, want := range []string{
		"--name qits-dbmove-drop-retired-", "--network qits-private", "-e PGHOST=dev-qits-oci-postgresql-private",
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

	if err := c.Exec(ctx, resources.ServerPublic, f.env, []string{"SELECT 1;"}); !errors.Is(err, errServerNotRunning) {
		t.Fatalf("not running: %v", err)
	}
	if _, err := c.Databases(ctx, resources.ServerPublic, f.env); !errors.Is(err, errServerNotRunning) {
		t.Fatalf("not running: %v", err)
	}
}

func TestContainerSQLListsDatabasesFromTheContainerOutput(t *testing.T) {
	f := newFixture(t)
	f.privateRunning()
	f.docker.logsOut = "postgres\ntemplate0\n\n qits_a \nqits_b\n"
	c := containerSQL{s: f.svc}
	names, err := c.Databases(context.Background(), resources.ServerPrivate, f.env)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(names, ",") != "postgres,template0,qits_a,qits_b" {
		t.Fatalf("names %q", names)
	}
	args := strings.Join(f.docker.verbs("run")[0], " ")
	if !strings.Contains(args, "--name qits-dbmove-list-databases-") || !strings.Contains(args, "-At -c 'SELECT datname FROM pg_database ORDER BY 1'") {
		t.Fatalf("argv %s", args)
	}
	if logs := f.docker.verbs("logs"); len(logs) != 1 || len(logs[0]) != 2 {
		t.Fatalf("logs %v", logs)
	}

	f.docker.logsFails = true
	if _, err := c.Databases(context.Background(), resources.ServerPrivate, f.env); err == nil || strings.Contains(err.Error(), "admin-pw") {
		t.Fatalf("a failed read: %v", err)
	}
	f.docker.logsFails, f.docker.logsErr = false, errors.New("docker gone")
	if _, err := c.Databases(context.Background(), resources.ServerPrivate, f.env); err == nil {
		t.Fatal("a docker error")
	}
	f.docker.logsErr, f.docker.waitOut = nil, "1"
	if _, err := c.Databases(context.Background(), resources.ServerPrivate, f.env); err == nil {
		t.Fatal("psql failed")
	}
}

// The sweep through the container path: the database listing and the drop both run as one-shot
// containers.
func TestTheSweepRunsThroughContainersByDefault(t *testing.T) {
	f := newFixture(t)
	if _, err := f.pool.Exec(context.Background(), `TRUNCATE pd_resource_drop`); err != nil {
		t.Fatal(err)
	}
	f.privateRunning()
	f.docker.logsOut = "postgres\nqits_gone\n"
	f.deployment("gone", "DECOMMISSIONED", s("1"))
	id := f.claim("gone", f.env, "db", "qits_gone", resources.ServerPrivate)
	if _, err := f.pool.Exec(context.Background(), `INSERT INTO pd_resource_drop VALUES ($1, $2, $2, 'retired')`, id, time.Now().UTC().Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}

	f.svc.SweepRetiredDatabases(context.Background())

	var names []string
	for _, r := range f.docker.verbs("run") {
		names = append(names, r[3])
	}
	if len(names) != 2 || !strings.HasPrefix(names[0], "qits-dbmove-list-databases-") || !strings.HasPrefix(names[1], "qits-dbmove-drop-retired-") {
		t.Fatalf("containers %v", names)
	}
	var n int
	_ = f.pool.QueryRow(context.Background(), `SELECT count(*) FROM pd_resource WHERE id = $1`, id).Scan(&n)
	if n != 0 {
		t.Fatal("row deleted")
	}
}
