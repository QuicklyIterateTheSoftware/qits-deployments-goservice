package resources

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

// Ported from ResourceProvisioningTest, ResourceProvisioningMonitorTest and
// ResourceProvisioningWithoutAdminPasswordTest. scriptedPg stands in for FakeResourceProvisioner.

type fixture struct {
	pool *db.Pool
	pg   *scriptedPg
	prov *Provisioner
	env  string
	t    string // unique token
	tt   *testing.T
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	pool := openPool(t)
	pg := &scriptedPg{}
	k := tok()
	return &fixture{
		pool: pool, pg: pg, env: "e" + k, t: k, tt: t,
		prov: &Provisioner{Pool: pool, Pg: pg, PlatformDomain: "wohlben.eu", AdminPassword: "admin-secret"},
	}
}

func (f *fixture) db(name string) string { return "qits_" + name + "_" + f.t }

func one(name, database string) []Resolved {
	return []Resolved{{Type: spec.ResourcePostgres, Name: name, Database: database, Role: database}}
}

func monitor(app, name string) []Resolved {
	return []Resolved{{Type: spec.ResourcePostgresMonitor, Name: name, Role: MonitorRoleFor(app)}}
}

func (f *fixture) ensure(app, renamedFrom string, declared []Resolved) ([]bindingView, error) {
	bs, err := f.prov.EnsureAll(context.Background(), app, f.env, renamedFrom, declared, nil, nil)
	out := make([]bindingView, len(bs))
	for i, b := range bs {
		out[i] = bindingView{Name: b.Name, URL: b.Values["URL"], User: b.Values["USERNAME"], Password: b.Values["PASSWORD"]}
	}
	return out, err
}

type bindingView struct{ Name, URL, User, Password string }

func TestAResourceNothingHasRecordedIsCreatedWithAFreshPasswordAndWrittenDown(t *testing.T) {
	f := newFixture(t)
	app, database := "prov-new-"+f.t, f.db("prov_new")
	bindings, err := f.ensure(app, "", one("db", database))
	if err != nil {
		t.Fatal(err)
	}
	if len(f.pg.requests) != 1 {
		t.Fatalf("requests %+v", f.pg.requests)
	}
	req := f.pg.requests[0]
	if req.Stored != nil {
		t.Fatal("the registry knew nothing, and said so")
	}
	if req.Database != database || req.Role != database || req.Env != f.env {
		t.Fatalf("request %+v", req)
	}
	if !regexp.MustCompile(`^[0-9a-f]{32}$`).MatchString(req.Fresh) {
		t.Fatalf("fresh password %q", req.Fresh)
	}
	r := row(t, f.pool, app, &f.env, "db")
	if r == nil || r.Password != req.Fresh || *r.DatabaseName != database || r.ResourceType != TypePostgres || r.LastProvisionedAt == nil || r.Server != ServerPrivate {
		t.Fatalf("row %+v", r)
	}
	want := bindingView{Name: "db", URL: JDBCURL(f.env, database), User: database, Password: req.Fresh}
	if len(bindings) != 1 || bindings[0] != want {
		t.Fatalf("bindings %+v", bindings)
	}
}

func TestARedeploymentSendsTheRecordedPasswordAndInjectsItBack(t *testing.T) {
	f := newFixture(t)
	app, database := "prov-known-"+f.t, f.db("prov_known")
	existing(t, f.pool, seed{App: app, Env: f.env, Name: "db", Database: database, Password: "an-already-working-password"})
	bindings, err := f.ensure(app, "", one("db", database))
	if err != nil {
		t.Fatal(err)
	}
	if f.pg.requests[0].Stored == nil || *f.pg.requests[0].Stored != "an-already-working-password" {
		t.Fatalf("stored %+v", f.pg.requests[0])
	}
	if bindings[0].Password != "an-already-working-password" || row(t, f.pool, app, &f.env, "db").Password != "an-already-working-password" {
		t.Fatalf("binding %+v", bindings[0])
	}
}

// qits-4313: a deploy before the drop date of a retired application's database keeps it.
func TestARedeploymentCancelsTheDropOfARetiredDatabase(t *testing.T) {
	f := newFixture(t)
	app, database := "prov-back-"+f.t, f.db("prov_back")
	id := existing(t, f.pool, seed{App: app, Env: f.env, Name: "db", Database: database, Password: "pw"})
	ctx := context.Background()
	if _, err := f.pool.Exec(ctx, `INSERT INTO pd_resource_drop (resource_id, drop_after, marked_at, reason) VALUES ($1, now(), now(), 'retired')`, id); err != nil {
		t.Fatal(err)
	}
	if _, err := f.ensure(app, "", one("db", database)); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := f.pool.QueryRow(ctx, `SELECT count(*) FROM pd_resource_drop WHERE resource_id = $1`, id).Scan(&n); err != nil || n != 0 {
		t.Fatalf("drop date cleared: %d %v", n, err)
	}
	// A hold stays: this deployment may still fail (qits-5690).
	if _, err := f.pool.Exec(ctx, `INSERT INTO pd_resource_drop (resource_id, drop_after, marked_at, reason) VALUES ($1, now(), now(), 'held')`, id); err != nil {
		t.Fatal(err)
	}
	if _, err := f.ensure(app, "", one("db", database)); err != nil {
		t.Fatal(err)
	}
	if err := f.pool.QueryRow(ctx, `SELECT count(*) FROM pd_resource_drop WHERE resource_id = $1`, id).Scan(&n); err != nil || n != 1 {
		t.Fatalf("hold kept: %d %v", n, err)
	}
	// A second deploy finds no date and clears nothing.
	if _, err := f.ensure(app, "", one("db", database)); err != nil {
		t.Fatal(err)
	}
}

func TestASelfHealKeepsTheRecordedPasswordAndAReconcileTakesTheFreshOne(t *testing.T) {
	f := newFixture(t)
	heal, database := "prov-heal-"+f.t, f.db("prov_heal")
	existing(t, f.pool, seed{App: heal, Env: f.env, Name: "db", Database: database, Password: "the-recorded-one"})
	if _, err := f.ensure(heal, "", one("db", database)); err != nil {
		t.Fatal(err)
	}
	if row(t, f.pool, heal, &f.env, "db").Password != "the-recorded-one" {
		t.Fatal("self-heal must keep the recorded password")
	}
	// ...and the reconcile: the server rotated the role because nothing knew its password.
	reconcile, database2 := "prov-reconcile-"+f.t, f.db("prov_reconcile")
	f.pg.answer = "a-rotated-one"
	bindings, err := f.ensure(reconcile, "", one("db", database2))
	if err != nil {
		t.Fatal(err)
	}
	if row(t, f.pool, reconcile, &f.env, "db").Password != "a-rotated-one" || bindings[0].Password != "a-rotated-one" {
		t.Fatal("the reconcile's rotated password is recorded and handed to the container")
	}
}

func TestARefusedProvisioningIsAFailureAndWritesNothing(t *testing.T) {
	f := newFixture(t)
	app, database := "prov-refused-"+f.t, f.db("prov_refused")
	f.pg.err = errors.New("provisioning database " + database + " failed: permission denied")
	_, err := f.ensure(app, "", one("db", database))
	mustContain(t, err, database, "permission denied")
	if row(t, f.pool, app, &f.env, "db") != nil {
		t.Fatal("nothing was written down")
	}
}

func TestAnotherApplicationsDatabaseIsRefusedRatherThanTakenOver(t *testing.T) {
	f := newFixture(t)
	database := f.db("prov_shared")
	existing(t, f.pool, seed{App: "prov-owner-" + f.t, Env: f.env, Name: "db", Database: database, Password: "theirs"})
	_, err := f.ensure("prov-intruder-"+f.t, "", one("db", database))
	mustContain(t, err, "prov-owner-"+f.t, database, "cannot share one database")
	if len(f.pg.requests) != 0 {
		t.Fatal("the seam was never even called")
	}
}

func TestAnotherApplicationsDatabaseInAnotherTierDoesNotRefuseProvisioning(t *testing.T) {
	f := newFixture(t)
	// qits-2261: each tier is its own postgres.
	tier := f.db("prov_tier_split")
	existing(t, f.pool, seed{App: "prov-elsewhere-" + f.t, Env: "other-" + f.t, Name: "db", Database: tier, Password: "theirs"})
	if _, err := f.ensure("prov-here-"+f.t, "", one("db", tier)); err != nil {
		t.Fatal(err)
	}
	if len(f.pg.requests) != 1 || f.pg.requests[0].Database != tier {
		t.Fatalf("requests %+v", f.pg.requests)
	}
}

func TestADeclaredPredecessorTransfersTheClaimAndTheCredentialWithIt(t *testing.T) {
	f := newFixture(t)
	pred, succ, database := "prov-platform-mirror-"+f.t, "prov-mirror-"+f.t, f.db("prov_renamed")
	existing(t, f.pool, seed{App: pred, Env: f.env, Name: "db", Database: database, Password: "the-predecessors-password", Server: ServerPrivate})
	bindings, err := f.ensure(succ, pred, one("db", database))
	if err != nil {
		t.Fatal(err)
	}
	if f.pg.requests[0].Stored == nil || *f.pg.requests[0].Stored != "the-predecessors-password" {
		t.Fatalf("the transferred credential is what is sent: %+v", f.pg.requests[0])
	}
	if bindings[0].Password != "the-predecessors-password" || bindings[0].URL != JDBCURL(f.env, database) {
		t.Fatalf("binding %+v", bindings[0])
	}
	r := row(t, f.pool, succ, &f.env, "db")
	if r == nil || *r.DatabaseName != database || r.Password != "the-predecessors-password" || r.Server != ServerPrivate {
		t.Fatalf("row %+v", r)
	}
	if row(t, f.pool, pred, &f.env, "db") != nil {
		t.Fatal("the predecessor no longer holds the claim")
	}
}

func TestAPredecessorNobodyDeclaredIsStillRefusedWhenAnotherIsDeclared(t *testing.T) {
	f := newFixture(t)
	database := f.db("prov_renamed_owner")
	existing(t, f.pool, seed{App: "prov-renamed-owner-" + f.t, Env: f.env, Name: "db", Database: database, Password: "theirs"})
	_, err := f.ensure("prov-renamer-"+f.t, "prov-somebody-else-"+f.t, one("db", database))
	mustContain(t, err, "prov-renamed-owner-"+f.t, "cannot share one database")
	if len(f.pg.requests) != 0 {
		t.Fatal("the seam was never even called")
	}
}

func TestATransferOntoAKeyTheSuccessorAlreadyHoldsIsRefused(t *testing.T) {
	f := newFixture(t)
	pred, succ := "prov-old-"+f.t, "prov-new-"+f.t
	own, theirs := f.db("prov_own"), f.db("prov_theirs")
	existing(t, f.pool, seed{App: succ, Env: f.env, Name: "db", Database: own, Password: "own"})
	existing(t, f.pool, seed{App: pred, Env: f.env, Name: "db", Database: theirs, Password: "pred"})
	_, err := f.ensure(succ, pred, one("db", theirs))
	// The successor's own claim names another database.
	mustContain(t, err, "the resource `db` of "+succ+" is the database `"+own+"`", "a deployment cannot change a resource's database name", "declare `postgresql:db:"+own+"` in `resources:`")
	if len(f.pg.requests) != 0 || row(t, f.pool, pred, &f.env, "db") == nil {
		t.Fatal("refused, nothing provisioned, nothing transferred")
	}
}

func TestATransferWhoseKeyIsAlreadyTakenIsRefused(t *testing.T) {
	f := newFixture(t)
	pred, succ, database := "prov-was-"+f.t, "prov-is-"+f.t, f.db("prov_twice")
	// Both rows claim the same database under the same key: two histories, not a rename.
	existing(t, f.pool, seed{App: succ, Env: f.env, Name: "db", Database: database, Password: "own"})
	existing(t, f.pool, seed{App: pred, Env: f.env, Name: "db", Database: database, Password: "pred"})
	_, err := f.ensure(succ, pred, one("db", database))
	mustContain(t, err, "cannot transfer", "claim already exists")
}

func TestARenameThatResolvesThePredecessorsResourceElsewhereIsRefused(t *testing.T) {
	f := newFixture(t)
	pred, succ := "prov-drop-old-"+f.t, "prov-drop-new-"+f.t
	old, fresh := f.db("prov_drop_old"), f.db("prov_drop_new")
	existing(t, f.pool, seed{App: pred, Env: f.env, Name: "db", Database: old, Password: "pred"})
	_, err := f.ensure(succ, pred, one("db", fresh))
	mustContain(t, err, pred, old, fresh, "a rename keeps the database name", "declare `postgresql:db:"+old+"` in `resources:`")
	if len(f.pg.requests) != 0 || row(t, f.pool, succ, &f.env, "db") != nil {
		t.Fatal("nothing was provisioned, and nothing was written down")
	}
}

func TestAPinRemovedIsNeverAnEmptyDatabaseUnderTheNewName(t *testing.T) {
	f := newFixture(t)
	app := "prov-pin-" + f.t
	pinned, convention := f.db("platform_prov_x"), f.db("prov_x")
	existing(t, f.pool, seed{App: app, Env: f.env, Name: "db", Database: pinned, Password: "the-working-password"})
	_, err := f.ensure(app, "", one("db", convention))
	mustContain(t, err, "the resource `db` of "+app+" is the database `"+pinned+"`", "cannot change a resource's database name", "declare `postgresql:db:"+pinned+"` in `resources:`")
	r := row(t, f.pool, app, &f.env, "db")
	if len(f.pg.requests) != 0 || *r.DatabaseName != pinned || r.Password != "the-working-password" {
		t.Fatalf("the claim is where it was: %+v", r)
	}
}

func TestANewClaimIsOnThePrivateServer(t *testing.T) {
	// qits-4323: every database is on the private server, whatever the exposure.
	f := newFixture(t)
	app, database := "prov-priv-"+f.t, f.db("prov_priv")
	bindings, err := f.ensure(app, "", one("db", database))
	if err != nil {
		t.Fatal(err)
	}
	if r := row(t, f.pool, app, &f.env, "db"); r.Server != ServerPrivate || bindings[0].URL != JDBCURL(f.env, database) {
		t.Fatalf("row %+v binding %+v", r, bindings[0])
	}
}

func TestDeclaringYourOwnNameAsThePredecessorChangesNothing(t *testing.T) {
	f := newFixture(t)
	app, database := "prov-selfnamed-"+f.t, f.db("prov_self")
	existing(t, f.pool, seed{App: app, Env: f.env, Name: "db", Database: database, Password: "its-own-password"})
	bindings, err := f.ensure(app, app, one("db", database))
	if err != nil {
		t.Fatal(err)
	}
	if bindings[0].Password != "its-own-password" || row(t, f.pool, app, &f.env, "db").Password != "its-own-password" {
		t.Fatal("inert rather than refused")
	}
}

func TestWithNoPredecessorDeclaredAnotherApplicationsDatabaseIsNoConcern(t *testing.T) {
	f := newFixture(t)
	existing(t, f.pool, seed{App: "prov-bystander-" + f.t, Env: f.env, Name: "db", Database: f.db("prov_bystander"), Password: "theirs"})
	app := "prov-plain-" + f.t
	if _, err := f.ensure(app, "", one("db", f.db("prov_plain"))); err != nil {
		t.Fatal(err)
	}
	if len(f.pg.requests) != 1 || row(t, f.pool, app, &f.env, "db") == nil {
		t.Fatal("provisioned as usual")
	}
}

func TestAnApplicationThatDeclaresNothingNeverTouchesTheSeam(t *testing.T) {
	f := newFixture(t)
	for _, declared := range [][]Resolved{{}, nil} {
		bindings, err := f.ensure("prov-none-"+f.t, "", declared)
		if err != nil || len(bindings) != 0 {
			t.Fatalf("%+v %v", bindings, err)
		}
	}
	if len(f.pg.requests) != 0 {
		t.Fatal("the seam was never touched")
	}
}

func TestTheFilterSelectsWhatIsProvisioned(t *testing.T) {
	f := newFixture(t)
	app := "prov-filter-" + f.t
	declared := append(one("db", f.db("prov_filter")), monitor(app, "stats")...)
	bs, err := f.prov.EnsureAll(context.Background(), app, f.env, "", declared,
		func(r Resolved) bool { return r.Type == spec.ResourcePostgresMonitor }, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(bs) != 1 || bs[0].Name != "stats" || len(f.pg.requests) != 1 || f.pg.requests[0].Kind != "monitor" {
		t.Fatalf("bindings %+v requests %+v", bs, f.pg.requests)
	}
}

func TestTheAlongsideTransferRunsOnceInTheFirstClaimsTransaction(t *testing.T) {
	f := newFixture(t)
	app := "prov-hook-" + f.t
	declared := append(one("db", f.db("prov_hook_a")), one("cache", f.db("prov_hook_b"))...)
	calls := 0
	_, err := f.prov.EnsureAll(context.Background(), app, f.env, "", declared, nil, func(tx pgx.Tx) error {
		calls++
		return nil
	})
	if err != nil || calls != 1 {
		t.Fatalf("calls %d err %v", calls, err)
	}
	// With no postgres declared it runs once at the end, in its own transaction.
	calls = 0
	if _, err := f.prov.EnsureAll(context.Background(), app, f.env, "", monitor(app, "stats"), nil, func(tx pgx.Tx) error {
		calls++
		return nil
	}); err != nil || calls != 1 {
		t.Fatalf("calls %d err %v", calls, err)
	}
	// A failing hook fails the provisioning, in either place.
	boom := errors.New("transfer refused")
	_, err = f.prov.EnsureAll(context.Background(), "prov-hook2-"+f.t, f.env, "", one("db", f.db("prov_hook_c")), nil, func(pgx.Tx) error { return boom })
	if !errors.Is(err, boom) || row(t, f.pool, "prov-hook2-"+f.t, &f.env, "db") != nil {
		t.Fatalf("expected the hook's error and no row, got %v", err)
	}
	if _, err := f.prov.EnsureAll(context.Background(), app, f.env, "", nil, nil, func(pgx.Tx) error { return boom }); !errors.Is(err, boom) {
		t.Fatalf("expected the hook's error, got %v", err)
	}
}

func TestWithoutAPgAdminTheRowStillRecordsTheFreshPassword(t *testing.T) {
	f := newFixture(t)
	f.prov.Pg = nil
	app := "prov-nopg-" + f.t
	bs, err := f.ensure(app, "", append(one("db", f.db("prov_nopg")), monitor(app, "stats")...))
	if err != nil {
		t.Fatal(err)
	}
	if bs[0].Password != row(t, f.pool, app, &f.env, "db").Password || bs[1].Password != row(t, f.pool, app, &f.env, "stats").Password {
		t.Fatal("the fresh password is recorded and handed out")
	}
}

func TestARoleThatIsAnotherApplicationsMonitorRoleIsRefusedForAPostgresClaim(t *testing.T) {
	f := newFixture(t)
	victim := f.db("prov_mon_victim")
	existing(t, f.pool, seed{App: "qits-mon-holder-" + f.t, Env: f.env, Name: "stats", Type: TypePostgresMonitor, Role: victim, Password: "x"})
	_, err := f.ensure("qits-mon-thief-"+f.t, "", one("db", victim))
	mustContain(t, err, "monitor role")
	if len(f.pg.requests) != 0 {
		t.Fatal("nothing reached postgres")
	}
}

func TestEnsureAllSurfacesDatabaseErrors(t *testing.T) {
	f := newFixture(t)
	f.prov.Pool = closedPool(t)
	app := "prov-closed-" + f.t
	for _, declared := range [][]Resolved{one("db", f.db("prov_closed")), monitor(app, "stats")} {
		if _, err := f.ensure(app, "", declared); err == nil {
			t.Fatalf("expected a database error for %+v", declared)
		}
	}
}

// --- ResourceProvisioningWithoutAdminPasswordTest ------------------------------------------------

func TestADeploymentThatDeclaresAResourceFailsNamingTheKeyNobodySet(t *testing.T) {
	f := newFixture(t)
	f.prov.AdminPassword = "  "
	app := "no-admin-" + f.t
	for _, declared := range [][]Resolved{one("db", f.db("no_admin")), monitor(app, "stats")} {
		_, err := f.ensure(app, "", declared)
		mustContain(t, err, "qits.deployments.postgres.admin-password")
	}
	if len(f.pg.requests) != 0 {
		t.Fatal("and no connection was attempted")
	}
	if bs, err := f.ensure(app, "", nil); err != nil || len(bs) != 0 {
		t.Fatalf("a deployment that declares nothing is unaffected: %v", err)
	}
	// The private postgres fails naming the key even declaring nothing.
	_, err := f.ensure(PrivatePostgresApp, "", nil)
	mustContain(t, err, "qits.deployments.postgres.admin-password")
}

// --- ResourceProvisioningMonitorTest -------------------------------------------------------------

func TestANewMonitorRoleIsAskedForWrittenDownAndInjected(t *testing.T) {
	f := newFixture(t)
	app := "qits-mon-new-" + f.t
	bindings, err := f.ensure(app, "", monitor(app, "stats"))
	if err != nil {
		t.Fatal(err)
	}
	req := f.pg.requests[0]
	role := MonitorRoleFor(app)
	if req.Kind != "monitor" || req.Role != role || req.Database != "" || req.Stored != nil {
		t.Fatalf("request %+v", req)
	}
	r := row(t, f.pool, app, &f.env, "stats")
	if r.ResourceType != TypePostgresMonitor || *r.RoleName != role || r.DatabaseName != nil || r.Password != req.Fresh || r.Server != ServerPrivate {
		t.Fatalf("row %+v", r)
	}
	want := bindingView{Name: "stats", URL: JDBCURL(f.env, "postgres"), User: role, Password: req.Fresh}
	if bindings[0] != want {
		t.Fatalf("binding %+v", bindings[0])
	}
}

func TestAMonitorRedeploymentSendsTheRecordedPassword(t *testing.T) {
	f := newFixture(t)
	app := "qits-mon-again-" + f.t
	first, err := f.ensure(app, "", monitor(app, "stats"))
	if err != nil {
		t.Fatal(err)
	}
	again, err := f.ensure(app, "", monitor(app, "stats"))
	if err != nil {
		t.Fatal(err)
	}
	if f.pg.requests[1].Stored == nil || *f.pg.requests[1].Stored != first[0].Password || again[0].Password != first[0].Password {
		t.Fatalf("requests %+v", f.pg.requests)
	}
	if again[0].URL != JDBCURL(f.env, "postgres") {
		t.Fatalf("binding %+v", again[0])
	}
}

func TestAMonitorSeamFailureFailsTheDeploymentAndWritesNoRow(t *testing.T) {
	f := newFixture(t)
	app := "qits-mon-fail-" + f.t
	f.pg.err = errors.New("provisioning monitor role " + MonitorRoleFor(app) + " failed")
	_, err := f.ensure(app, "", monitor(app, "stats"))
	mustContain(t, err, MonitorRoleFor(app))
	if row(t, f.pool, app, &f.env, "stats") != nil {
		t.Fatal("no row")
	}
}

func TestAMonitorRoleAnotherApplicationHoldsIsRefused(t *testing.T) {
	f := newFixture(t)
	app := "qits-mon-mine-" + f.t
	existing(t, f.pool, seed{App: "qits-mon-other-" + f.t, Env: f.env, Name: "stats", Type: TypePostgresMonitor, Role: MonitorRoleFor(app), Password: "x"})
	_, err := f.ensure(app, "", monitor(app, "stats"))
	mustContain(t, err, "qits-mon-other-"+f.t)
	if len(f.pg.requests) != 0 {
		t.Fatal("nothing reached postgres")
	}
}

func TestAMonitorRoleThatIsSomebodysDatabaseIsRefused(t *testing.T) {
	f := newFixture(t)
	app := "qits-mon-clash-" + f.t
	role := MonitorRoleFor(app)
	// The database owner's role is its database name; a monitor role named the same clashes.
	existing(t, f.pool, seed{App: app, Env: "other-" + f.t, Name: "db", Database: role, Role: "qits_unrelated_" + f.t, Password: "x"})
	_, err := f.ensure(app, "", monitor(app, "stats"))
	mustContain(t, err, role, "database owner role")
}

func TestAMonitorNameThatIsAlreadyAnotherResourceTypeIsRefused(t *testing.T) {
	f := newFixture(t)
	app := "qits-mon-retype-" + f.t
	existing(t, f.pool, seed{App: app, Env: f.env, Name: "stats", Database: f.db("mon_retype"), Password: "x"})
	_, err := f.ensure(app, "", monitor(app, "stats"))
	mustContain(t, err, "is postgresql, not postgresql-monitor")
}

func TestAProvisioningWhoseRowCannotBeWrittenFails(t *testing.T) {
	f := newFixture(t)
	f.pg.onEnsure = f.pool.Close
	if _, err := f.ensure("prov-unwritable-"+f.t, "", one("db", f.db("prov_unwritable"))); err == nil {
		t.Fatal("expected a database error writing the row")
	}
	g := newFixture(t)
	g.pg.onEnsure = g.pool.Close
	if _, err := g.ensure("qits-mon-unwritable", "", monitor("qits-mon-unwritable", "stats")); err == nil {
		t.Fatal("expected a database error writing the monitor row")
	}
}

// --- RefuseAbandonedPredecessorClaims ------------------------------------------------------------

func TestARenameThatStopsDeclaringThePredecessorsResourceIsRefusedNamingIt(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	pred, succ := "prov-abandon-old-"+f.t, "prov-abandon-new-"+f.t
	old := f.db("prov_abandon")
	existing(t, f.pool, seed{App: pred, Env: f.env, Name: "db", Database: old, Password: "x"})
	existing(t, f.pool, seed{App: pred, Env: f.env, Name: "stats", Type: TypePostgresMonitor, Role: "qits_abandon_monitor_" + f.t, Password: "x"})
	// Abandonment is by resource NAME: `db` has no counterpart in a spec that only declares `cache`.
	err := f.prov.RefuseAbandonedPredecessorClaims(ctx, succ, f.env, pred, one("cache", f.db("prov_cache")), true)
	mustContain(t, err, pred, old, "`db`", "declare `postgresql:db:")
	// A rename that declares no resources at all is refused too, deployed predecessor or not.
	mustContain(t, f.prov.RefuseAbandonedPredecessorClaims(ctx, succ, f.env, pred, nil, true), old)
	mustContain(t, f.prov.RefuseAbandonedPredecessorClaims(ctx, succ, f.env, pred, nil, false), old)
	// The same name and the same database is the rename's claim transfer.
	if err := f.prov.RefuseAbandonedPredecessorClaims(ctx, succ, f.env, pred, one("db", old), true); err != nil {
		t.Fatal(err)
	}
	if len(f.pg.requests) != 0 {
		t.Fatal("nothing provisioned")
	}
}

func TestARenameThatChangesADatabaseNameIsRefusedSayingTheNameMustStay(t *testing.T) {
	// qits-4310: there are no moves, so a rename keeps every database name.
	f := newFixture(t)
	ctx := context.Background()
	pred, succ := "prov-keep-old-"+f.t, "prov-keep-new-"+f.t
	old, fresh := f.db("prov_keep_old"), f.db("prov_keep_new")
	existing(t, f.pool, seed{App: pred, Env: f.env, Name: "db", Database: old, Password: "x"})
	err := f.prov.RefuseAbandonedPredecessorClaims(ctx, succ, f.env, pred, one("db", fresh), true)
	mustContain(t, err, "the predecessor `"+pred+"` holds the database `"+old+"` as its resource `db`",
		"this spec resolves `db` to `"+fresh+"`", "a rename keeps the database name", "declare `postgresql:db:"+old+"` in `resources:`")
	// A predecessor that is no longer deployed is refused the same way while the successor holds
	// no claim of its own for the resource...
	mustContain(t, f.prov.RefuseAbandonedPredecessorClaims(ctx, succ, f.env, pred, one("db", fresh), false), "a rename keeps the database name")
	// ...and a successor that already runs on its own claim is a rename completed earlier.
	existing(t, f.pool, seed{App: succ, Env: f.env, Name: "db", Database: fresh, Password: "own"})
	if err := f.prov.RefuseAbandonedPredecessorClaims(ctx, succ, f.env, pred, one("db", fresh), false); err != nil {
		t.Fatal(err)
	}
	// While the predecessor is deployed it is refused even then: its retirement would leave the
	// database behind.
	mustContain(t, f.prov.RefuseAbandonedPredecessorClaims(ctx, succ, f.env, pred, one("db", fresh), true), "a rename keeps the database name")
}

func TestAPredecessorsDatabaseInAnotherTierDoesNotRefuseThisOne(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	pred := "prov-tier-old-" + f.t
	existing(t, f.pool, seed{App: pred, Env: "other-" + f.t, Name: "db", Database: f.db("prov_tier_old"), Password: "x"})
	if err := f.prov.RefuseAbandonedPredecessorClaims(ctx, "prov-tier-new-"+f.t, f.env, pred, nil, true); err != nil {
		t.Fatal(err)
	}
	// Nothing to check without a predecessor, a tier, or with one's own name.
	for _, c := range [][3]string{{"app", f.env, ""}, {"app", "", pred}, {pred, f.env, pred}} {
		if err := f.prov.RefuseAbandonedPredecessorClaims(ctx, c[0], c[1], c[2], nil, true); err != nil {
			t.Fatalf("%v: %v", c, err)
		}
	}
	f.prov.Pool = closedPool(t)
	if err := f.prov.RefuseAbandonedPredecessorClaims(ctx, "x", f.env, pred, nil, true); err == nil {
		t.Fatal("expected a database error")
	}
}

// What a refusal says to write has to be taken by the parser (qits-5906). A database that was made by hand can have
// a name that no deployments.yml takes.
func TestARefusalSuggestsOnlyADatabaseNameThatIsTaken(t *testing.T) {
	f := newFixture(t)
	app, pred, succ := "prov-hand-"+f.t, "prov-hand-old-"+f.t, "prov-hand-new-"+f.t
	for _, name := range []string{f.db("prov_hand"), "nodes_control_" + strings.ReplaceAll(f.t, "-", "_")} {
		if _, err := f.pool.Exec(t.Context(), "DELETE FROM pd_resource WHERE application_name IN ($1, $2)", app, pred); err != nil {
			t.Fatal(err)
		}
		existing(t, f.pool, seed{App: app, Env: f.env, Name: "db", Database: name, Password: "x"})
		_, own := f.ensure(app, "", one("db", f.db("prov_other")))
		if _, err := f.pool.Exec(t.Context(), "DELETE FROM pd_resource WHERE application_name = $1", app); err != nil {
			t.Fatal(err)
		}
		existing(t, f.pool, seed{App: pred, Env: f.env, Name: "db", Database: name, Password: "x"})
		for said, err := range map[string]error{
			"own":        own,
			"renamed":    f.prov.RefuseAbandonedPredecessorClaims(t.Context(), succ, f.env, pred, one("db", f.db("prov_other")), true),
			"undeclared": f.prov.RefuseAbandonedPredecessorClaims(t.Context(), succ, f.env, pred, nil, true),
		} {
			if err == nil {
				t.Fatalf("%s: not refused", said)
			}
			_, line, suggests := strings.Cut(err.Error(), "declare `")
			line, _, _ = strings.Cut(line, "`")
			if !strings.HasPrefix(name, "qits_") {
				if suggests {
					t.Errorf("%s: it suggests %q", said, line)
				}
				mustContain(t, err, "No deployments.yml can name `"+name+"`")
				continue
			}
			if s, err := spec.Parse("resources: "+line+"\n", "test"); err != nil || s.Resources[0].Database != name {
				t.Errorf("%s: it suggests %q: %v", said, line, err)
			}
		}
	}
}
