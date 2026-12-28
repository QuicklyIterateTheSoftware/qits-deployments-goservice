package publicclaims

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/ids"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

// fixture is a migrated database emptied of everything the claim table reads.
type fixture struct {
	t    *testing.T
	ctx  context.Context
	pool *db.Pool
	q    *store.Queries
	svc  *Service
}

var migrateOnce sync.Once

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
	return pool
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	ctx := context.Background()
	pool := openPool(t)
	t.Cleanup(pool.Close)
	var migErr error
	migrateOnce.Do(func() { _, migErr = db.Migrate(ctx, pool, migrations.FS, db.MigrateOptions{}) })
	if migErr != nil {
		t.Fatal(migErr)
	}
	if _, err := pool.Exec(ctx, `TRUNCATE pd_deployment, pd_public_declaration, pd_public_claim_table,
		pd_publish_owner, pd_environment CASCADE`); err != nil {
		t.Fatal(err)
	}
	return &fixture{t: t, ctx: ctx, pool: pool, q: store.New(pool), svc: &Service{Pool: pool}}
}

func (f *fixture) env(name string) string {
	f.t.Helper()
	id := ids.New().String()
	if _, err := f.q.InsertEnvironment(f.ctx, store.InsertEnvironmentParams{
		ID: id, Name: name, Network: "qits-env-" + name, CreatedAt: time.Now().UTC(),
	}); err != nil {
		f.t.Fatal(err)
	}
	return id
}

// deploy inserts a deployment row; rows get their seq in insertion order.
func (f *fixture) deploy(app, version, envID, status string) {
	f.t.Helper()
	var envPtr, verPtr *string
	if envID != "" {
		envPtr = &envID
	}
	if version != "" {
		verPtr = &version
	}
	if _, err := f.q.InsertDeployment(f.ctx, store.InsertDeploymentParams{
		ID: ids.New().String(), ApplicationName: app, EnvironmentID: envPtr, Status: status,
		CreatedAt: time.Now().UTC(), Version: verPtr,
	}); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) declareRaw(app, version, claimsJSON string, refused *string) {
	f.t.Helper()
	var claims []byte
	if claimsJSON != "" {
		claims = []byte(claimsJSON)
	}
	if err := f.q.UpsertPublicDeclaration(f.ctx, store.UpsertPublicDeclarationParams{
		ID: app + "@" + version, ApplicationName: app, Version: version, Claims: claims, Refused: refused,
		ReadAt: time.Now().UTC(),
	}); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) declare(app, version string, claims ...DeclaredClaim) {
	f.t.Helper()
	f.declareRaw(app, version, string(encodeStoredClaims(claims)), nil)
}

func (f *fixture) current() ClaimTableDTO {
	f.t.Helper()
	table, err := f.svc.Current(f.ctx)
	if err != nil {
		f.t.Fatal(err)
	}
	return table
}

func granted(table ClaimTableDTO) []string {
	out := []string{}
	for _, c := range table.Claims {
		out = append(out, c.Principal+" "+c.Prefix)
	}
	return out
}

func strPtr(s string) *string { return &s }

// --- PublicClaimTablesTest (qits-3262 conflict rules) ----------------------------------------

func TestAnOverlappingNewcomerIsRefusedWholeAndTheOlderHolderKeepsItsPrefix(t *testing.T) {
	f := newFixture(t)
	dev := f.env("dev")
	f.declareRaw("a", "1", `["/a"]`, nil)
	f.declareRaw("b", "1", `["/a/b", "/b"]`, nil)
	f.deploy("a", "1", dev, "ACTIVE")
	f.deploy("b", "1", dev, "ACTIVE")

	table := f.current()
	if got := granted(table); !reflect.DeepEqual(got, []string{"application:a /a"}) {
		t.Fatalf("granted %v", got)
	}
	if len(table.Refused) != 1 || table.Refused[0].Reason != "`/a/b` overlaps `/a` held by application:a" {
		t.Fatalf("refused %+v", table.Refused)
	}
}

func TestTheHolderInTheStoredTableWinsOverAnOlderDeployment(t *testing.T) {
	f := newFixture(t)
	dev := f.env("dev")
	f.declareRaw("a", "1", `["/x"]`, nil)
	f.declareRaw("b", "1", `["/x"]`, nil)
	f.deploy("a", "1", dev, "ACTIVE")
	f.deploy("b", "1", dev, "ACTIVE")
	stored, _ := json.Marshal(ClaimTableDTO{Version: 5, Claims: []GrantedClaim{{
		Principal: "application:b", Application: strPtr("b"), Environment: strPtr("dev"),
		DeployedVersion: strPtr("1"), Prefix: "/x",
	}}, Refused: []RefusedClaim{}})
	if err := f.q.UpsertPublicClaimTable(f.ctx, store.UpsertPublicClaimTableParams{
		Version: 5, ContentHash: "stale", Body: stored, BuiltAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	table := f.current()
	if got := granted(table); !reflect.DeepEqual(got, []string{"application:b /x"}) {
		t.Fatalf("granted %v", got)
	}
	if len(table.Refused) != 1 || table.Refused[0].Principal != "application:a" {
		t.Fatalf("refused %+v", table.Refused)
	}
	if table.Version <= 5 {
		t.Fatalf("a changed table must get a newer version than 5, got %d", table.Version)
	}
}

func TestADeployingVersionAddsItsNewPrefixToTheActiveOnes(t *testing.T) {
	f := newFixture(t)
	dev := f.env("dev")
	f.declareRaw("a", "1", `["/a"]`, nil)
	f.declareRaw("a", "2", `["/a", "/a2"]`, nil)
	f.deploy("a", "1", dev, "ACTIVE")
	f.deploy("a", "2", dev, "STARTING")

	table := f.current()
	if got := granted(table); !reflect.DeepEqual(got, []string{"application:a /a", "application:a /a2"}) {
		t.Fatalf("granted %v", got)
	}
	if *table.Claims[0].DeployedVersion != "1" || *table.Claims[0].Environment != "dev" {
		t.Fatalf("first claim %+v", table.Claims[0])
	}
	if len(table.Refused) != 0 {
		t.Fatalf("refused %+v", table.Refused)
	}
}

func TestARefusedFileIsListedAndGrantsNothing(t *testing.T) {
	f := newFixture(t)
	dev := f.env("dev")
	f.declareRaw("a", "1", "", strPtr("line 3: `/q` is reserved for qits-public"))
	f.deploy("a", "1", dev, "ACTIVE")

	table := f.current()
	if len(table.Claims) != 0 {
		t.Fatalf("claims %+v", table.Claims)
	}
	if len(table.Refused) != 1 || table.Refused[0].Reason != "line 3: `/q` is reserved for qits-public" ||
		*table.Refused[0].DeployedVersion != "1" || *table.Refused[0].Application != "a" {
		t.Fatalf("refused %+v", table.Refused)
	}
}

func TestRowsWithoutAVersionAKnownEnvironmentOrADeclarationGrantNothing(t *testing.T) {
	f := newFixture(t)
	dev := f.env("dev")
	f.declareRaw("a", "1", `["/a"]`, nil)
	f.declareRaw("empty", "1", `[]`, nil)
	f.deploy("a", "", dev, "ACTIVE")                 // no version
	f.deploy("a", "1", "", "ACTIVE")                 // no environment
	f.deploy("a", "1", ids.New().String(), "ACTIVE") // an environment that is gone
	f.deploy("undeclared", "1", dev, "ACTIVE")       // no declaration recorded
	f.deploy("empty", "1", dev, "ACTIVE")            // declares nothing
	f.deploy("a", "1", dev, "FAILED")                // not active or deploying

	table := f.current()
	if len(table.Claims) != 0 || len(table.Refused) != 0 {
		t.Fatalf("table %+v", table)
	}
}

func TestTheOldestRowOfAVersionInAnEnvironmentSpeaksForIt(t *testing.T) {
	f := newFixture(t)
	dev := f.env("dev")
	prod := f.env("prod")
	f.declareRaw("a", "1", `["/a"]`, nil)
	f.declareRaw("b", "1", `["/a"]`, nil)
	f.deploy("a", "1", dev, "ACTIVE")
	f.deploy("b", "1", dev, "ACTIVE")
	f.deploy("a", "1", dev, "QUEUED") // a younger row of the same version: no second claim
	f.deploy("b", "1", prod, "ACTIVE")

	table := f.current()
	want := []string{"application:a /a", "application:b /a"}
	if got := granted(table); !reflect.DeepEqual(got, want) {
		t.Fatalf("granted %v", got)
	}
	if *table.Claims[0].Environment != "dev" || *table.Claims[1].Environment != "prod" {
		t.Fatalf("claims %+v", table.Claims)
	}
	if len(table.Refused) != 1 || *table.Refused[0].Environment != "dev" {
		t.Fatalf("refused %+v", table.Refused)
	}

	devOnly := ForEnvironment(table, "dev")
	if devOnly.Version != table.Version || len(devOnly.Claims) != 1 || len(devOnly.Refused) != 1 {
		t.Fatalf("ForEnvironment(dev) %+v", devOnly)
	}
	prodOnly := ForEnvironment(table, "prod")
	if len(prodOnly.Claims) != 1 || len(prodOnly.Refused) != 0 || *prodOnly.Claims[0].Application != "b" {
		t.Fatalf("ForEnvironment(prod) %+v", prodOnly)
	}
	if none := ForEnvironment(table, "nowhere"); none.Claims == nil || none.Refused == nil || len(none.Claims) != 0 {
		t.Fatalf("ForEnvironment(nowhere) must hold empty, non-nil lists: %+v", none)
	}
}

func TestAnUnchangedTableKeepsItsVersionAndAChangedOneMovesOn(t *testing.T) {
	f := newFixture(t)
	dev := f.env("dev")
	empty := f.current()
	if empty.Version < 1 || len(empty.Claims) != 0 {
		t.Fatalf("empty table %+v", empty)
	}
	again := f.current()
	if again.Version != empty.Version {
		t.Fatalf("an unchanged table moved from %d to %d", empty.Version, again.Version)
	}

	f.declareRaw("a", "1", `["/a"]`, nil)
	f.deploy("a", "1", dev, "ACTIVE")
	changed := f.current()
	if changed.Version <= empty.Version {
		t.Fatalf("a changed table kept version %d (was %d)", changed.Version, empty.Version)
	}
	stored, err := f.q.GetPublicClaimTable(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Version != changed.Version || stored.ContentHash != ContentHash(changed.Claims, changed.Refused) {
		t.Fatalf("stored %d/%s, served %d/%s", stored.Version, stored.ContentHash, changed.Version, ContentHash(changed.Claims, changed.Refused))
	}
}

// PublicClaimTablesTest.theTableIsWrittenInTheFormQitsPublicParses
func TestTheTableIsWrittenInTheFormQitsPublicParses(t *testing.T) {
	f := newFixture(t)
	dev := f.env("dev")
	f.declare("qits-onboarding-service", "2026.1210.101500",
		DeclaredClaim{Prefix: "/onboarding/api/redeem", Cookies: []string{"state", "sid"}},
		DeclaredClaim{Prefix: "/onboarding/api/ping"})
	f.deploy("qits-onboarding-service", "2026.1210.101500", dev, "ACTIVE")

	table := ForEnvironment(f.current(), "dev")
	table.Version = 12
	body, err := json.Marshal(table)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"version":12,"claims":[` +
		`{"principal":"application:qits-onboarding-service",` +
		`"application":"qits-onboarding-service","environment":"dev",` +
		`"deployedVersion":"2026.1210.101500","prefix":"/onboarding/api/ping"},` +
		`{"principal":"application:qits-onboarding-service",` +
		`"application":"qits-onboarding-service","environment":"dev",` +
		`"deployedVersion":"2026.1210.101500","prefix":"/onboarding/api/redeem",` +
		`"cookies":["state","sid"]}` +
		`],"refused":[]}`
	if string(body) != want {
		t.Fatalf("body\n%s\nwant\n%s", body, want)
	}
}

// PublicClaimTablesTest.aTableWithoutCookiesKeepsItsBytesAndDigest; also without a key access
// and an issuer (qits-5197).
func TestATableWithoutCookiesKeepsItsBytesAndHash(t *testing.T) {
	claims := `[{"principal":"application:qits-docs","application":"qits-docs","environment":"dev",` +
		`"deployedVersion":"2026.1208.1","prefix":"/docs"}]`
	before := `{"version":7,"claims":` + claims + `,"refused":[]}`
	table := ClaimTableDTO{Version: 7, Claims: []GrantedClaim{{
		Principal: "application:qits-docs", Application: strPtr("qits-docs"), Environment: strPtr("dev"),
		DeployedVersion: strPtr("2026.1208.1"), Prefix: "/docs",
	}}, Refused: []RefusedClaim{}, Issuers: []string{}}
	body, _ := json.Marshal(table)
	if string(body) != before {
		t.Fatalf("body %s", body)
	}
	sum := sha256.Sum256([]byte(`{"claims":` + claims + `,"refused":[]}`))
	if got := ContentHash(table.Claims, table.Refused); got != hex.EncodeToString(sum[:]) {
		t.Fatalf("hash %s", got)
	}
}

func TestTheDigestCoversWhatQitsPublicDecidesByAndNothingElse(t *testing.T) {
	table := func() ClaimTableDTO {
		return ClaimTableDTO{Version: 7, Claims: []GrantedClaim{{
			Principal: "application:a", Application: strPtr("a"), Environment: strPtr("dev"),
			DeployedVersion: strPtr("1"), Prefix: "/a", Cookies: []string{"x", "y"},
		}}, Refused: []RefusedClaim{}}
	}
	base := Digest(table())
	for name, c := range map[string]struct {
		change func(*ClaimTableDTO)
		moves  bool
	}{
		"the version":           {func(d *ClaimTableDTO) { d.Version = 8 }, false},
		"a deployed version":    {func(d *ClaimTableDTO) { d.Claims[0].DeployedVersion = strPtr("2") }, false},
		"a refusal":             {func(d *ClaimTableDTO) { d.Refused = []RefusedClaim{{Principal: "application:b", Reason: "bad"}} }, false},
		"the order of cookies":  {func(d *ClaimTableDTO) { d.Claims[0].Cookies = []string{"y", "x"} }, false},
		"a prefix":              {func(d *ClaimTableDTO) { d.Claims[0].Prefix = "/b" }, true},
		"a renamed application": {func(d *ClaimTableDTO) { d.Claims[0].Principal = "application:b" }, true},
		"a cookie":              {func(d *ClaimTableDTO) { d.Claims[0].Cookies = []string{"x", "z"} }, true},
		"a removed claim":       {func(d *ClaimTableDTO) { d.Claims = nil }, true},
		"an open access":        {func(d *ClaimTableDTO) { d.Claims[0].Access = AccessOpen }, false},
		"no issuers":            {func(d *ClaimTableDTO) { d.Issuers = []string{} }, false},
		"a key access":          {func(d *ClaimTableDTO) { d.Claims[0].Access = AccessKey }, true},
		"an issuer":             {func(d *ClaimTableDTO) { d.Issuers = []string{"application:a"} }, true},
	} {
		d := table()
		c.change(&d)
		if (Digest(d) != base) != c.moves {
			t.Errorf("%s: digest moved=%v, want %v", name, !c.moves, c.moves)
		}
	}
}

// PublicClaimTablesTest.aStoredDeclarationFromBeforeCookiesStillReads
func TestAStoredDeclarationFromBeforeCookiesStillReads(t *testing.T) {
	if got := decodeStoredClaims([]byte(`["/a", "/b"]`)); !reflect.DeepEqual(got, []DeclaredClaim{{Prefix: "/a"}, {Prefix: "/b"}}) {
		t.Fatalf("decoded %+v", got)
	}
	stored := string(encodeStoredClaims([]DeclaredClaim{{Prefix: "/a"}, {Prefix: "/b", Cookies: []string{"x"}}}))
	if stored != `["/a",{"prefix":"/b","cookies":["x"]}]` {
		t.Fatalf("stored form %s", stored)
	}
	if got := decodeStoredClaims([]byte(stored)); !reflect.DeepEqual(got, []DeclaredClaim{{Prefix: "/a"}, {Prefix: "/b", Cookies: []string{"x"}}}) {
		t.Fatalf("round trip %+v", got)
	}
	if string(encodeStoredClaims(nil)) != "[]" {
		t.Fatal("no claims must store as []")
	}
	// Unreadable input decodes to nothing; items without a prefix are dropped.
	if decodeStoredClaims(nil) != nil || decodeStoredClaims([]byte(`{"x":1}`)) != nil {
		t.Fatal("unreadable stored claims decoded to something")
	}
	if got := decodeStoredClaims([]byte(`[{"cookies":["x"]}, 3, "/c"]`)); !reflect.DeepEqual(got, []DeclaredClaim{{Prefix: "/c"}}) {
		t.Fatalf("decoded %+v", got)
	}
}

// --- cookies (qits-3523) ---------------------------------------------------------------------

// PublicClaimTablesTest.anApplicationMayDeclareFourCookieNamesOverAllItsPrefixesAndNoMore
func TestAnApplicationMayDeclareFourCookieNamesOverAllItsPrefixesAndNoMore(t *testing.T) {
	f := newFixture(t)
	dev := f.env("dev")
	f.declare("a", "1", DeclaredClaim{Prefix: "/a", Cookies: []string{"c1", "c2"}},
		DeclaredClaim{Prefix: "/a2", Cookies: []string{"c3", "c4"}})
	f.deploy("a", "1", dev, "ACTIVE")
	if table := f.current(); len(table.Refused) != 0 || len(table.Claims) != 2 {
		t.Fatalf("four names refused: %+v", table)
	}

	f2 := newFixture(t)
	dev = f2.env("dev")
	f2.declare("b", "1", DeclaredClaim{Prefix: "/b", Cookies: []string{"c1", "c2", "c3"}},
		DeclaredClaim{Prefix: "/b2", Cookies: []string{"c4", "c5"}})
	f2.deploy("b", "1", dev, "ACTIVE")
	table := f2.current()
	if len(table.Claims) != 0 {
		t.Fatalf("claims %+v", table.Claims)
	}
	want := "public cookies over the limit: application:b would declare 5 cookie names, at most 4 per application"
	if len(table.Refused) != 1 || table.Refused[0].Reason != want {
		t.Fatalf("refused %+v", table.Refused)
	}
}

// PublicClaimTablesTest.theTableHoldsThirtyOneCookieNamesAndNoMore
func TestTheTableHoldsThirtyOneCookieNamesAndNoMore(t *testing.T) {
	f := newFixture(t)
	dev := f.env("dev")
	for i := 0; i < 7; i++ {
		app := fmt.Sprintf("app%d", i)
		f.declare(app, "1", DeclaredClaim{Prefix: "/" + app, Cookies: []string{"c1", "c2", "c3", "c4"}})
		f.deploy(app, "1", dev, "ACTIVE")
	}
	f.declare("z", "1", DeclaredClaim{Prefix: "/z", Cookies: []string{"c1", "c2", "c3"}}) // 7*4+3 = 31
	f.deploy("z", "1", dev, "ACTIVE")
	full := f.current()
	total := 0
	for _, c := range full.Claims {
		total += len(c.Cookies)
	}
	if len(full.Refused) != 0 || total != 31 {
		t.Fatalf("31 names: refused %+v, total %d", full.Refused, total)
	}

	f.declare("y", "1", DeclaredClaim{Prefix: "/y", Cookies: []string{"c1"}})
	f.deploy("y", "1", dev, "ACTIVE")
	over := f.current()
	if len(over.Refused) != 1 || over.Refused[0].Principal != "application:y" {
		t.Fatalf("refused %+v", over.Refused)
	}
	reason := over.Refused[0].Reason
	for _, part := range []string{
		"the table would declare 32 cookie names, at most 31 in all",
		"application:app0 (4)", "application:y (1)", "application:z (3)",
	} {
		if !strings.Contains(reason, part) {
			t.Errorf("reason %q lacks %q", reason, part)
		}
	}
}

// PublicClaimTablesTest.twoVersionsOnOnePrefixShareItWithTheUnionOfTheirNames
func TestTwoVersionsOnOnePrefixShareItWithTheUnionOfTheirNames(t *testing.T) {
	f := newFixture(t)
	dev := f.env("dev")
	f.declare("a", "1", DeclaredClaim{Prefix: "/a", Cookies: []string{"old"}})
	f.declare("a", "2", DeclaredClaim{Prefix: "/a", Cookies: []string{"old", "new"}})
	f.deploy("a", "1", dev, "ACTIVE")
	f.deploy("a", "2", dev, "STARTING")

	table := f.current()
	if len(table.Claims) != 1 || !reflect.DeepEqual(table.Claims[0].Cookies, []string{"old", "new"}) ||
		*table.Claims[0].DeployedVersion != "1" {
		t.Fatalf("claims %+v", table.Claims)
	}
}

// PublicClaimTablesTest.aDeploymentIsRefusedOnlyForAPassedLimitItAdds
func TestADeploymentIsRefusedOnlyForAPassedLimitItAdds(t *testing.T) {
	f := newFixture(t)
	dev := f.env("dev")
	other := f.env("other")
	f.declare("a", "1", DeclaredClaim{Prefix: "/a", Cookies: []string{"c1", "c2"}})
	f.declare("a", "2", DeclaredClaim{Prefix: "/a2", Cookies: []string{"c3", "c4", "c5", "c6"}})
	f.deploy("a", "1", dev, "ACTIVE")
	f.deploy("a", "1", other, "ACTIVE") // untouched: another environment keeps its row

	// Moving every name to a new prefix: 4 once version 1 is gone, so it deploys.
	if got := f.svc.CookieRefusal(f.ctx, "a", "2", []string{dev}); got != "" {
		t.Fatalf("a@2 refused: %s", got)
	}

	f.declare("a", "3", DeclaredClaim{Prefix: "/a3", Cookies: []string{"c1", "c2", "c3", "c4", "c5"}})
	got := f.svc.CookieRefusal(f.ctx, "a", "3", []string{dev})
	if !strings.HasPrefix(got, "public cookies over the limit: application:a would declare 5") {
		t.Fatalf("refusal %q", got)
	}
	if !strings.HasSuffix(got, "(in dev, if a@3 deploys)") {
		t.Fatalf("refusal %q", got)
	}

	// A refusal that is not about cookies does not refuse the deployment.
	f.declareRaw("a", "4", "", strPtr("line 3: bad"))
	if got := f.svc.CookieRefusal(f.ctx, "a", "4", []string{dev}); got != "" {
		t.Fatalf("a non-cookie refusal refused the deployment: %s", got)
	}
}

func TestCookieRefusalReadsTheStoredTableForItsHolders(t *testing.T) {
	f := newFixture(t)
	dev := f.env("dev")
	f.declare("a", "1", DeclaredClaim{Prefix: "/a", Cookies: []string{"c1"}})
	f.deploy("a", "1", dev, "ACTIVE")
	f.current() // stores a table whose holder is a@1
	if got := f.svc.CookieRefusal(f.ctx, "b", "1", []string{dev}); got != "" {
		t.Fatalf("an undeclared version refused: %s", got)
	}
}

// --- rows stored by an older parser (qits-3523, review 11) ------------------------------------

func TestAStoredRowWithAReservedPrefixIsRefusedWholeAndNeverReachesTheTable(t *testing.T) {
	f := newFixture(t)
	dev := f.env("dev")
	f.declareRaw("qits-x", "1", `["/auth/callback", "/x"]`, nil)
	f.deploy("qits-x", "1", dev, "ACTIVE")
	table := f.current()
	if len(table.Claims) != 0 || len(table.Refused) != 1 {
		t.Fatalf("table %+v", table)
	}
	reason := table.Refused[0].Reason
	if !strings.HasPrefix(reason, "stored public.yml no longer passes: ") || !strings.Contains(reason, `"/auth/callback"`) ||
		!strings.Contains(reason, `"/auth"`) {
		t.Fatalf("reason %q", reason)
	}
}

func TestAStoredRowWithACookieNameQitsPublicRefusesIsRefusedWhole(t *testing.T) {
	for _, name := range []string{"qits-sid", "QITS_SID", "__Host-x", "a.b"} {
		f := newFixture(t)
		dev := f.env("dev")
		f.declareRaw("a", "1", `["/b", {"prefix":"/a","cookies":["`+name+`"]}]`, nil)
		f.deploy("a", "1", dev, "ACTIVE")
		table := f.current()
		if len(table.Claims) != 0 || len(table.Refused) != 1 || !strings.Contains(table.Refused[0].Reason, `"`+name+`"`) {
			t.Fatalf("%s: table %+v", name, table)
		}
	}
}

func TestAStoredRowWithABrokenPrefixOrANameTwiceIsRefusedWhole(t *testing.T) {
	f := newFixture(t)
	dev := f.env("dev")
	f.declareRaw("a", "1", `["/A"]`, nil)
	f.declareRaw("b", "1", `[{"prefix":"/b","cookies":["s","s"]}]`, nil)
	f.deploy("a", "1", dev, "ACTIVE")
	f.deploy("b", "1", dev, "ACTIVE")
	table := f.current()
	if len(table.Claims) != 0 || len(table.Refused) != 2 {
		t.Fatalf("table %+v", table)
	}
	if table.Refused[0].Principal != "application:a" || table.Refused[1].Principal != "application:b" {
		t.Fatalf("refused are sorted by principal: %+v", table.Refused)
	}
}

func TestCheckCookieLimits(t *testing.T) {
	if msg := checkCookieLimits([]GrantedClaim{
		{Principal: "application:foo", Prefix: "/a", Cookies: []string{"c1", "c2", "c3", "c4", "c5"}},
	}, "application:foo"); msg == "" {
		t.Fatal("expected per-app cookie limit error")
	}
	// Another principal's five names are not this one's to answer for (the table checks each
	// newcomer as it arrives).
	if msg := checkCookieLimits([]GrantedClaim{
		{Principal: "application:other", Prefix: "/o", Cookies: []string{"c1", "c2", "c3", "c4", "c5"}},
		{Principal: "application:foo", Prefix: "/a"},
	}, "application:foo"); msg != "" {
		t.Fatalf("unexpected: %s", msg)
	}
}

// --- PdPublicClaimApiTest, the store side: Record ---------------------------------------------

type staticTokens string

func (s staticTokens) Token(context.Context) (string, error) { return string(s), nil }

type blobServer struct {
	mu    sync.Mutex
	paths []string
	reply func(path string) (int, string)
}

func (b *blobServer) start(t *testing.T) *peers.GitHostClient {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b.mu.Lock()
		b.paths = append(b.paths, r.URL.EscapedPath())
		b.mu.Unlock()
		code, body := b.reply(r.URL.Path)
		w.WriteHeader(code)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return &peers.GitHostClient{BaseURL: srv.URL, Tokens: staticTokens("t"), HTTP: srv.Client()}
}

func (f *fixture) declaration(id string) store.PdPublicDeclaration {
	f.t.Helper()
	d, err := f.q.GetPublicDeclaration(f.ctx, id)
	if err != nil {
		f.t.Fatalf("declaration %s: %v", id, err)
	}
	return d
}

func TestRecordStoresWhatTheFileDeclaresAndAnActiveReleaseClaimsIt(t *testing.T) {
	f := newFixture(t)
	dev := f.env("public-x")
	bs := &blobServer{reply: func(string) (int, string) {
		return 200, "version: 1\nclaims:\n  - prefix: /pub/x\n  - prefix: /c/x\n    cookies: [state, sid]\n"
	}}
	f.svc.GitHost = bs.start(t)
	f.svc.Record(f.ctx, peers.RepositoryRef{RepoID: "repo-1"}, "public-app", "2026.1210.101500", "")

	if want := "/git/repo-1/blob/refs%2Ftags%2F2026.1210.101500/.config/qits/public.yml"; len(bs.paths) != 1 || bs.paths[0] != want {
		t.Fatalf("requested %v, want %s", bs.paths, want)
	}
	d := f.declaration("public-app@2026.1210.101500")
	if d.Refused != nil || d.ApplicationName != "public-app" || d.Version != "2026.1210.101500" {
		t.Fatalf("declaration %+v", d)
	}
	if got := decodeStoredClaims(d.Claims); !reflect.DeepEqual(got, []DeclaredClaim{
		{Prefix: "/pub/x"}, {Prefix: "/c/x", Cookies: []string{"state", "sid"}},
	}) {
		t.Fatalf("stored %+v", got)
	}

	f.deploy("public-app", "2026.1210.101500", dev, "ACTIVE")
	table := f.current()
	if len(table.Claims) != 2 || *table.Claims[1].Environment != "public-x" ||
		table.Claims[1].Principal != "application:public-app" || table.Claims[1].Prefix != "/pub/x" ||
		!reflect.DeepEqual(table.Claims[0].Cookies, []string{"state", "sid"}) {
		t.Fatalf("table %+v", table)
	}
}

func TestRecordReadsTheVariantFileByProjectAndName(t *testing.T) {
	f := newFixture(t)
	bs := &blobServer{reply: func(string) (int, string) { return 200, "version: 1\nclaims: []\n" }}
	f.svc.GitHost = bs.start(t)
	f.svc.Record(f.ctx, peers.RepositoryRef{RepoID: "r", ProjectID: "p", RepoName: "n"}, "app", "1", "beta")
	if want := "/git/p/n/blob/refs%2Ftags%2F1/.config/qits/public.beta.yml"; len(bs.paths) != 1 || bs.paths[0] != want {
		t.Fatalf("requested %v", bs.paths)
	}
	if d := f.declaration("app@1"); string(d.Claims) != "[]" || d.Refused != nil {
		t.Fatalf("declaration %+v", d)
	}
}

func TestRecordStoresNoClaimsForAReleaseWithoutTheFile(t *testing.T) {
	f := newFixture(t)
	f.svc.GitHost = (&blobServer{reply: func(string) (int, string) { return 404, "" }}).start(t)
	f.svc.Record(f.ctx, peers.RepositoryRef{RepoID: "r"}, "app", "1", "")
	if d := f.declaration("app@1"); string(d.Claims) != "[]" || d.Refused != nil {
		t.Fatalf("declaration %+v", d)
	}
}

// PdPublicClaimApiTest.aMalformedFileStillDeploysAndIsListedRefused
func TestRecordRefusesAMalformedFileAndTheTableListsIt(t *testing.T) {
	f := newFixture(t)
	dev := f.env("public-bad")
	f.svc.GitHost = (&blobServer{reply: func(string) (int, string) {
		return 200, "version: 1\nclaims:\n  - prefix: /q\n"
	}}).start(t)
	f.svc.Record(f.ctx, peers.RepositoryRef{RepoID: "r"}, "public-bad", "2026.1210.101501", "")
	d := f.declaration("public-bad@2026.1210.101501")
	if d.Refused == nil || d.Claims != nil ||
		!strings.HasPrefix(*d.Refused, ".config/qits/public.yml of public-bad@2026.1210.101501: ") ||
		!strings.Contains(*d.Refused, "reserved") {
		t.Fatalf("declaration %+v", d)
	}

	f.deploy("public-bad", "2026.1210.101501", dev, "ACTIVE")
	table := f.current()
	if len(table.Claims) != 0 || len(table.Refused) != 1 || table.Refused[0].Principal != "application:public-bad" ||
		!strings.Contains(table.Refused[0].Reason, "reserved") {
		t.Fatalf("table %+v", table)
	}
}

func TestRecordRefusesOnAnAnswerThatWillNotChange(t *testing.T) {
	f := newFixture(t)
	f.svc.GitHost = (&blobServer{reply: func(string) (int, string) { return 400, "bad rev" }}).start(t)
	f.svc.Record(f.ctx, peers.RepositoryRef{RepoID: "r"}, "app", "1", "")
	d := f.declaration("app@1")
	if d.Refused == nil || !strings.Contains(*d.Refused, "githost answered 400") || d.Claims != nil {
		t.Fatalf("declaration %+v", d)
	}
}

func TestRecordKeepsWhatItHasWhenTheGitHostIsBriefllyUnavailable(t *testing.T) {
	f := newFixture(t)
	f.declare("app", "1", DeclaredClaim{Prefix: "/kept"})
	f.svc.GitHost = (&blobServer{reply: func(string) (int, string) { return 500, "" }}).start(t)
	f.svc.Record(f.ctx, peers.RepositoryRef{RepoID: "r"}, "app", "1", "")
	if d := f.declaration("app@1"); d.Refused != nil || !reflect.DeepEqual(decodeStoredClaims(d.Claims), []DeclaredClaim{{Prefix: "/kept"}}) {
		t.Fatalf("a retryable failure overwrote the declaration: %+v", d)
	}

	// Nothing recorded yet: the failure is stored as the refusal.
	f.svc.Record(f.ctx, peers.RepositoryRef{RepoID: "r"}, "app", "2", "")
	if d := f.declaration("app@2"); d.Refused == nil || !strings.Contains(*d.Refused, "githost answered 500") {
		t.Fatalf("declaration %+v", d)
	}
}

func TestRecordDoesNothingWithoutAGitHostAnApplicationOrAVersion(t *testing.T) {
	f := newFixture(t)
	f.svc.Record(f.ctx, peers.RepositoryRef{RepoID: "r"}, "app", "1", "")
	called := false
	f.svc.GitHost = (&blobServer{reply: func(string) (int, string) { called = true; return 200, "" }}).start(t)
	f.svc.Record(f.ctx, peers.RepositoryRef{RepoID: "r"}, "", "1", "")
	f.svc.Record(f.ctx, peers.RepositoryRef{RepoID: "r"}, "app", "", "")
	if called {
		t.Fatal("the githost was asked")
	}
	if _, err := f.q.GetPublicDeclaration(f.ctx, "app@1"); err == nil {
		t.Fatal("a declaration was stored")
	}
}

// --- PdPublicNameRolloutTest: CheckRollout ----------------------------------------------------

type labelRunner struct {
	fail     bool
	services []domain.LabelledService
}

func (r *labelRunner) Run(_ context.Context, _ []string, _ string, _ string, args ...string) (swarm.CmdResult, error) {
	if r.fail {
		return swarm.CmdResult{ExitCode: 1, Stderr: "no swarm"}, nil
	}
	if len(args) >= 2 && args[0] == "service" && args[1] == "ls" {
		var ids []string
		for i := range r.services {
			ids = append(ids, fmt.Sprintf("id%d", i))
		}
		return swarm.CmdResult{Stdout: strings.Join(ids, "\n")}, nil
	}
	if len(args) >= 2 && args[0] == "service" && args[1] == "inspect" {
		var lines []string
		for _, s := range r.services {
			labels, _ := json.Marshal(s.Labels)
			lines = append(lines, s.Service+"\t"+string(labels))
		}
		return swarm.CmdResult{Stdout: strings.Join(lines, "\n")}, nil
	}
	return swarm.CmdResult{ExitCode: 1}, nil
}

type rolloutFixture struct {
	*fixture
	envID     string
	runner    *labelRunner
	redeploys []string
}

const rolloutEnvironment = "public-name-rollout"

func newRolloutFixture(t *testing.T) *rolloutFixture {
	f := newFixture(t)
	rf := &rolloutFixture{fixture: f, envID: f.env(rolloutEnvironment), runner: &labelRunner{}}
	f.svc.Driver = swarm.NewDriver(swarm.Config{}, rf.runner)
	f.svc.QueueRedeploy = func(_ context.Context, app, envName, why string) error {
		rf.redeploys = append(rf.redeploys, app+" in "+envName+": "+why)
		return nil
	}
	return rf
}

// inForce is the digest of the table this environment is handed now.
func (rf *rolloutFixture) inForce() string {
	return Digest(ForEnvironment(rf.current(), rolloutEnvironment))
}

func (rf *rolloutFixture) publicName(claims, anchors string) domain.LabelledService {
	labels := map[string]string{
		domain.LabelAppName:     "qits-public",
		domain.LabelEnvironment: rf.envID,
		domain.LabelPublicName:  "true",
	}
	if claims != "" {
		labels[domain.LabelPublicClaims] = claims
	}
	if anchors != "" {
		labels[domain.LabelTrustAnchors] = anchors
	}
	return domain.LabelledService{Service: "dev-qits-public", Labels: labels}
}

const pemA = "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n"
const pemB = "-----BEGIN CERTIFICATE-----\nBBBB\n-----END CERTIFICATE-----\n"

func TestARolloutLeavesAServiceHandedWhatIsInForceAlone(t *testing.T) {
	rf := newRolloutFixture(t)
	rf.svc.TrustAnchors = func() string { return pemA }
	rf.runner.services = []domain.LabelledService{rf.publicName(rf.inForce(), TrustAnchorsDigest(pemA))}
	rf.svc.CheckRollout(rf.ctx)
	if len(rf.redeploys) != 0 {
		t.Fatalf("redeployed %v", rf.redeploys)
	}
}

func TestARolloutRedeploysOnAChangedTableOnce(t *testing.T) {
	rf := newRolloutFixture(t)
	rf.svc.TrustAnchors = func() string { return pemA }
	rf.runner.services = []domain.LabelledService{rf.publicName("an-older-table", TrustAnchorsDigest(pemA))}
	rf.svc.CheckRollout(rf.ctx)
	rf.svc.CheckRollout(rf.ctx)
	if want := []string{"qits-public in " + rolloutEnvironment + ": the public claim table changed"}; !reflect.DeepEqual(rf.redeploys, want) {
		t.Fatalf("redeployed %v", rf.redeploys)
	}
}

func TestARolloutRedeploysAgainOnceTheDedupeWindowHasPassed(t *testing.T) {
	rf := newRolloutFixture(t)
	rf.runner.services = []domain.LabelledService{rf.publicName("an-older-table", "")}
	rf.svc.CheckRollout(rf.ctx)
	rf.svc.mu.Lock()
	for k := range rf.svc.rolloutLog {
		rf.svc.rolloutLog[k] = time.Now().Add(-RolloutDedupeWindow - time.Second)
	}
	rf.svc.mu.Unlock()
	rf.svc.CheckRollout(rf.ctx)
	if len(rf.redeploys) != 2 {
		t.Fatalf("redeployed %v", rf.redeploys)
	}
}

// live lets every queued redeploy hand qits-public the table in force, as the engine does.
func (rf *rolloutFixture) live() {
	rf.runner.services = []domain.LabelledService{rf.publicName(rf.inForce(), "")}
	queue := rf.svc.QueueRedeploy
	rf.svc.QueueRedeploy = func(ctx context.Context, app, envName, why string) error {
		rf.runner.services = []domain.LabelledService{rf.publicName(rf.inForce(), "")}
		return queue(ctx, app, envName, why)
	}
}

func (rf *rolloutFixture) status(app, version, status string) {
	rf.t.Helper()
	if _, err := rf.pool.Exec(rf.ctx, `UPDATE pd_deployment SET status = $3 WHERE application_name = $1 AND version = $2`,
		app, version, status); err != nil {
		rf.t.Fatal(err)
	}
}

// expect checks the rollout after a change: n redeploys in all, and none more on the next tick.
func (rf *rolloutFixture) expect(step string, n int) {
	rf.t.Helper()
	rf.svc.CheckRollout(rf.ctx)
	rf.svc.CheckRollout(rf.ctx)
	if len(rf.redeploys) != n {
		rf.t.Fatalf("%s: %d redeploys, want %d: %v", step, len(rf.redeploys), n, rf.redeploys)
	}
}

func TestAReleaseThatChangesNoPublicPathRedeploysNothing(t *testing.T) {
	rf := newRolloutFixture(t)
	rf.declare("a", "1", DeclaredClaim{Prefix: "/a", Cookies: []string{"x"}})
	rf.declare("a", "2", DeclaredClaim{Prefix: "/a", Cookies: []string{"x"}})
	rf.deploy("a", "1", rf.envID, "ACTIVE")
	rf.live()

	rf.deploy("a", "2", rf.envID, "STARTING")
	rf.expect("while it deploys", 0)
	rf.status("a", "1", "DECOMMISSIONED")
	rf.status("a", "2", "ACTIVE")
	if got := *rf.current().Claims[0].DeployedVersion; got != "2" {
		t.Fatalf("the table names version %s", got)
	}
	rf.expect("once it is live", 0)
	rf.svc.rolloutLog = nil
	rf.expect("after a restart of the deployer", 0)
}

func TestEveryChangeOfAPublicPathReachesQitsPublic(t *testing.T) {
	rf := newRolloutFixture(t)
	rf.declare("a", "1", DeclaredClaim{Prefix: "/a"})
	rf.declare("a", "2", DeclaredClaim{Prefix: "/a"}, DeclaredClaim{Prefix: "/new"})
	rf.declare("b", "1", DeclaredClaim{Prefix: "/b"})
	rf.declare("renamed", "1", DeclaredClaim{Prefix: "/b"})
	rf.deploy("a", "1", rf.envID, "ACTIVE")
	rf.live()

	rf.deploy("a", "2", rf.envID, "STARTING")
	rf.expect("a new path", 1)
	rf.status("a", "2", "FAILED")
	rf.expect("its release failed", 2)
	rf.status("a", "2", "ACTIVE")
	rf.expect("the same path again, within the window", 3)
	rf.deploy("b", "1", rf.envID, "ACTIVE")
	rf.expect("another application's path", 4)
	rf.status("b", "1", "DECOMMISSIONED")
	rf.deploy("renamed", "1", rf.envID, "ACTIVE")
	rf.expect("a rename", 5)
	rf.status("renamed", "1", "DECOMMISSIONED")
	rf.expect("a removal", 6)
}

// The table moves on, and back, while the redeploy it asked for has not run: that redeploy hands
// over the table of its own time.
func TestATableThatReturnsBeforeItsRedeployRanIsRolledOutTheNextTime(t *testing.T) {
	rf := newRolloutFixture(t)
	rf.declare("a", "1", DeclaredClaim{Prefix: "/a"})
	rf.runner.services = []domain.LabelledService{rf.publicName(rf.inForce(), "")}
	rf.deploy("a", "1", rf.envID, "STARTING")
	rf.expect("a new path", 1)
	rf.status("a", "1", "FAILED")
	rf.expect("back to what is live", 1)
	rf.status("a", "1", "ACTIVE")
	rf.expect("the path again", 2)
}

func TestARedeployThatFailedIsQueuedAgainAfterTheWindowOrARestart(t *testing.T) {
	rf := newRolloutFixture(t)
	rf.declare("a", "1", DeclaredClaim{Prefix: "/a"})
	rf.runner.services = []domain.LabelledService{rf.publicName(rf.inForce(), "")} // stays: swarm rolled back
	rf.deploy("a", "1", rf.envID, "ACTIVE")
	rf.expect("a new path", 1)
	for k := range rf.svc.rolloutLog {
		rf.svc.rolloutLog[k] = time.Now().Add(-RolloutDedupeWindow - time.Second)
	}
	rf.expect("the window has passed", 2)
	rf.svc.rolloutLog = nil
	rf.expect("the deployer restarted", 3)
}

// refusing puts a queue before the fixture's own one that refuses as long as *refusal is set, and
// counts how often it was asked.
func (rf *rolloutFixture) refusing(refusal *error) (asked *int) {
	asked = new(int)
	queue := rf.svc.QueueRedeploy
	rf.svc.QueueRedeploy = func(ctx context.Context, app, envName, why string) error {
		*asked++
		if *refusal != nil {
			return *refusal
		}
		return queue(ctx, app, envName, why)
	}
	return asked
}

func TestARefusedRolloutIsAskedForAgainAtTheNextLook(t *testing.T) {
	rf := newRolloutFixture(t)
	rf.runner.services = []domain.LabelledService{rf.publicName("an-older-table", "")}
	refusal := errors.New("a deployment is STARTING")
	asked := rf.refusing(&refusal)
	rf.svc.CheckRollout(rf.ctx)
	if *asked != 1 || len(rf.redeploys) != 0 {
		t.Fatalf("asked %d times, redeployed %v", *asked, rf.redeploys)
	}
	refusal = nil
	rf.expect("accepted at the next look", 1)
	if *asked != 2 {
		t.Fatalf("asked %d times, want 2", *asked)
	}
}

func TestARefusalThatLastsIsLoggedOnce(t *testing.T) {
	rf := newRolloutFixture(t)
	var logs bytes.Buffer
	rf.svc.Log = slog.New(slog.NewTextHandler(&logs, nil))
	anchors := pemA
	rf.svc.TrustAnchors = func() string { return anchors }
	older := []domain.LabelledService{rf.publicName("an-older-table", TrustAnchorsDigest(pemA))}
	rf.runner.services = older
	refusal := errors.New("a deployment is STARTING")
	asked := rf.refusing(&refusal)
	warned := func(step string, n int) {
		t.Helper()
		before := *asked
		for range 3 {
			rf.svc.CheckRollout(rf.ctx)
		}
		if *asked != before+3 {
			t.Fatalf("%s: asked %d times in 3 looks", step, *asked-before)
		}
		if got := strings.Count(logs.String(), "level=WARN"); got != n || strings.Count(logs.String(), "it is tried again") != n {
			t.Fatalf("%s: %d warnings, want %d:\n%s", step, got, n, logs.String())
		}
	}

	warned("a refusal", 1)
	refusal = errors.New("nothing is ACTIVE")
	warned("another error", 2)
	anchors = pemB
	warned("another content", 3)

	refusal = nil
	rf.expect("accepted", 1)
	rf.svc.rolloutLog = nil // the window has passed
	refusal = errors.New("nothing is ACTIVE")
	warned("the same refusal after an accepted redeploy", 4)

	rf.runner.services = []domain.LabelledService{rf.publicName(rf.inForce(), TrustAnchorsDigest(pemB))}
	rf.expect("what is in force is live", 1)
	rf.runner.services = older
	warned("the same refusal after that", 5)
}

func TestARolloutRedeploysOnAChangedBundle(t *testing.T) {
	rf := newRolloutFixture(t)
	rf.svc.TrustAnchors = func() string { return pemB }
	rf.runner.services = []domain.LabelledService{rf.publicName(rf.inForce(), TrustAnchorsDigest(pemA))}
	rf.svc.CheckRollout(rf.ctx)
	if want := []string{"qits-public in " + rolloutEnvironment + ": the trust-anchor bundle changed"}; !reflect.DeepEqual(rf.redeploys, want) {
		t.Fatalf("redeployed %v", rf.redeploys)
	}
}

func TestARolloutNamesBothReasonsWhenBothChanged(t *testing.T) {
	rf := newRolloutFixture(t)
	rf.svc.TrustAnchors = func() string { return pemB }
	rf.svc.Log = nil
	rf.svc.QueueRedeploy = func(_ context.Context, app, envName, why string) error {
		rf.redeploys = append(rf.redeploys, why)
		return errors.New("queue unavailable") // logged, not fatal
	}
	rf.runner.services = []domain.LabelledService{rf.publicName("old", TrustAnchorsDigest(pemA))}
	rf.svc.CheckRollout(rf.ctx)
	if want := []string{"the public claim table changed and the trust-anchor bundle changed"}; !reflect.DeepEqual(rf.redeploys, want) {
		t.Fatalf("redeployed %v", rf.redeploys)
	}
}

func TestARolloutWithNoBundleHeldChangesNothing(t *testing.T) {
	rf := newRolloutFixture(t)
	rf.runner.services = []domain.LabelledService{rf.publicName(rf.inForce(), "aa")}
	rf.svc.CheckRollout(rf.ctx)
	rf.svc.TrustAnchors = func() string { return "  \n" } // blank is no bundle either
	rf.svc.CheckRollout(rf.ctx)
	if len(rf.redeploys) != 0 {
		t.Fatalf("redeployed %v", rf.redeploys)
	}
}

func TestARolloutOnlyTargetsPublicNameServicesItCanPlace(t *testing.T) {
	rf := newRolloutFixture(t)
	rf.svc.TrustAnchors = func() string { return pemB }
	noLabel := rf.publicName("x", "aa")
	delete(noLabel.Labels, domain.LabelPublicName)
	noApp := rf.publicName("x", "aa")
	noApp.Labels[domain.LabelAppName] = " "
	elsewhere := rf.publicName("x", "aa")
	elsewhere.Labels[domain.LabelEnvironment] = "an-unknown-environment"
	rf.runner.services = []domain.LabelledService{noLabel, noApp, elsewhere}
	rf.svc.CheckRollout(rf.ctx)
	if len(rf.redeploys) != 0 {
		t.Fatalf("redeployed %v", rf.redeploys)
	}
}

func TestARolloutStandsDownWithoutADriverAQueueOrASwarm(t *testing.T) {
	rf := newRolloutFixture(t)
	rf.runner.services = []domain.LabelledService{rf.publicName("old", "")}
	rf.runner.fail = true
	rf.svc.CheckRollout(rf.ctx)

	queue := rf.svc.QueueRedeploy
	rf.svc.QueueRedeploy = nil
	rf.runner.fail = false
	rf.svc.CheckRollout(rf.ctx)

	rf.svc.QueueRedeploy = queue
	rf.svc.Driver = nil
	rf.svc.CheckRollout(rf.ctx)
	if len(rf.redeploys) != 0 {
		t.Fatalf("redeployed %v", rf.redeploys)
	}
}

// --- fresh: TrustAnchorsDigest, ReleasePublishOwners, a database that is gone -----------------

func TestTrustAnchorsDigest(t *testing.T) {
	if TrustAnchorsDigest("") != "" || TrustAnchorsDigest(" \n\t") != "" {
		t.Fatal("a blank bundle must have no digest")
	}
	sum := sha256.Sum256([]byte(pemA))
	if got := TrustAnchorsDigest(pemA); got != hex.EncodeToString(sum[:]) {
		t.Fatalf("digest %s", got)
	}
	if TrustAnchorsDigest(pemA) == TrustAnchorsDigest(pemB) {
		t.Fatal("two bundles share a digest")
	}
}

func TestReleasePublishOwnersRemovesOnlyThatApplicationsPortsInThatEnvironment(t *testing.T) {
	f := newFixture(t)
	dev := f.env("dev")
	prod := f.env("prod")
	own := func(envID, port, app string) {
		if err := f.q.UpsertPublishOwner(f.ctx, store.UpsertPublishOwnerParams{
			ID: ids.New().String(), EnvironmentID: envID, PortKey: port, ApplicationName: app,
			YieldedBy: "", RecordedAt: time.Now().UTC(),
		}); err != nil {
			t.Fatal(err)
		}
	}
	own(dev, "tcp/22", "a")
	own(dev, "tcp/80", "a")
	own(dev, "tcp/443", "b")
	own(prod, "tcp/22", "a")

	if err := f.svc.ReleasePublishOwners(f.ctx, dev, "a"); err != nil {
		t.Fatal(err)
	}
	devRows, _ := f.q.ListPublishOwnersByEnvironment(f.ctx, dev)
	if len(devRows) != 1 || devRows[0].ApplicationName != "b" {
		t.Fatalf("dev owners %+v", devRows)
	}
	if prodRows, _ := f.q.ListPublishOwnersByEnvironment(f.ctx, prod); len(prodRows) != 1 {
		t.Fatalf("prod owners %+v", prodRows)
	}
}

func TestAGoneDatabaseIsAnErrorOrNoAnswer(t *testing.T) {
	f := newFixture(t)
	f.env("dev")
	gone := openPool(t)
	gone.Close()
	svc := &Service{Pool: gone, Driver: swarm.NewDriver(swarm.Config{}, &labelRunner{}),
		QueueRedeploy: func(context.Context, string, string, string) error {
			t.Fatal("redeploy queued without a database")
			return nil
		}}
	if _, err := svc.Current(f.ctx); err == nil {
		t.Fatal("Current answered without a database")
	}
	if got := svc.CookieRefusal(f.ctx, "a", "1", []string{"x"}); got != "" {
		t.Fatalf("CookieRefusal %q", got)
	}
	if err := svc.ReleasePublishOwners(f.ctx, "x", "a"); err == nil {
		t.Fatal("ReleasePublishOwners answered without a database")
	}
	svc.CheckRollout(f.ctx)
}

// The digest of a table that has only open claims and no issuer is the one from before qits-5197, so
// that the deployer that brings access restarts no qits-public.
func TestTheDigestOfAnOpenTableIsTheOneFromBeforeAccess(t *testing.T) {
	table := ClaimTableDTO{Version: 7, Claims: []GrantedClaim{
		{Principal: "application:a", Application: strPtr("a"), Prefix: "/a", Cookies: []string{"y", "x"}},
		{Principal: "application:a", Prefix: "/a/b"},
	}, Issuers: []string{}}
	if got := Digest(table); got != "894698e116076244b1036b511e59c53c2ea08730e101c0067bc7b553ede0b984" {
		t.Fatalf("digest %s", got)
	}
}

// qits-5197: the stored list keeps the shapes from before, a prefix and {prefix, cookies}, and
// writes access and issuer only when they are not the default.
func TestAStoredDeclarationKeepsItsAccessAndIssuer(t *testing.T) {
	claims := []DeclaredClaim{
		{Prefix: "/a"},
		{Prefix: "/b", Cookies: []string{"x"}},
		{Prefix: "/b/k", Access: AccessKey},
		{Prefix: "/c", Issuer: true},
	}
	stored := string(encodeStoredClaims(claims))
	if stored != `["/a",{"prefix":"/b","cookies":["x"]},{"prefix":"/b/k","access":"key"},{"prefix":"/c","issuer":true}]` {
		t.Fatalf("stored form %s", stored)
	}
	if got := decodeStoredClaims([]byte(stored)); !reflect.DeepEqual(got, claims) {
		t.Fatalf("round trip %+v", got)
	}
	// open written out reads as the default; another access is kept for ValidateClaims to refuse.
	got := decodeStoredClaims([]byte(`[{"prefix":"/a","access":"open"},{"prefix":"/b","access":"shut"}]`))
	if !reflect.DeepEqual(got, []DeclaredClaim{{Prefix: "/a"}, {Prefix: "/b", Access: "shut"}}) {
		t.Fatalf("decoded %+v", got)
	}
}

func TestTheTableHasTheAccessOfEachClaimAndItsIssuers(t *testing.T) {
	f := newFixture(t)
	dev, prod := f.env("dev"), f.env("prod")
	// One application with nested prefixes of another access: the entry takes the longest.
	f.declare("nodes", "1",
		DeclaredClaim{Prefix: "/join", Issuer: true},
		DeclaredClaim{Prefix: "/join/sh", Access: AccessKey, Issuer: true},
		DeclaredClaim{Prefix: "/join/nodes-agent", Access: AccessKey, Issuer: true})
	f.declare("nodes", "0", DeclaredClaim{Prefix: "/join"})
	f.declare("docs", "1", DeclaredClaim{Prefix: "/docs", Access: AccessKey})
	f.deploy("nodes", "1", dev, "ACTIVE")
	f.deploy("docs", "1", dev, "ACTIVE")
	f.deploy("nodes", "0", prod, "ACTIVE")

	full := f.current()
	if len(full.Refused) != 0 || !reflect.DeepEqual(full.Issuers, []string{"application:nodes"}) {
		t.Fatalf("refused %+v, issuers %v", full.Refused, full.Issuers)
	}
	table := ForEnvironment(full, "dev")
	table.Version = 1
	for i := range table.Claims {
		table.Claims[i].Application, table.Claims[i].Environment, table.Claims[i].DeployedVersion = nil, nil, nil
	}
	body, _ := json.Marshal(table)
	want := `{"version":1,"claims":[` +
		`{"principal":"application:docs","application":null,"environment":null,"deployedVersion":null,"prefix":"/docs","access":"key"},` +
		`{"principal":"application:nodes","application":null,"environment":null,"deployedVersion":null,"prefix":"/join"},` +
		`{"principal":"application:nodes","application":null,"environment":null,"deployedVersion":null,"prefix":"/join/nodes-agent","access":"key"},` +
		`{"principal":"application:nodes","application":null,"environment":null,"deployedVersion":null,"prefix":"/join/sh","access":"key"}` +
		`],"refused":[],"issuers":["application:nodes"]}`
	if string(body) != want {
		t.Fatalf("body\n%s\nwant\n%s", body, want)
	}
	// In prod the release of nodes is no issuer.
	if p := ForEnvironment(full, "prod"); len(p.Claims) != 1 || len(p.Issuers) != 0 || p.Claims[0].Access != "" {
		t.Fatalf("prod %+v", p)
	}
	// The table served from the stored one says the same.
	if again := ForEnvironment(f.current(), "dev"); !reflect.DeepEqual(again.Issuers, []string{"application:nodes"}) || again.Version != full.Version {
		t.Fatalf("again %+v", again)
	}
}

// Two deployed versions of one application that claim the same prefix give the narrower access.
func TestTwoVersionsOfOnePrefixGiveTheNarrowerAccess(t *testing.T) {
	f := newFixture(t)
	dev := f.env("dev")
	f.declare("a", "1", DeclaredClaim{Prefix: "/a"})
	f.declare("a", "2", DeclaredClaim{Prefix: "/a", Access: AccessKey, Issuer: true})
	f.deploy("a", "1", dev, "ACTIVE")
	f.deploy("a", "2", dev, "STARTING")
	table := ForEnvironment(f.current(), "dev")
	if len(table.Claims) != 1 || table.Claims[0].Access != AccessKey || !reflect.DeepEqual(table.Issuers, []string{"application:a"}) {
		t.Fatalf("table %+v", table)
	}
}

func TestRecordStoresTheAccessAndTheIssuerOfTheFile(t *testing.T) {
	f := newFixture(t)
	bs := &blobServer{reply: func(string) (int, string) {
		return 200, "version: 1\nissuer: true\nclaims:\n  - prefix: /join\n  - prefix: /join/sh\n    access: key\n"
	}}
	f.svc.GitHost = bs.start(t)
	f.svc.Record(f.ctx, peers.RepositoryRef{RepoID: "repo-1"}, "nodes", "1", "")
	d := f.declaration("nodes@1")
	if d.Refused != nil || !reflect.DeepEqual(decodeStoredClaims(d.Claims), []DeclaredClaim{
		{Prefix: "/join", Issuer: true}, {Prefix: "/join/sh", Access: AccessKey, Issuer: true},
	}) {
		t.Fatalf("stored %s refused %v", d.Claims, d.Refused)
	}
}

// The released qits-public refuses a member it does not know: a claim table in which nothing is key
// and nobody an issuer is byte for byte the one from before qits-5197, with neither "access" nor
// "issuers" anywhere, also for a file that says `access: open` and `issuer: false`.
func TestAnAllOpenClaimTableWithoutIssuersIsTheOneFromBefore(t *testing.T) {
	f := newFixture(t)
	dev := f.env("dev")
	d, err := ParseDeclaration("version: 1\nissuer: false\nclaims:\n  - prefix: /a\n    access: open\n  - prefix: /a/b\n    cookies: [x]\n", "p")
	if err != nil {
		t.Fatal(err)
	}
	f.declare("a", "1", d.Claims...)
	f.deploy("a", "1", dev, "ACTIVE")
	table := ForEnvironment(f.current(), "dev")
	table.Version = 3
	body, _ := json.Marshal(table)
	want := `{"version":3,"claims":[` +
		`{"principal":"application:a","application":"a","environment":"dev","deployedVersion":"1","prefix":"/a"},` +
		`{"principal":"application:a","application":"a","environment":"dev","deployedVersion":"1","prefix":"/a/b","cookies":["x"]}` +
		`],"refused":[]}`
	if string(body) != want || strings.Contains(string(body), `"access"`) || strings.Contains(string(body), `"issuers"`) {
		t.Fatalf("body\n%s\nwant\n%s", body, want)
	}
	if got := string(f.declarationClaims("a@1")); got != `["/a",{"prefix":"/a/b","cookies":["x"]}]` {
		t.Fatalf("stored %s", got)
	}
}

func (f *fixture) declarationClaims(id string) []byte {
	f.t.Helper()
	return encodeStoredClaims(decodeStoredClaims(f.declaration(id).Claims))
}
