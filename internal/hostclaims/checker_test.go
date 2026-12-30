package hostclaims

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/projects"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/ids"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

// fakeReader is a scripted LabelReader; ok=false is a runtime that cannot be read.
type fakeReader struct {
	services []domain.LabelledService
	unsaid   []domain.UnknownService
	ok       bool
}

func (f *fakeReader) LastSaid(context.Context) ([]domain.LabelledService, []domain.UnknownService, bool) {
	return f.services, f.unsaid, f.ok
}

// openPool opens the package's test database and empties the environments, so each test
// sees only its own.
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
	if _, err := pool.Exec(ctx, "TRUNCATE pd_environment CASCADE"); err != nil {
		t.Fatal(err)
	}
	return pool
}

var envClock = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

func createEnvironment(t *testing.T, pool *db.Pool, name string, designated bool) string {
	t.Helper()
	id := ids.New().String()
	envClock = envClock.Add(time.Second)
	if _, err := store.New(pool).InsertEnvironment(context.Background(), store.InsertEnvironmentParams{
		ID: id, Name: name, Network: "qits-env-" + name, Designated: designated, CreatedAt: envClock,
	}); err != nil {
		t.Fatal(err)
	}
	return id
}

func newChecker(pool *db.Pool, r LabelReader) (*Checker, *bytes.Buffer) {
	var buf bytes.Buffer
	return &Checker{Pool: pool, Reader: r, Log: slog.New(slog.NewTextHandler(&buf, nil))}, &buf
}

// --- PdHostClaimTest: the host check a release asks before it is tagged ---------------------

type preflight struct {
	pool    *db.Pool
	envID   string
	envName string
	host    string
}

func newPreflight(t *testing.T) preflight {
	pool := openPool(t)
	token := strings.ToLower(ids.New().String())
	token = token[len(token)-8:]
	p := preflight{pool: pool, envName: "hc-" + token, host: "hc-host-" + token}
	p.envID = createEnvironment(t, pool, p.envName, true)
	return p
}

// serving: a private, direct service of application serving host in the environment.
func (p preflight) serving(application, host, takesHostFrom string) domain.LabelledService {
	labels := map[string]string{
		domain.LabelAppName:     application,
		domain.LabelEnvironment: p.envID,
		domain.LabelExposure:    "private",
		domain.LabelIngress:     "direct",
		domain.LabelHosts:       host,
		domain.LabelRoutes:      "/" + application,
	}
	if takesHostFrom != "" {
		labels[domain.LabelTakesHostFrom] = takesHostFrom
	}
	return domain.LabelledService{Service: p.envName + "-" + application, Labels: labels}
}

func (p preflight) declaration(extra string) string {
	return "host: " + p.host + "\nroutes: /projects\nexposure: private\ntls: wildcard\ningress: direct\n" + extra
}

func TestCheckAHostAnotherApplicationHoldsIsTheDeploysRefusal(t *testing.T) {
	p := newPreflight(t)
	c, _ := newChecker(p.pool, &fakeReader{ok: true, services: []domain.LabelledService{p.serving("qits-projects-goservice", p.host, "")}})
	res, err := c.Check(context.Background(), "qits-projects-service", "", p.declaration("application: qits-projects\n"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Application != "qits-projects" {
		t.Errorf("application = %q", res.Application)
	}
	eq(t, res.Problems, []string{"the " + p.envName + " host `" + p.host + "` is claimed by both qits-projects and qits-projects-goservice"})
}

func TestCheckAFreeHostPasses(t *testing.T) {
	p := newPreflight(t)
	c, _ := newChecker(p.pool, &fakeReader{ok: true, services: []domain.LabelledService{p.serving("qits-other", "other-"+p.host, "")}})
	res, err := c.Check(context.Background(), "qits-projects-service", "", p.declaration("application: qits-projects\n"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Application != "qits-projects" || res.Problems == nil || len(res.Problems) != 0 {
		t.Errorf("res = %#v", res)
	}
}

func TestCheckTheApplicationsOwnServiceIsNoCollision(t *testing.T) {
	p := newPreflight(t)
	c, _ := newChecker(p.pool, &fakeReader{ok: true, services: []domain.LabelledService{p.serving("qits-projects", p.host, "")}})
	res, err := c.Check(context.Background(), "qits-projects-service", "", p.declaration("application: qits-projects\n"))
	if err != nil {
		t.Fatal(err)
	}
	eq(t, res.Problems, nil)
}

func TestCheckALinkedTakeoverPassesAsAtDeploy(t *testing.T) {
	p := newPreflight(t)
	c, _ := newChecker(p.pool, &fakeReader{ok: true, services: []domain.LabelledService{p.serving("qits-projects", p.host, "")}})
	res, err := c.Check(context.Background(), "qits-projects-goservice", "", p.declaration("takes_host_from: qits-projects\n"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Application != "qits-projects-goservice" {
		t.Errorf("application = %q", res.Application)
	}
	eq(t, res.Problems, nil)
}

func TestCheckAFileThatDoesNotParseIsAProblem(t *testing.T) {
	c, _ := newChecker(nil, &fakeReader{ok: true})
	res, err := c.Check(context.Background(), "qits-broken", "", "routes: [not a list\nunknown_key: 1\n")
	if err != nil {
		t.Fatal(err)
	}
	if res.Application != "qits-broken" || len(res.Problems) != 1 || !strings.HasPrefix(res.Problems[0], ".config/qits/deployments.yml of qits-broken") {
		t.Errorf("res = %#v", res)
	}
}

func TestCheckAnUnreadableRuntimeChecksNothing(t *testing.T) {
	p := newPreflight(t)
	c, _ := newChecker(p.pool, &fakeReader{ok: false})
	_, err := c.Check(context.Background(), "qits-projects-service", "", p.declaration(""))
	var he *domain.HTTPError
	if !errors.As(err, &he) || he.Status != http.StatusServiceUnavailable {
		t.Fatalf("err = %v, want 503", err)
	}
}

func TestCheckWithoutADesignatedEnvironmentChecksNothing(t *testing.T) {
	pool := openPool(t)
	createEnvironment(t, pool, "plain", false)
	c, _ := newChecker(pool, &fakeReader{ok: false})
	res, err := c.Check(context.Background(), "qits-x", "", "host: x\nroutes: /x\nexposure: private\n")
	if err != nil {
		t.Fatal(err)
	}
	if res.Application != "qits-x" || res.Problems == nil || len(res.Problems) != 0 {
		t.Errorf("res = %#v", res)
	}
}

func TestCheckADatabaseThatCannotBeReadIsAnError(t *testing.T) {
	pool := openPool(t)
	pool.Close()
	c, _ := newChecker(pool, &fakeReader{ok: true})
	if _, err := c.Check(context.Background(), "qits-x", "", "host: x\nroutes: /x\nexposure: private\n"); err == nil {
		t.Fatal("expected the store error")
	}
	// Refusals reads the environments too, and checks nothing when it cannot.
	if _, ok := c.Refusals(context.Background(), Deploying{Service: "dev-x", ApplicationName: "x"}); ok {
		t.Fatal("expected not ok")
	}
}

// --- PdHostClaimsTest: the host rule applied to a deployment, before the apply ---------------

func live(env, app, exposure, host, route string) domain.LabelledService {
	return domain.LabelledService{Service: env + "-" + app, Labels: map[string]string{
		domain.LabelAppName:  app,
		domain.LabelExposure: exposure,
		domain.LabelRoutes:   route,
		domain.LabelHosts:    host,
	}}
}

// routed: the labels a release of application, served privately on host, is about to apply.
func routed(envID, envName, application, host string) Deploying {
	return Deploying{
		Service:         domain.WireAlias(envName, application),
		EnvironmentID:   envID,
		ApplicationName: application,
		Exposure:        spec.ExposurePrivate,
		Hosts:           []string{host},
	}
}

func assertRefused(t *testing.T, got string, named ...string) {
	t.Helper()
	if !strings.HasPrefix(got, "[") || !strings.HasSuffix(got, "; nothing was changed]") {
		t.Fatalf("clash = %q, want a refusal", got)
	}
	for _, n := range named {
		if !strings.Contains(got, n) {
			t.Errorf("%q not in %q", n, got)
		}
	}
}

func TestClash(t *testing.T) {
	tests := []struct {
		name     string
		env      string
		services []domain.LabelledService
		app      string
		host     string
		refused  []string // nil: allowed
	}{
		{
			name:     "a host another application holds in the same environment is refused",
			env:      "rt-host-clash",
			services: []domain.LabelledService{live("rt-host-clash", "qits-rt-i", "private", "rtj", "/qits-rt-i")},
			app:      "qits-rt-j", host: "rtj",
			refused: []string{"rt-host-clash host `rtj`", "both qits-rt-i and qits-rt-j"},
		},
		{
			name:     "a public and a private claim of one host clash too",
			env:      "rt-cross-clash",
			services: []domain.LabelledService{live("rt-cross-clash", "qits-rt-pub", "public", "rtx", "/qits-rt-pub")},
			app:      "qits-rt-x", host: "rtx",
			refused: []string{"both qits-rt-pub and qits-rt-x"},
		},
		{
			name:     "the same host in another environment is allowed",
			env:      "rt-host-here",
			services: []domain.LabelledService{live("rt-host-elsewhere", "qits-rt-o", "private", "rtk", "/qits-rt-o")},
			app:      "qits-rt-k", host: "rtk",
		},
		{
			name:     "a redeploy of the same application is allowed",
			env:      "rt-host-redeploy",
			services: []domain.LabelledService{live("rt-host-redeploy", "qits-rt-l", "private", "rtl", "/qits-rt-l")},
			app:      "qits-rt-l", host: "rtl",
		},
		{
			name: "a clash that is already there does not stop a redeploy",
			env:  "rt-host-old-clash",
			services: []domain.LabelledService{
				live("rt-host-old-clash", "qits-rt-m", "private", "rtm", "/qits-rt-m"),
				live("rt-host-old-clash", "qits-rt-n", "private", "rtm", "/qits-rt-n"),
			},
			app: "qits-rt-m", host: "rtm",
		},
		{
			name:     "the same route on another host is allowed",
			env:      "rt-route-shared",
			services: []domain.LabelledService{live("rt-route-shared", "qits-rt-q", "private", "rtq", "/qits-rt-r")},
			app:      "qits-rt-r", host: "rtr",
		},
		{
			name:     "a variant may not take its main application's host",
			env:      "rt-host-variant",
			services: []domain.LabelledService{live("rt-host-variant", "qits-rt-v", "private", "rtv", "/qits-rt-v")},
			app:      "qits-rt-v-mirror", host: "rtv",
			refused: []string{"both qits-rt-v and qits-rt-v-mirror"},
		},
		{
			name: "a host that is an environment name is refused",
			env:  "rt-host-door",
			app:  "qits-rt-door", host: "rt-hidden",
			refused: []string{"`rt-hidden`", "environment name"},
		},
		{
			name: "a platform name is its own application's only",
			env:  "rt-host-platform",
			app:  "qits-rt-p", host: "idp",
			refused: []string{"qits-idp's platform name", "qits-rt-p"},
		},
		{
			name: "a variant redeploys its own host",
			env:  "rt-variant-own",
			services: []domain.LabelledService{
				live("rt-variant-own", "qits-rt-w", "private", "rtw", "/qits-rt-w"),
				live("rt-variant-own", "qits-rt-w-mirror", "private", "rtwm", "/qits-rt-w-mirror"),
			},
			app: "qits-rt-w-mirror", host: "rtwm",
		},
		{
			name: "a routed service may not take a public name that has no routes",
			env:  "rt-public-name",
			services: []domain.LabelledService{{Service: "rt-public-name-qits-rt-pubname", Labels: map[string]string{
				domain.LabelAppName:    "qits-rt-pubname",
				domain.LabelExposure:   "isolated",
				domain.LabelHosts:      "rtpn",
				domain.LabelPublicName: "true",
			}}},
			app: "qits-rt-taker", host: "rtpn",
			refused: []string{"both qits-rt-pubname and qits-rt-taker"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pool := openPool(t)
			createEnvironment(t, pool, "rt-hidden", false)
			envID := createEnvironment(t, pool, tt.env, false)
			c, buf := newChecker(pool, &fakeReader{ok: true, services: tt.services})
			got := c.Clash(context.Background(), routed(envID, tt.env, tt.app, tt.host))
			if tt.refused == nil {
				if got != "" {
					t.Fatalf("clash = %q, want allowed", got)
				}
				return
			}
			assertRefused(t, got, tt.refused...)
			if !strings.Contains(buf.String(), "service refused due to host clash") {
				t.Errorf("log = %s", buf.String())
			}
		})
	}
}

func TestClashAPublicNameWithoutRoutesMayNotTakeARoutedHost(t *testing.T) {
	pool := openPool(t)
	envID := createEnvironment(t, pool, "rt-public-name-new", false)
	parsed, err := spec.Parse("host: rthn\npublic_name: true\nexposure: isolated\n", "deployments.yml of qits-rt-newname")
	if err != nil {
		t.Fatal(err)
	}
	c, _ := newChecker(pool, &fakeReader{ok: true, services: []domain.LabelledService{
		live("rt-public-name-new", "qits-rt-held", "private", "rthn", "/qits-rt-held"),
	}})
	got := c.Clash(context.Background(), Deploying{
		Service:         "rt-public-name-new-qits-rt-newname",
		EnvironmentID:   envID,
		ApplicationName: "qits-rt-newname",
		Exposure:        parsed.Exposure,
		Hosts:           []string{parsed.Host},
		PublicName:      parsed.PublicName,
	})
	assertRefused(t, got, "both qits-rt-held and qits-rt-newname")
}

func TestClashAlreadyThereIsAnInfoNotARefusal(t *testing.T) {
	pool := openPool(t)
	envID := createEnvironment(t, pool, "dev", false)
	// qits-rt-m and qits-rt-n already share the host; redeploying qits-rt-n (not its own alias)
	// adds no new problem.
	c, buf := newChecker(pool, &fakeReader{ok: true, services: []domain.LabelledService{
		live("dev", "qits-rt-m", "private", "rtm", "/m"),
		live("dev", "qits-rt-n", "private", "rtm", "/n"),
	}})
	refusals, ok := c.Refusals(context.Background(), routed(envID, "dev", "qits-rt-n", "rtm"))
	if !ok || refusals == nil || len(refusals) != 0 {
		t.Fatalf("refusals = %#v, %v", refusals, ok)
	}
	logged := buf.String()
	if !strings.Contains(logged, "level=INFO") || !strings.Contains(logged, "host problem already existed") {
		t.Errorf("log = %s", logged)
	}
	if strings.Contains(logged, "level=WARN") {
		t.Errorf("unexpected WARN in log = %s", logged)
	}
}

func TestClashARenameRetiresItsPredecessor(t *testing.T) {
	pool := openPool(t)
	envID := createEnvironment(t, pool, "dev", false)
	old := live("dev", "qits-old", "private", "same", "/old")
	old.Labels[domain.LabelEnvironment] = envID
	c, _ := newChecker(pool, &fakeReader{ok: true, services: []domain.LabelledService{old}})

	d := routed(envID, "dev", "qits-new", "same")
	assertRefused(t, c.Clash(context.Background(), d), "both qits-new and qits-old")

	d.RenamedFrom = " qits-old "
	if got := c.Clash(context.Background(), d); got != "" {
		t.Fatalf("a renamed service takes its predecessor's host: %q", got)
	}
	// The predecessor in another environment is not retired.
	d.EnvironmentID = "other"
	assertRefused(t, c.Clash(context.Background(), d), "both qits-new and qits-old")
}

func TestClashWithoutReadableLabelsChecksNothing(t *testing.T) {
	c, buf := newChecker(nil, &fakeReader{ok: false})
	if got := c.Clash(context.Background(), Deploying{Service: "dev-x"}); got != "" {
		t.Fatalf("clash = %q", got)
	}
	if !strings.Contains(buf.String(), "could not be read") {
		t.Errorf("log = %s", buf.String())
	}
	noReader := &Checker{}
	if _, ok := noReader.Refusals(context.Background(), Deploying{}); ok {
		t.Fatal("no reader must not be ok")
	}
	if noReader.log() != slog.Default() {
		t.Fatal("default logger expected")
	}
}

func TestCheckAHostIsComparedWithinItsProject(t *testing.T) {
	p := newPreflight(t)
	ctx := context.Background()
	q := store.New(p.pool)
	if _, err := p.pool.Exec(ctx, "TRUNCATE pd_project, pd_deployment, pd_deployment_request, pd_auto_resolve"); err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC()
	for _, slug := range []string{"acme", "nodes"} {
		if _, err := q.UpsertProject(ctx, store.UpsertProjectParams{Slug: slug, ProjectID: "p-" + slug, Present: true, EventID: "e", OccurredAt: at}); err != nil {
			t.Fatal(err)
		}
	}
	dep, named := ids.New().String(), "p-acme"
	if _, err := q.InsertDeployment(ctx, store.InsertDeploymentParams{ID: dep, ApplicationName: "acme-site", EnvironmentID: &p.envID, Status: "ACTIVE", CreatedAt: at}); err != nil {
		t.Fatal(err)
	}
	if _, err := q.InsertDeploymentRequest(ctx, store.InsertDeploymentRequestParams{ID: ids.New().String(), ApplicationName: "acme-site", Version: "1",
		EnvironmentID: &p.envID, ProjectID: &named, QualityGate: "MET", DeploymentID: &dep, CreatedAt: at}); err != nil {
		t.Fatal(err)
	}
	c, _ := newChecker(p.pool, &fakeReader{ok: true, services: []domain.LabelledService{p.serving("acme-site", p.host, "")}})
	c.Projects = &projects.Directory{Pool: p.pool}
	clash := []string{"the " + p.envName + " host `" + p.host + "` is claimed by both acme-site and new-site"}
	for project, want := range map[string][]string{
		"nodes":  nil,
		"acme":   clash,
		"p-acme": clash,
		"":       clash, // a new application whose project nobody named
		"nobody": {"the project of this deployment cannot be determined: no project nobody is known, and qits-projects could not be asked"},
	} {
		res, err := c.Check(ctx, "new-site", project, p.declaration(""))
		if err != nil {
			t.Fatal(err)
		}
		t.Run("project "+project, func(t *testing.T) { eq(t, res.Problems, want) })
	}
}

// A service of which the runtime says nothing: its host is the one of its last deployment, and one without any is a
// refusal of every host, but not in another environment.
func TestClashWithAServiceOfWhichNothingIsSaid(t *testing.T) {
	p := newPreflight(t)
	elsewhere := createEnvironment(t, p.pool, p.envName+"-2", false)
	reader := &fakeReader{ok: true, unsaid: []domain.UnknownService{{Service: p.envName + "-dark", Application: p.envID + ":dark", Dark: true}}}
	c, _ := newChecker(p.pool, reader)
	clash := func(envID, host string) string {
		return c.Clash(context.Background(), routed(envID, p.envName, "new", host))
	}
	assertRefused(t, clash(p.envID, "free"), "it is not known which host "+p.envName+"-dark has")
	if got := clash(elsewhere, "free"); got != "" {
		t.Errorf("another environment: %s", got)
	}
	if _, err := p.pool.Exec(context.Background(), `INSERT INTO pd_deployment (id, application_name, environment_id, status, browser_host, created_at)
		VALUES ($1, 'dark', $2, 'ACTIVE', $3, now())`, ids.New().String(), p.envID, p.host); err != nil {
		t.Fatal(err)
	}
	if got := clash(p.envID, "free"); got != "" {
		t.Errorf("a free host: %s", got)
	}
	assertRefused(t, clash(p.envID, p.host), "is claimed by both")
}
