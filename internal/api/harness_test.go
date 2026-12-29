package api

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/deploy"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/egress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/feed"
	"qits.wohlben.eu/qits-deployments-goservice/internal/hostclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/projects"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicedge"
	"qits.wohlben.eu/qits-deployments-goservice/internal/reads"
	"qits.wohlben.eu/qits-deployments-goservice/internal/settings"
	"qits.wohlben.eu/qits-deployments-goservice/internal/splitcheck"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/internal/topology"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

// --- a fake idp that mints tokens the real auth.Validator checks -------------------------------

type fakeIdp struct {
	server *httptest.Server
	key    *rsa.PrivateKey
	issuer string
}

func newFakeIdp(t *testing.T) *fakeIdp {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeIdp{key: key}
	mux := http.NewServeMux()
	f.server = httptest.NewServer(mux)
	t.Cleanup(f.server.Close)
	f.issuer = f.server.URL + "/idp"
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"issuer": f.issuer, "jwks_uri": f.server.URL + "/jwks"})
	})
	mux.HandleFunc("/jwks", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]string{{
			"kty": "RSA", "kid": "k1", "use": "sig",
			"n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
			"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
		}}})
	})
	return f
}

func (f *fakeIdp) validator() *auth.Validator {
	return &auth.Validator{IdpURL: f.server.URL}
}

// mint signs a token for subject with groups, addressed to audience.
func (f *fakeIdp) mint(t *testing.T, subject, audience string, groups ...string) string {
	t.Helper()
	return f.mintAs(t, auth.Claims{RegisteredClaims: jwt.RegisteredClaims{Subject: subject, Audience: jwt.ClaimStrings{audience}}, Groups: groups})
}

// mintAs signs a token with these claims. The issuer and the times are its own, but for an end that is given.
func (f *fakeIdp) mintAs(t *testing.T, claims auth.Claims) string {
	t.Helper()
	claims.Issuer = f.issuer
	claims.IssuedAt = jwt.NewNumericDate(time.Now())
	if claims.ExpiresAt == nil {
		claims.ExpiresAt = jwt.NewNumericDate(time.Now().Add(time.Hour))
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	tok.Header["kid"] = "k1"
	s, err := tok.SignedString(f.key)
	if err != nil {
		t.Fatal(err)
	}
	return "Bearer " + s
}

// --- fakes for the api's own interfaces ------------------------------------------------------

type fakeSplitChecker struct {
	result splitcheck.Result
	err    error
	calls  int
}

func (f *fakeSplitChecker) Latest() (splitcheck.Result, error) {
	f.calls++
	return f.result, f.err
}

type fakeHostChecker struct {
	resp      hostclaims.CheckResponse
	err       error
	gotRepo   string
	gotProj   string
	gotDecl   string
	callCount int
}

func (f *fakeHostChecker) Check(_ context.Context, repository, project, declaration string) (hostclaims.CheckResponse, error) {
	f.callCount++
	f.gotRepo, f.gotProj, f.gotDecl = repository, project, declaration
	return f.resp, f.err
}

// scriptedRunner answers docker argv from a table keyed by the joined argv prefix; anything else
// exits 1.
type scriptedRunner struct {
	answers map[string]swarm.CmdResult
	calls   []string
}

func (r *scriptedRunner) Run(_ context.Context, _ []string, _ string, _ string, args ...string) (swarm.CmdResult, error) {
	joined := strings.Join(args, " ")
	r.calls = append(r.calls, joined)
	for prefix, res := range r.answers {
		if strings.HasPrefix(joined, prefix) {
			return res, nil
		}
	}
	return swarm.CmdResult{ExitCode: 1, Stderr: "not scripted"}, nil
}

// --- the server ------------------------------------------------------------------------------

type harness struct {
	h      *Handlers
	mux    http.Handler
	pool   *db.Pool
	split  *fakeSplitChecker
	hosts  *fakeHostChecker
	runner *scriptedRunner
}

func migratedPool(t *testing.T) *db.Pool {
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
	if _, err := pool.Exec(ctx, `TRUNCATE pd_service_link, pd_service, pd_environment, pd_deployment, pd_deployment_request,
		pd_owed_release, pd_resource, pd_setting, pd_decommission CASCADE`); err != nil {
		t.Fatal(err)
	}
	return pool
}

func closedPool(t *testing.T) *db.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.Open(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	pool.Close()
	return pool
}

// selfInspect is how the driver asks docker which service it runs as.
const selfInspect = `inspect --format {{index .Config.Labels "com.docker.swarm.service.name"}}`

// newHarness builds every service over pool, with the optional routes registered. validator nil
// with disableAuth true is the test posture; a validator enforces bearers.
func newHarness(t *testing.T, pool *db.Pool, validator *auth.Validator, disableAuth bool) *harness {
	t.Helper()
	runner := &scriptedRunner{answers: map[string]swarm.CmdResult{"service ls": {ExitCode: 0}, selfInspect: {Stdout: "dev-qits-deployments-goservice"}}}
	driver := swarm.NewDriver(swarm.Config{}, runner)
	split := &fakeSplitChecker{result: splitcheck.Result{Ok: true}}
	hosts := &fakeHostChecker{}
	endpointsSvc := &endpoints.Service{Pool: pool}
	h := &Handlers{
		Validator:    validator,
		DisableAuth:  disableAuth,
		Topology:     &topology.Service{Pool: pool},
		Settings:     &settings.Service{Pool: pool},
		Reads:        &reads.Service{Pool: pool, Projects: &projects.Directory{Pool: pool}},
		HostChecker:  hosts,
		SplitChecker: split,
		Deploy:       deploy.NewEngine(&deploy.Engine{Pool: pool, Endpoints: endpointsSvc, PlatformDomain: "example.test"}),
		Egress:       &egress.Service{Pool: pool},
		PublicClaims: &publicclaims.Service{Pool: pool},
		Endpoints:    endpointsSvc,
		PublicEdge:   &publicedge.Service{Declared: endpointsSvc.PlatformPaths},
		Driver:       driver,
		Live:         feed.New(t.Context(), pool, func(context.Context, string) string { return "" }, nil),
	}
	mux, _ := h.RouteSet()
	return &harness{h: h, mux: mux, pool: pool, split: split, hosts: hosts, runner: runner}
}

// call sends a request carrying raw body (nil for none) and a header set.
func call(t *testing.T, h http.Handler, method, path string, body []byte, header http.Header) *httptest.ResponseRecorder {
	t.Helper()
	var req *http.Request
	if body == nil {
		req = httptest.NewRequest(method, path, nil)
	} else {
		req = httptest.NewRequest(method, path, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range header {
		req.Header[k] = v
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func bearer(token string) http.Header {
	return http.Header{"Authorization": []string{token}}
}

func decode[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
		t.Fatalf("decode %s: %v", rec.Body.String(), err)
	}
	return v
}

func message(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	return decode[map[string]string](t, rec)["message"]
}

var errBoom = errors.New("boom")

func newReq(r route) *http.Request {
	var req *http.Request
	if r.body != "" {
		req = httptest.NewRequest(r.method, r.path, strings.NewReader(r.body))
	} else {
		req = httptest.NewRequest(r.method, r.path, nil)
	}
	return req
}

func httptestRecorder() *httptest.ResponseRecorder { return httptest.NewRecorder() }

func wantHTTP(t *testing.T, err error, status int) {
	t.Helper()
	var he *domain.HTTPError
	if !errors.As(err, &he) || he.Status != status {
		t.Fatalf("want HTTP %d, got %v", status, err)
	}
}

// createdEnvironment is the stored id of the environment that rec answers, which the answer itself
// does not have: a door takes it all the same.
func createdEnvironment(t *testing.T, pool *db.Pool, rec *httptest.ResponseRecorder) string {
	t.Helper()
	answer := decode[struct{ Environment map[string]any }](t, rec).Environment
	name, _ := answer["name"].(string)
	env, err := store.New(pool).GetEnvironmentByName(context.Background(), name)
	if err != nil {
		t.Fatalf("%s: %v", rec.Body, err)
	}
	if _, ok := answer["id"]; ok || strings.Contains(rec.Body.String(), env.ID) {
		t.Errorf("the answer has the environment's id: %s", rec.Body)
	}
	return env.ID
}
