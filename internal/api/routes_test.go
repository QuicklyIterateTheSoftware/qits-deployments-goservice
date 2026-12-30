package api

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/hostclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/splitcheck"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm/swarmtest"
	"qits.wohlben.eu/qits-deployments-goservice/internal/topology"
	"qits.wohlben.eu/qits-integrations-golib/httpx"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// Every door's handler, for its success answer and its error mapping. Auth is off here (the guard
// tests cover it), so the handlers run against the database directly.

// TestEveryDoorMapsAFailingStoreTo500 drives each door against a closed pool: whatever the
// service answers with is a database error, and the handler must hand it to WriteError as a 500
// carrying the error text, rather than writing a success.
func TestEveryDoorMapsAFailingStoreTo500(t *testing.T) {
	hh := newHarness(t, closedPool(t), nil, true)
	hh.split.err = errBoom
	hh.hosts.err = errBoom
	notStore := map[string]int{
		// Whoever announces a release asks again after a 503 (qits-5297).
		"POST /deployments/api/events/software-released": http.StatusServiceUnavailable,
		// The resolver doors read what runs, not the store.
		"GET /deployments/api/resolver-drift":        http.StatusOK,
		"POST /deployments/api/resolver-drift/align": http.StatusAccepted,
		// It names no project; TestTheLiveStreamOfAFailingStore does.
		"GET /deployments/api/live": http.StatusBadRequest,
		// Without an engine that has a runtime every service is at home in Docker.
		"GET /deployments/api/service-homes":                        http.StatusOK,
		"GET /deployments/api/applications/env:app/home/comparison": http.StatusConflict,
		"PUT /deployments/api/applications/env:app/home":            http.StatusConflict,
		"POST /deployments/api/applications/env:app/move":           http.StatusConflict,
	}
	for _, r := range routes() {
		want, ok := notStore[r.method+" "+strings.SplitN(r.path, "?", 2)[0]]
		if !ok {
			want = http.StatusInternalServerError
		}
		var body []byte
		if r.body != "" {
			body = []byte(r.body)
		}
		rec := call(t, hh.mux, r.method, r.path, body, nil)
		if rec.Code != want {
			t.Errorf("%s %s = %d %s, want %d", r.method, r.path, rec.Code, rec.Body, want)
			continue
		}
		if want == http.StatusInternalServerError && message(t, rec) == "" {
			t.Errorf("%s %s: a 500 carries a message", r.method, r.path)
		}
	}
}

// TestBodiesThatAreNotJSONAre400 covers decodeJSON's refusals on every door that reads a body.
func TestBodiesThatAreNotJSONAre400(t *testing.T) {
	hh := newHarness(t, migratedPool(t), nil, true)
	bodied := []struct {
		method, path string
		emptyOK      bool
	}{
		{"POST", "/deployments/api/environments", false},
		{"PATCH", "/deployments/api/environments/x", true},
		{"PUT", "/deployments/api/services/svc", true},
		{"PUT", "/deployments/api/settings/app/dev/KEY", false},
		{"POST", "/deployments/api/host-claims/check", false},
		{"POST", "/deployments/api/events/software-released", false},
		{"POST", "/deployments/api/deployment-requests/x/decline", true},
		{"PUT", "/deployments/api/deployment-requests/x/auto-resolve", false},
		{"POST", "/deployments/api/applications/env:app/scale", false},
		{"PUT", "/deployments/api/applications/env:app/home", false},
		{"POST", "/deployments/api/applications/env:app/move", false},
		{"POST", "/deployments/api/applications/env:app/rollback", false},
		{"POST", "/deployments/api/applications/env:app/decommission", true},
	}
	for _, b := range bodied {
		if rec := call(t, hh.mux, b.method, b.path, []byte(`{not json`), nil); rec.Code != http.StatusBadRequest {
			t.Errorf("%s %s with broken JSON = %d %s, want 400", b.method, b.path, rec.Code, rec.Body)
		}
		if b.emptyOK {
			continue
		}
		for _, empty := range [][]byte{nil, []byte("   ")} {
			if rec := call(t, hh.mux, b.method, b.path, empty, nil); rec.Code != http.StatusBadRequest {
				t.Errorf("%s %s with an empty body = %d %s, want 400", b.method, b.path, rec.Code, rec.Body)
			}
		}
	}
}

type failingBody struct{}

func (failingBody) Read([]byte) (int, error) { return 0, errBoom }

// Why a body could not be read, as callers know it.
func TestABodyThatCannotBeRead(t *testing.T) {
	hh := newHarness(t, migratedPool(t), nil, true)
	send := func(body io.Reader) string {
		rec := httptest.NewRecorder()
		hh.mux.ServeHTTP(rec, httptest.NewRequest("PUT", "/deployments/api/settings/app/dev/KEY", body))
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%d %s", rec.Code, rec.Body)
		}
		return message(t, rec)
	}
	for want, body := range map[string]io.Reader{
		"could not read request body: boom": failingBody{},
		"request body is required":          strings.NewReader(" "),
		"invalid JSON body: json: cannot unmarshal number into Go struct field PutSettingRequest.value of type string": strings.NewReader(`{"value":1}`),
		"invalid JSON body: unexpected end of JSON input":                                                              strings.NewReader(`{`),
	} {
		if got := send(body); got != want {
			t.Errorf("%q, want %q", got, want)
		}
	}
}

// A refusal whose status the operation has no answer for is a 500 that says the same.
func TestARefusalTheDocumentLacksIsA500(t *testing.T) {
	hh := newHarness(t, migratedPool(t), nil, true)
	hh.hosts.err = domain.Conflict("taken")
	rec := call(t, hh.mux, "POST", "/deployments/api/host-claims/check", []byte(`{"repository":"r","declaration":""}`), nil)
	if rec.Code != http.StatusInternalServerError || message(t, rec) != "taken" {
		t.Errorf("%d %s", rec.Code, rec.Body)
	}
}

// --- topology, settings, reads: success shapes --------------------------------------------------

func TestTopologyAndReadDoorsAnswerTheirEnvelopes(t *testing.T) {
	hh := newHarness(t, migratedPool(t), nil, true)
	m := hh.mux
	rec := call(t, m, "POST", "/deployments/api/environments", []byte(`{"name":"rt-env"}`), nil)
	envID := createdEnvironment(t, hh.pool, rec)

	steps := []struct {
		method, path, body string
		want               int
		key                string // the envelope key the answer carries
	}{
		{"GET", "/deployments/api/environments", "", 200, "environments"},
		{"GET", "/deployments/api/environments/" + envID, "", 200, "environment"},
		{"PATCH", "/deployments/api/environments/" + envID, "", 200, "environment"},
		{"PUT", "/deployments/api/services/rt-svc", `{"availableOnEnv":true,"environmentIds":["` + envID + `"]}`, 201, "service"},
		{"PUT", "/deployments/api/services/rt-svc", `{"availableOnEnv":true,"environmentIds":["` + envID + `"]}`, 200, "service"},
		{"GET", "/deployments/api/environments/" + envID + "/links", "", 200, "services"},
		{"GET", "/deployments/api/services", "", 200, "services"},
		{"GET", "/deployments/api/applications", "", 200, "applications"},
		{"GET", "/deployments/api/deployments?environmentId=" + envID, "", 200, "deployments"},
		{"GET", "/deployments/api/applications/" + envID + ":rt-svc/decommissions", "", 200, "decommissions"},
		{"GET", "/deployments/api/claims/databases", "", 200, "claims"},
		{"GET", "/deployments/api/claims/idp-clients", "", 200, "claims"},
		{"GET", "/deployments/api/claims/toggles", "", 200, "claims"},
		{"GET", "/deployments/api/pins", "", 200, "pins"},
		{"GET", "/deployments/api/repositories/rt-svc/active", "", 200, "repository"},
		{"GET", "/deployments/api/repositories/rt-svc/active?project=qits", "", 200, "repository"},
		{"PUT", "/deployments/api/settings/rt-svc/rt-env/RT_KEY", `{"value":"v"}`, 200, "key"},
		{"GET", "/deployments/api/settings?application=rt-svc&environment=rt-env", "", 200, "settings"},
		{"GET", "/deployments/api/settings/preview/rt-svc/rt-env?extras=include", "", 200, "added"},
		{"DELETE", "/deployments/api/settings/rt-svc/rt-env/RT_KEY", "", 204, ""},
		{"DELETE", "/deployments/api/services/rt-svc", "", 204, ""},
		{"DELETE", "/deployments/api/environments/" + envID, "", 204, ""},
	}
	for _, s := range steps {
		var body []byte
		if s.body != "" {
			body = []byte(s.body)
		}
		rec := call(t, m, s.method, s.path, body, nil)
		if rec.Code != s.want {
			t.Fatalf("%s %s = %d %s, want %d", s.method, s.path, rec.Code, rec.Body, s.want)
		}
		if s.key != "" {
			if _, ok := decode[map[string]any](t, rec)[s.key]; !ok {
				t.Fatalf("%s %s answers no %q: %s", s.method, s.path, s.key, rec.Body)
			}
		}
	}
}

func TestDomainErrorsKeepTheirStatusThroughEveryDoor(t *testing.T) {
	hh := newHarness(t, migratedPool(t), nil, true)
	for _, c := range []struct {
		method, path, body string
		want               int
	}{
		{"POST", "/deployments/api/environments", `{"name":"Evil Name"}`, 400},
		{"GET", "/deployments/api/environments/nope", "", 404},
		{"PATCH", "/deployments/api/environments/nope", `{}`, 404},
		{"DELETE", "/deployments/api/environments/nope", "", 404},
		{"GET", "/deployments/api/environments/nope/links", "", 404},
		{"PUT", "/deployments/api/services/Bad_Name", `{}`, 400},
		{"DELETE", "/deployments/api/services/nope", "", 404},
		{"GET", "/deployments/api/settings?application=Bad_App", "", 400},
		{"PUT", "/deployments/api/settings/app/dev/QITS_TRUST_ANCHORS", `{"value":"pem"}`, 400},
		{"DELETE", "/deployments/api/settings/app/dev/NONE", "", 404},
		{"GET", "/deployments/api/settings/preview/app/dev?extras=sometimes", "", 400},
		{"GET", "/deployments/api/deployments", "", 400},
		{"GET", "/deployments/api/applications/not-an-id/decommissions", "", 400},
		{"GET", "/deployments/api/repositories/%20/active", "", 400},
		{"GET", "/deployments/api/repositories/rt-svc/active?project=", "", 400},
		{"POST", "/deployments/api/events/software-released", `{"repoId":"","version":"1"}`, 400},
		{"GET", "/deployments/api/deployment-requests", "", 400},
		{"GET", "/deployments/api/deployment-requests/nope", "", 404},
		{"POST", "/deployments/api/deployment-requests/nope/approve", "", 404},
		{"POST", "/deployments/api/deployment-requests/nope/decline", `{"note":"no"}`, 404},
		{"PUT", "/deployments/api/deployment-requests/nope/auto-resolve", `{}`, 400},
		{"PUT", "/deployments/api/deployment-requests/nope/auto-resolve", `{"toggle":"new-ui","value":true}`, 404},
		{"DELETE", "/deployments/api/deployment-requests/nope/auto-resolve", "", 404},
		{"POST", "/deployments/api/applications/env:app/scale", `{}`, 400},
		{"POST", "/deployments/api/applications/env:app/restart", "", 404},
		{"POST", "/deployments/api/applications/env:app/start", "", 404},
		{"POST", "/deployments/api/applications/env:app/redeploy", "", 404},
		{"POST", "/deployments/api/applications/env:app/rollback", `{"version":"","reason":"r"}`, 400},
		{"POST", "/deployments/api/applications/env:app/retire", "", 404},
		{"POST", "/deployments/api/applications/env:app/decommission", "", 404},
	} {
		var body []byte
		if c.body != "" {
			body = []byte(c.body)
		}
		rec := call(t, hh.mux, c.method, c.path, body, nil)
		if rec.Code != c.want {
			t.Errorf("%s %s = %d %s, want %d", c.method, c.path, rec.Code, rec.Body, c.want)
			continue
		}
		if rec.Header().Get("Content-Type") != "application/json" || message(t, rec) == "" {
			t.Errorf("%s %s: the error envelope is JSON with a message: %s", c.method, c.path, rec.Body)
		}
	}
}

// --- host claims, split check, resolver drift ---------------------------------------------------

func TestTheHostClaimCheckDoor(t *testing.T) {
	hh := newHarness(t, migratedPool(t), nil, true)
	hh.hosts.resp = hostclaims.CheckResponse{}
	rec := call(t, hh.mux, "POST", "/deployments/api/host-claims/check", []byte(`{"repository":"  repo-a ","declaration":"hosts: []"}`), nil)
	if rec.Code != http.StatusOK || hh.hosts.gotRepo != "repo-a" || hh.hosts.gotDecl != "hosts: []" {
		t.Fatalf("check = %d %s, repo %q decl %q", rec.Code, rec.Body, hh.hosts.gotRepo, hh.hosts.gotDecl)
	}
	rec = call(t, hh.mux, "POST", "/deployments/api/host-claims/check", []byte(`{"repository":"repo-a","project":" acme ","declaration":""}`), nil)
	if rec.Code != http.StatusOK || hh.hosts.gotProj != "acme" {
		t.Fatalf("check = %d %s, project %q", rec.Code, rec.Body, hh.hosts.gotProj)
	}
	shape := `the body must be {"repository":"<name>","declaration":"<deployments.yml>"}`
	for _, body := range []string{`{"declaration":"x"}`, `{"repository":"  ","declaration":"x"}`, `{"repository":"r"}`, `[1]`} {
		rec := call(t, hh.mux, "POST", "/deployments/api/host-claims/check", []byte(body), nil)
		if rec.Code != http.StatusBadRequest || message(t, rec) != shape {
			t.Errorf("body %s = %d %s", body, rec.Code, rec.Body)
		}
	}
	hh.hosts.err = domain.ServiceUnavailable("no labels")
	if rec := call(t, hh.mux, "POST", "/deployments/api/host-claims/check", []byte(`{"repository":"r","declaration":""}`), nil); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("a checker refusal keeps its status: %d", rec.Code)
	}
}

// PdSplitCheckTest: the door answers 503 before the first check, then the last result without
// running a check itself.
func TestTheSplitCheckDoorAnswers503BeforeTheFirstCheckAndThenTheLastResult(t *testing.T) {
	hh := newHarness(t, migratedPool(t), nil, true)
	hh.split.err = domain.ServiceUnavailable("no split check has run yet")
	if rec := call(t, hh.mux, "GET", "/deployments/api/split-check", nil, nil); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("before the first check = %d", rec.Code)
	}
	hh.split.result, hh.split.err = splitcheck.Result{Bridged: []splitcheck.Bridged{{Service: "s"}}}, nil
	rec := call(t, hh.mux, "GET", "/deployments/api/split-check", nil, nil)
	if rec.Code != http.StatusOK || len(decode[splitcheck.Result](t, rec).Bridged) != 1 {
		t.Fatalf("after = %d %s", rec.Code, rec.Body)
	}
	if hh.split.calls != 2 {
		t.Fatalf("each read asks Latest once: %d", hh.split.calls)
	}
}

// PdResolverAlignTest.
func TestTheResolverDoors(t *testing.T) {
	hh := newHarness(t, migratedPool(t), nil, true)
	rec := call(t, hh.mux, "GET", "/deployments/api/resolver-drift", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("drift = %d %s", rec.Code, rec.Body)
	}
	rec = call(t, hh.mux, "POST", "/deployments/api/resolver-drift/align", nil, nil)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("align = %d %s", rec.Code, rec.Body)
	}
	// Without an engine the report still answers; nothing is queued.
	hh.h.Deploy = nil
	mux, _ := hh.h.RouteSet()
	if rec := call(t, mux, "POST", "/deployments/api/resolver-drift/align", nil, nil); rec.Code != http.StatusAccepted {
		t.Fatalf("align without an engine = %d", rec.Code)
	}

	// qits-4769: one of the services may be the deployer's own while nobody told it which.
	silent := newHarness(t, hh.pool, nil, true)
	silent.h.Driver.Cfg.Self = ""
	if rec := call(t, silent.mux, "POST", "/deployments/api/resolver-drift/align", nil, nil); rec.Code != http.StatusBadGateway {
		t.Fatalf("align without its own name = %d %s", rec.Code, rec.Body)
	}

	// A runtime that hands out no resolvers answers 503 on both.
	hh.docker.Control.Set(func() { hh.docker.Control.Down = true })
	for _, c := range []struct{ method, path string }{{"GET", "/deployments/api/resolver-drift"}, {"POST", "/deployments/api/resolver-drift/align"}} {
		if rec := call(t, hh.mux, c.method, c.path, nil, nil); rec.Code != http.StatusServiceUnavailable {
			t.Errorf("%s %s without resolvers = %d", c.method, c.path, rec.Code)
		}
	}
}

// --- egress grants and public claims ------------------------------------------------------------

func TestTheTableDoorsAndThePublicClaimsETag(t *testing.T) {
	hh := newHarness(t, migratedPool(t), nil, true)
	if rec := call(t, hh.mux, "GET", "/deployments/api/egress-grants", nil, nil); rec.Code != http.StatusOK {
		t.Fatalf("egress = %d %s", rec.Code, rec.Body)
	}
	rec := call(t, hh.mux, "GET", "/deployments/api/public-claims", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("public claims = %d %s", rec.Code, rec.Body)
	}
	etag := rec.Header().Get("ETag")
	if etag == "" || !strings.HasPrefix(etag, `"`) {
		t.Fatalf("ETag = %q", etag)
	}
	rec = call(t, hh.mux, "GET", "/deployments/api/public-claims", nil, http.Header{"If-None-Match": []string{etag}})
	if rec.Code != http.StatusNotModified || rec.Body.Len() != 0 {
		t.Fatalf("a matching If-None-Match = %d %q", rec.Code, rec.Body)
	}
	rec = call(t, hh.mux, "GET", "/deployments/api/public-claims", nil, http.Header{"If-None-Match": []string{`"stale"`}})
	if rec.Code != http.StatusOK {
		t.Fatalf("a stale If-None-Match = %d", rec.Code)
	}
}

func TestGetEgressGrantsReturnsProbeAndTokenMetadata(t *testing.T) {
	hh := newHarness(t, migratedPool(t), nil, true)
	ctx := context.Background()
	envRec := call(t, hh.mux, "POST", "/deployments/api/environments", []byte(`{"name":"dev"}`), nil)
	if envRec.Code != http.StatusCreated {
		t.Fatalf("create env = %d %s", envRec.Code, envRec.Body)
	}
	envID := createdEnvironment(t, hh.pool, envRec)
	ver := "2026.1228.100000"
	now := time.Now().UTC()
	if err := store.New(hh.pool).UpsertEgressDeclaration(ctx, store.UpsertEgressDeclarationParams{
		ID: "qits-dns@" + ver, ApplicationName: "qits-dns", Version: ver, ReadAt: now,
		Routes: []byte(`[{"name":"hetzner","target":"https://api.hetzner.cloud","secret":"HETZNER_DNS","inject":"bearer","methods":["GET"],"probe":"/v1/zones?per_page=1","token":{"provider":"hetzner","description":"DNS","url":"https://console.hetzner.cloud/"}}]`),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.New(hh.pool).InsertDeployment(ctx, store.InsertDeploymentParams{
		ID: ids.New().String(), ApplicationName: "qits-dns", EnvironmentID: &envID, Version: &ver, Status: "ACTIVE", CreatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	rec := call(t, hh.mux, "GET", "/deployments/api/egress-grants", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("egress = %d %s", rec.Code, rec.Body)
	}
	body := rec.Body.String()
	for _, want := range []string{
		`"probe":"/v1/zones?per_page=1"`,
		`"provider":"hetzner"`,
		`"description":"DNS"`,
		`"url":"https://console.hetzner.cloud/"`,
		`"projectSlug":null`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("response %s lacks %s", body, want)
		}
	}
}

// --- the intake, requests and levers --------------------------------------------------------------

// PdCausationTest: the cause the caller acted under travels from the header into the rows the
// call writes (shown on the environment write, which stamps synchronously), and the intake
// accepts it.
func TestTheCausationHeaderReachesTheRowsTheCallWrites(t *testing.T) {
	hh := newHarness(t, migratedPool(t), nil, true)
	m := httpx.Middleware(hh.mux)
	cause := ids.New().String()
	hdr := http.Header{httpx.HeaderCausation: []string{cause}}
	if rec := call(t, m, "POST", "/deployments/api/environments", []byte(`{"name":"cause-tier"}`), hdr); rec.Code != http.StatusCreated {
		t.Fatalf("create = %d %s", rec.Code, rec.Body)
	}
	var got *string
	if err := hh.pool.QueryRow(context.Background(), `SELECT causation_id::text FROM pd_environment WHERE name = 'cause-tier'`).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got == nil || *got != cause {
		t.Fatalf("causation_id = %v, want %s", got, cause)
	}
	if rec := call(t, m, "POST", "/deployments/api/environments", []byte(`{"name":"cause-bare"}`), nil); rec.Code != http.StatusCreated {
		t.Fatal(rec.Body)
	}
	if err := hh.pool.QueryRow(context.Background(), `SELECT causation_id::text FROM pd_environment WHERE name = 'cause-bare'`).Scan(&got); err != nil || got != nil {
		t.Fatalf("a call with no header is rootless: %v %v", got, err)
	}
	for _, h := range []http.Header{hdr, nil} {
		if rec := call(t, m, "POST", "/deployments/api/events/software-released", []byte(`{"repoId":"cause-repo","version":"2026.903.193059"}`), h); rec.Code != http.StatusAccepted {
			t.Fatalf("intake = %d %s", rec.Code, rec.Body)
		}
	}
}

type seeded struct {
	envID, active, held, other string
}

func seed(t *testing.T, hh *harness) seeded {
	t.Helper()
	ctx := context.Background()
	q := store.New(hh.pool)
	envID := ids.New().String()
	if _, err := q.InsertEnvironment(ctx, store.InsertEnvironmentParams{ID: envID, Name: "lev", Network: "qits-env-lev", Designated: true, CreatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	dep := func(app, status, version string, container *string) string {
		id := ids.New().String()
		if _, err := q.InsertDeployment(ctx, store.InsertDeploymentParams{
			ID: id, ApplicationName: app, EnvironmentID: &envID, Status: status, Version: &version, ContainerName: container, CreatedAt: time.Now(),
		}); err != nil {
			t.Fatal(err)
		}
		return id
	}
	container := "lev-lev-app"
	dep("lev-app", "DECOMMISSIONED", "2026.1.0", &container)
	active := dep("lev-app", "ACTIVE", "2026.2.0", &container)
	dep("lev-gone", "FAILED", "2026.1.0", nil)
	repo := "lev-repo"
	req := func(app, version string, hold bool, depID *string) string {
		id := ids.New().String()
		if _, err := q.InsertDeploymentRequest(ctx, store.InsertDeploymentRequestParams{
			ID: id, ApplicationName: app, Version: version, EnvironmentID: &envID, RepoID: &repo,
			QualityGate: "UNMET", CreatedAt: time.Now(), DeployHold: hold, DeploymentID: depID,
		}); err != nil {
			t.Fatal(err)
		}
		return id
	}
	req("lev-app", "2026.2.0", false, &active)
	held := req("lev-held", "2026.3.0", true, nil)
	other := req("lev-declined", "2026.3.0", true, nil)
	return seeded{envID: envID, active: active, held: held, other: other}
}

func TestTheRequestAndLeverDoorsAnswerOnSuccess(t *testing.T) {
	hh := newHarness(t, migratedPool(t), nil, true)
	s := seed(t, hh)
	app := s.envID + ":lev-app"
	for _, c := range []struct {
		method, path, body string
		want               int
	}{
		{"GET", "/deployments/api/deployment-requests?environmentId=" + s.envID + "&includeVariants=TRUE", "", 200},
		{"GET", "/deployments/api/deployment-requests/" + s.held, "", 200},
		{"POST", "/deployments/api/deployment-requests/" + s.held + "/approve", "", 200},
		{"POST", "/deployments/api/deployment-requests/" + s.other + "/decline", "", 200},
		{"POST", "/deployments/api/applications/" + app + "/scale", `{"replicas":0}`, 202},
		{"POST", "/deployments/api/applications/" + app + "/restart", "", 202},
		{"POST", "/deployments/api/applications/" + app + "/start", "", 202},
		{"POST", "/deployments/api/applications/" + app + "/redeploy", "", 202},
		{"POST", "/deployments/api/applications/" + app + "/rollback", `{"version":"2026.1.0","reason":"the new one is broken"}`, 202},
		{"POST", "/deployments/api/applications/" + app + "/retire", "", 202},
		{"POST", "/deployments/api/applications/" + s.envID + ":lev-gone/decommission", `{"project":"qits","repositories":["lev-gone"]}`, 200},
	} {
		var body []byte
		if c.body != "" {
			body = []byte(c.body)
		}
		rec := call(t, hh.mux, c.method, c.path, body, nil)
		if rec.Code != c.want {
			t.Errorf("%s %s = %d %s, want %d", c.method, c.path, rec.Code, rec.Body, c.want)
		}
	}
}

func TestAnEnvironmentInUseIsNotRenamedThroughTheDoor(t *testing.T) {
	hh := newHarness(t, migratedPool(t), nil, true)
	s := seed(t, hh)
	rec := call(t, hh.mux, "PATCH", "/deployments/api/environments/"+s.envID, []byte(`{"name":"lev-renamed"}`), nil)
	if rec.Code != 409 || !strings.Contains(message(t, rec), "is in use") {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}

func TestAnEnvironmentWhoseServiceStaysIsNotDeletedThroughTheDoor(t *testing.T) {
	hh := newHarness(t, migratedPool(t), nil, true)
	env, err := hh.h.Topology.CreateEnvironment(context.Background(), topology.CreateEnvironmentRequest{Name: "lev"})
	if err != nil {
		t.Fatal(err)
	}
	hh.h.Topology.Driver = hh.h.Driver
	hh.docker.Put("dev-qits-deployments-goservice", &swarmtest.Service{Tasks: "Running", Labels: map[string]string{domain.LabelEnvironment: "another"}})
	hh.docker.Put("lev-svc", &swarmtest.Service{Tasks: "Running", Labels: map[string]string{domain.LabelEnvironment: env.ID}})
	hh.docker.SetScript(func(args []string) (swarmtest.Result, bool) { return swarmtest.Fail("rpc error"), args[1] == "rm" })
	path := "/deployments/api/environments/" + env.ID
	rec := call(t, hh.mux, "DELETE", path, nil, nil)
	if says := message(t, rec); rec.Code != 502 || !strings.Contains(says, "lev-svc") || !strings.Contains(says, "rpc error") {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	if rec := call(t, hh.mux, "GET", path, nil, nil); rec.Code != 200 {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	hh.docker.SetScript(nil)
	if rec := call(t, hh.mux, "DELETE", path, nil, nil); rec.Code != 204 {
		t.Fatalf("asked again: %d %s", rec.Code, rec.Body)
	}
}

func TestADeclineNoteThatIsNotJSONIsRefusedWithTheShape(t *testing.T) {
	hh := newHarness(t, migratedPool(t), nil, true)
	rec := call(t, hh.mux, "POST", "/deployments/api/deployment-requests/x/decline", []byte(`"just text"`), nil)
	if rec.Code != http.StatusBadRequest || !strings.HasPrefix(message(t, rec), `the decline body must be {"note":"<text>"} or absent`) {
		t.Fatalf("decline = %d %s", rec.Code, rec.Body)
	}
	rec = call(t, hh.mux, "POST", "/deployments/api/applications/e:a/decommission", []byte(`{"repositories":"one"}`), nil)
	if rec.Code != http.StatusBadRequest || !strings.HasPrefix(message(t, rec), `the decommission body must be`) {
		t.Fatalf("decommission = %d %s", rec.Code, rec.Body)
	}
	rec = call(t, hh.mux, "POST", "/deployments/api/applications/e:a/rollback", []byte(`[]`), nil)
	if rec.Code != http.StatusBadRequest || !strings.HasPrefix(message(t, rec), `the rollback body must be`) {
		t.Fatalf("rollback = %d %s", rec.Code, rec.Body)
	}
	rec = call(t, hh.mux, "POST", "/deployments/api/applications/e:a/scale", []byte(`{"replicas":"x"}`), nil)
	if rec.Code != http.StatusBadRequest || message(t, rec) != "replicas is required" {
		t.Fatalf("scale = %d %s", rec.Code, rec.Body)
	}
}
