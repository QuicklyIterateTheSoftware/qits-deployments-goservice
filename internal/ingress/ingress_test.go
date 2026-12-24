package ingress

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"qits.wohlben.eu/qits-integrations-golib/auth"
)

const domain = "example.test"

// fakeIdp is the identity provider the gate talks to: discovery, keys, session and token introspection.
type fakeIdp struct {
	*httptest.Server
	key *rsa.PrivateKey
}

func newIdp(t *testing.T) *fakeIdp {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeIdp{key: key}
	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"issuer": f.URL, "jwks_uri": f.URL + "/jwks"})
	})
	mux.HandleFunc("/jwks", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]string{{
			"kty": "RSA", "kid": "k1", "use": "sig",
			"n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
			"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
		}}})
	})
	mux.HandleFunc("/api/sessions/introspect", func(w http.ResponseWriter, r *http.Request) {
		var in struct{ Token string }
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &struct {
			Token *string `json:"token"`
		}{&in.Token})
		if in.Token != "live" {
			http.Error(w, `{"error":"not_found"}`, http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte(`{"userId":"u1","username":"alice","roles":["qits:admin"]}`))
	})
	mux.HandleFunc("/api/tokens/introspect", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"error":"not_found"}`, http.StatusNotFound)
	})
	mux.HandleFunc("/token", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"error":"invalid_client"}`, http.StatusUnauthorized)
	})
	f.Server = httptest.NewServer(mux)
	t.Cleanup(f.Close)
	return f
}

func (f *fakeIdp) jwt(t *testing.T, groups ...string) string {
	t.Helper()
	claims := &auth.Claims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer: f.URL, Subject: "alice", Audience: jwt.ClaimStrings{auth.Audience},
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
		},
		Groups: groups,
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	tok.Header["kid"] = "k1"
	s, err := tok.SignedString(f.key)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// backend answers 200 "reached" and says whether a session was admitted for it.
var backend = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("X-Path", r.URL.Path)
	_, _ = w.Write([]byte("reached"))
})

func gated(t *testing.T, idp *fakeIdp, withSessions, cors bool) http.Handler {
	t.Helper()
	client := &auth.ClientCredentials{ClientID: "self", ClientSecret: "secret"}
	o := Options{
		Gate: &auth.Normalizer{
			Validator: &auth.Validator{IdpURL: idp.URL}, Client: client, IdpURL: idp.URL, Domain: domain,
			RetryWindow: time.Millisecond,
		},
		CORS: cors, Domain: domain,
	}
	if withSessions {
		o.Sessions = &auth.SessionGate{Client: client, IdpURL: idp.URL, Domain: domain, RetryWindow: time.Millisecond}
	}
	return Wrap(backend, o)
}

type req struct {
	method, path string
	header       map[string]string
}

func do(h http.Handler, r req) *httptest.ResponseRecorder {
	if r.method == "" {
		r.method = http.MethodGet
	}
	hr := httptest.NewRequest(r.method, r.path, nil)
	hr.Host = "deployments.qits." + domain
	for k, v := range r.header {
		hr.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, hr)
	return rec
}

const (
	api      = "/deployments/api/environments"
	openapi  = "/deployments/q/openapi"
	swagger  = "/deployments/q/swagger-ui/"
	liveCook = "qits-session=live"
	deadCook = "qits-session=dead"
)

// Port of IngressCallersTest.onlyHealthIsAnonymous; the name source is open too (qits-4992).
func TestOnlyHealthAndTheNamesAreAnonymous(t *testing.T) {
	h := gated(t, newIdp(t), true, false)
	for _, p := range append([]string{"/deployments/api/names", "/deployments/api/names?project=qits", "/deployments/api/public-names?project=public"}, HealthPaths...) {
		if rec := do(h, req{path: p}); rec.Code != 200 {
			t.Errorf("%s: %d", p, rec.Code)
		}
	}
	for _, p := range []string{api, "/deployments/api/names/x", "/deployments/api/names%2Fx", "/deployments/api/public-names/x", "/deployments/api/pins", "/deployments/api/edge-routes/public", "/deployments/q/health/other"} {
		if rec := do(h, req{path: p, header: map[string]string{"Accept": "application/json"}}); rec.Code != 401 {
			t.Errorf("%s: %d, want 401", p, rec.Code)
		}
	}
}

// Port of IngressCallersTest.theBootstrapsJunkBearerProbeStillGets401 and the bearer callers.
func TestBearerGate(t *testing.T) {
	idp := newIdp(t)
	for name, h := range map[string]http.Handler{"with sessions": gated(t, idp, true, false), "without": gated(t, idp, false, false)} {
		for _, p := range []string{api, openapi} {
			if rec := do(h, req{path: p, header: map[string]string{"Authorization": "Bearer " + idp.jwt(t, auth.RoleAdmin)}}); rec.Code != 200 || rec.Body.String() != "reached" {
				t.Errorf("%s: a person's JWT on %s: %d", name, p, rec.Code)
			}
		}
		if rec := do(h, req{path: api, header: map[string]string{"Authorization": "Bearer " + idp.jwt(t, auth.RoleSystem)}}); rec.Code != 200 {
			t.Errorf("%s: a system JWT: %d", name, rec.Code)
		}
		if rec := do(h, req{path: api, header: map[string]string{"Authorization": "Digest realm=x", "Accept": "application/json"}}); rec.Code != 401 {
			t.Errorf("%s: another scheme: %d, want 401", name, rec.Code)
		}
		for credential, why := range map[string]string{
			"Bearer not-a-token":         "junk bearer",
			"Bearer qits_tok_agent-0001": "a token idp refuses",
			"Basic Zm9vOmJhcg==":         "basic credentials idp refuses",
		} {
			// The credential is judged on a session path too: the cookie cannot rescue it.
			for _, p := range []string{api, openapi} {
				hdr := map[string]string{"Authorization": credential, "Cookie": liveCook}
				if rec := do(h, req{path: p, header: hdr}); rec.Code != 401 {
					t.Errorf("%s: %s on %s: %d, want 401", name, why, p, rec.Code)
				}
			}
		}
	}
}

// Port of IngressCallersTest.aSignedInBrowserReadsSwaggerWithItsCookie.
func TestSessionCookieOpensSwaggerButNotTheAPI(t *testing.T) {
	h := gated(t, newIdp(t), true, false)
	for _, p := range []string{openapi, swagger, "/deployments/q/swagger-ui", "/deployments/q/swagger-ui/init.js", "/deployments/q/openapi.json"} {
		if rec := do(h, req{path: p, header: map[string]string{"Cookie": liveCook}}); rec.Code != 200 || rec.Header().Get("X-Path") != p {
			t.Errorf("%s: %d", p, rec.Code)
		}
	}
	if rec := do(h, req{path: api, header: map[string]string{"Cookie": liveCook, "Accept": "application/json"}}); rec.Code != 401 {
		t.Errorf("the API on a cookie alone: %d, want 401", rec.Code)
	}
	if rec := do(h, req{path: "/deployments/q/swagger-uix", header: map[string]string{"Cookie": liveCook, "Accept": "application/json"}}); rec.Code != 401 {
		t.Errorf("a neighbouring path is not a session path: %d", rec.Code)
	}
}

func TestADeadSessionOnASessionPath(t *testing.T) {
	h := gated(t, newIdp(t), true, false)
	// A script is judged by the credential gate: 401 with its challenge.
	rec := do(h, req{path: openapi, header: map[string]string{"Cookie": deadCook, "Accept": "application/json"}})
	if rec.Code != 401 || rec.Header().Get("WWW-Authenticate") == "" {
		t.Errorf("non-browser: %d %v", rec.Code, rec.Header())
	}
	// A browser navigation is sent to the login page by the session gate, its reply replayed.
	rec = do(h, req{path: openapi, header: map[string]string{"Cookie": deadCook, "Sec-Fetch-Mode": "navigate"}})
	if rec.Code != http.StatusFound || !strings.Contains(rec.Header().Get("Location"), "/idp/login?return_host=") {
		t.Errorf("navigation with a dead cookie: %d %q", rec.Code, rec.Header().Get("Location"))
	}
	// A browser fetch gets the session gate's 401 with its body, but not the Bearer challenge.
	rec = do(h, req{path: openapi, header: map[string]string{"Cookie": deadCook, "Sec-Fetch-Mode": "cors"}})
	if rec.Code != 401 || rec.Header().Get("Www-Authenticate") != "" || !strings.Contains(rec.Body.String(), "authentication required") {
		t.Errorf("fetch with a dead cookie: %d %v %q", rec.Code, rec.Header(), rec.Body.String())
	}
}

func TestNoCookieOnASessionPath(t *testing.T) {
	h := gated(t, newIdp(t), true, false)
	rec := do(h, req{path: swagger, header: map[string]string{"Accept": "text/html,application/xhtml+xml"}})
	if rec.Code != http.StatusFound || !strings.Contains(rec.Header().Get("Location"), "return_path=") {
		t.Errorf("a browser without a cookie goes to login: %d %q", rec.Code, rec.Header().Get("Location"))
	}
	if rec := do(h, req{path: swagger, header: map[string]string{"Accept": "application/json"}}); rec.Code != 401 {
		t.Errorf("a script without a cookie: %d", rec.Code)
	}
}

func TestGateWithoutSessionsKnowsNoCookies(t *testing.T) {
	h := gated(t, newIdp(t), false, false)
	if rec := do(h, req{path: openapi, header: map[string]string{"Cookie": liveCook, "Accept": "application/json"}}); rec.Code != 401 {
		t.Errorf("a cookie without a session gate: %d", rec.Code)
	}
	if rec := do(h, req{path: HealthPaths[2]}); rec.Code != 200 {
		t.Errorf("health stays anonymous: %d", rec.Code)
	}
}

func TestWrapWithoutAGateIsTransparent(t *testing.T) {
	h := Wrap(backend, Options{})
	if rec := do(h, req{path: api}); rec.Code != 200 || rec.Body.String() != "reached" {
		t.Errorf("%d", rec.Code)
	}
	if rec := do(h, req{path: api, header: map[string]string{"Origin": "https://landing.qits." + domain}}); rec.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Errorf("CORS off must add no headers: %v", rec.Header())
	}
	// Sessions without a Gate are not wired: only a Gate installs the credential check.
	h = Wrap(backend, Options{Sessions: &auth.SessionGate{}})
	if rec := do(h, req{path: api}); rec.Code != 200 {
		t.Errorf("sessions alone: %d", rec.Code)
	}
}

// Port of IngressCallersTest.theLandingPageReadsWithAPersonsJwt: CORS in front of the gate.
func TestCORSOnly(t *testing.T) {
	origin := "https://landing.qits." + domain
	h := Wrap(backend, Options{CORS: true, Domain: domain})
	pre := do(h, req{method: http.MethodOptions, path: api, header: map[string]string{
		"Origin": origin, "Access-Control-Request-Method": "GET", "Access-Control-Request-Headers": "authorization",
	}})
	if pre.Code != http.StatusNoContent || pre.Header().Get("Access-Control-Allow-Origin") != origin {
		t.Errorf("preflight: %d %v", pre.Code, pre.Header())
	}
	read := do(h, req{path: api, header: map[string]string{"Origin": origin}})
	if read.Code != 200 || read.Header().Get("Access-Control-Allow-Origin") != origin {
		t.Errorf("read: %d %v", read.Code, read.Header())
	}
	if other := do(h, req{path: api, header: map[string]string{"Origin": "https://evil.example.org"}}); other.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Errorf("a foreign origin got CORS: %v", other.Header())
	}
}

func TestCORSInFrontOfTheGate(t *testing.T) {
	idp := newIdp(t)
	h := gated(t, idp, true, true)
	origin := "https://landing.qits." + domain
	pre := do(h, req{method: http.MethodOptions, path: api, header: map[string]string{
		"Origin": origin, "Access-Control-Request-Method": "GET",
	}})
	if pre.Code != http.StatusNoContent {
		t.Errorf("a preflight carries no credential and is answered before the gate: %d", pre.Code)
	}
	read := do(h, req{path: api, header: map[string]string{"Origin": origin, "Authorization": "Bearer " + idp.jwt(t, auth.RoleAdmin)}})
	if read.Code != 200 || read.Header().Get("Access-Control-Allow-Origin") != origin {
		t.Errorf("%d %v", read.Code, read.Header())
	}
}

func TestSessionProbe(t *testing.T) {
	p := &sessionProbe{header: http.Header{}}
	p.Header().Set("X-Keep", "1")
	p.Header().Set("WWW-Authenticate", "Bearer")
	p.Header()["www-authenticate"] = []string{"Bearer"}
	p.WriteHeader(http.StatusFound)
	p.WriteHeader(http.StatusTeapot) // the first status stands
	if n, err := p.Write([]byte("body")); n != 4 || err != nil {
		t.Fatal(n, err)
	}
	rec := httptest.NewRecorder()
	p.replay(rec)
	if rec.Code != http.StatusFound || rec.Body.String() != "body" || rec.Header().Get("X-Keep") != "1" {
		t.Errorf("replay: %d %q %v", rec.Code, rec.Body.String(), rec.Header())
	}
	if _, ok := rec.Header()["Www-Authenticate"]; ok || len(rec.Header()["www-authenticate"]) != 0 {
		t.Errorf("the challenge must not be replayed: %v", rec.Header())
	}

	// A body written with no status means 200.
	q := &sessionProbe{header: http.Header{}}
	_, _ = q.Write([]byte("x"))
	q.WriteHeader(http.StatusTeapot)
	rec = httptest.NewRecorder()
	q.replay(rec)
	if rec.Code != 200 {
		t.Errorf("implicit status: %d", rec.Code)
	}
}

func TestRequestClassifiers(t *testing.T) {
	mk := func(method string, h map[string]string) *http.Request {
		r := httptest.NewRequest(method, "/", nil)
		for k, v := range h {
			r.Header.Set(k, v)
		}
		return r
	}
	for _, c := range []struct {
		auth string
		want bool
	}{{"Bearer x", true}, {"bearer x", true}, {"BASIC abc", true}, {"Digest x", false}, {"", false}, {"Bearer", false}} {
		if got := carriesCredential(mk("GET", map[string]string{"Authorization": c.auth})); got != c.want {
			t.Errorf("carriesCredential(%q) = %v", c.auth, got)
		}
	}
	for _, c := range []struct {
		r    *http.Request
		want bool
	}{
		{mk("GET", map[string]string{"Sec-Fetch-Mode": "cors"}), true},
		{mk("POST", map[string]string{"Sec-Fetch-Mode": "navigate"}), true},
		{mk("GET", map[string]string{"Accept": "text/HTML,*/*"}), true},
		{mk("POST", map[string]string{"Accept": "text/html"}), false},
		{mk("GET", map[string]string{"Accept": "application/json"}), false},
		{mk("GET", nil), false},
	} {
		if got := isBrowser(c.r); got != c.want {
			t.Errorf("isBrowser(%s %v) = %v", c.r.Method, c.r.Header, got)
		}
	}
	entries := []string{"/a/b", "/c/*"}
	for p, want := range map[string]bool{
		"/a/b": true, "/a/b/": false, "/a/bc": false, "/c": true, "/c/": true, "/c/d/e": true, "/cc": false, "": false,
	} {
		if got := matchesAny(p, entries); got != want {
			t.Errorf("matchesAny(%q) = %v", p, got)
		}
	}
	if matchesAny("/x", nil) {
		t.Error("no entries match nothing")
	}
}
