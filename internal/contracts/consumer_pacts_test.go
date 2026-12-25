package contracts_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/pact-foundation/pact-go/v2/models"
	"github.com/pact-foundation/pact-go/v2/provider"
	"gopkg.in/yaml.v3"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/contracts"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

func TestMain(m *testing.M) {
	contracts.RoleFindingsFail = true
	os.Exit(pgtest.Run(m))
}

// TestConsumerPacts verifies every deployed consumer's published pact targeting
// contracts.provider (qits-deployments-goservice) and contracts.former-providers
// (qits-deployments-service) against this Go service's real HTTP surface and embedded PostgreSQL.
func TestConsumerPacts(t *testing.T) {
	providers := pactProviders(t)
	dirs, total := map[string]string{}, 0
	for _, name := range providers {
		dir := os.Getenv(contracts.DeployedPactsDirEnv)
		if dir == "" {
			dir = contracts.FetchDeployedPacts(t, name)
		}
		files, err := contracts.FindPacts(name, nil, dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(files) == 0 {
			t.Logf("no deployed consumer has a pact for %s", name)
			continue
		}
		dirs[name], total = dir, total+len(files)
	}
	if total == 0 {
		t.Fatalf("no deployed consumer has a pact for any of %v", providers)
	}

	f := newProviderFront(t)
	if _, err := f.setUp(t, "an environment"); err != nil {
		t.Fatal(err)
	}

	handlers := models.StateHandlers{}
	for name := range allStateNames() {
		stateName := name
		handlers[stateName] = func(setUp bool, state models.ProviderState) (models.ProviderStateResponse, error) {
			if !setUp {
				return nil, nil
			}
			params, err := f.setUp(t, stateName)
			if err == nil {
				f.pin(state.Parameters, params)
			}
			out := make(map[string]any, len(params))
			for k, v := range params {
				out[k] = v
			}
			return models.ProviderStateResponse(out), err
		}
	}

	for _, name := range providers {
		dir, ok := dirs[name]
		if !ok {
			continue
		}
		t.Run(name, func(t *testing.T) {
			contracts.Verify(t, contracts.Options{
				Provider:         name,
				DeployedPactsDir: dir,
				Required:         true,
				Golden:           golden(t),
				Request: provider.VerifyRequest{
					ProviderBaseURL: f.url,
					StateHandlers:   handlers,
					RequestFilter: func(next http.Handler) http.Handler {
						return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
							if f.prepare(w, r) {
								next.ServeHTTP(w, r)
							}
						})
					},
				},
			})
		})
	}
}

func pactProviders(t *testing.T) []string {
	t.Helper()
	root := contracts.RepositoryRoot(".")
	d, err := contracts.ReadDeclaration(root)
	if err != nil {
		t.Fatal(err)
	}
	if !d.ProviderDeclared {
		t.Fatalf("%s declares no contracts.provider", contracts.ReleaseConfig)
	}
	raw, err := os.ReadFile(filepath.Join(root, contracts.ReleaseConfig))
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Contracts struct {
			FormerProviders []string `yaml:"former-providers"`
		} `yaml:"contracts"`
	}
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	return append([]string{d.Provider}, doc.Contracts.FormerProviders...)
}

type providerFront struct {
	url              string
	mu               sync.Mutex
	proxy            http.Handler
	scope            *stateScope
	pinned, returned map[string]string
	gateOn           bool
}

func newProviderFront(t *testing.T) *providerFront {
	t.Helper()
	t.Setenv("QITS_TRUST_ANCHORS", "") // a preview answers with it, and an agent's container has one
	f := &providerFront{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		proxy := f.proxy
		gateOn := f.gateOn
		f.mu.Unlock()
		if proxy == nil {
			http.Error(w, "no provider state set up", http.StatusInternalServerError)
			return
		}
		// Inject claims matching Java SuiteBearers.forRequest unless gateOn with no auth header.
		// With the gate on, the backend's own token check answers.
		if gateOn {
			proxy.ServeHTTP(w, r)
			return
		}
		authHeader := r.Header.Get("Authorization")
		if authHeader == "" {
			r = r.WithContext(auth.WithClaims(r.Context(), defaultClaimsFor(r.Method, r.URL.Path)))
		} else {
			r = r.WithContext(auth.WithClaims(r.Context(), &auth.Claims{
				Subject: "contract-qits-consumer",
				Groups:  []string{"qits:system", "qits:admin"},
			}))
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.scope != nil {
			f.scope.close()
		}
	})
	f.url = srv.URL
	return f
}

func defaultClaimsFor(method, path string) *auth.Claims {
	verb := strings.ToUpper(method)
	platform := strings.Contains(path, "/events/") ||
		strings.Contains(path, "/pins") ||
		strings.Contains(path, "/claims/") ||
		strings.Contains(path, "/host-claims/") ||
		strings.Contains(path, "/repositories/") ||
		strings.HasSuffix(path, "/public-claims") ||
		(strings.Contains(path, "/environments") && !strings.Contains(path, "/links") && (verb == "POST" || verb == "PATCH" || verb == "DELETE")) ||
		(strings.Contains(path, "/services/") && (verb == "PUT" || verb == "DELETE"))
	if platform {
		return &auth.Claims{Subject: "a-platform-service", Groups: []string{"qits:system"}}
	}
	if strings.Contains(path, "/endpoints/") { // only a person's own sign-in decides one
		return &auth.Claims{Subject: "a-person", Groups: []string{"qits:admin"}, CredentialType: "cli"}
	}
	return &auth.Claims{Subject: "an-operator", Groups: []string{"qits:admin"}}
}

func (f *providerFront) setUp(t testing.TB, state string) (params map[string]string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.scope != nil {
		f.scope.close()
	}
	f.proxy, f.pinned, f.returned, f.gateOn = nil, nil, nil, false
	f.scope = &stateScope{TB: t}
	defer func() {
		switch failed := recover().(type) {
		case nil:
		case scopeFail:
			params, err = nil, fmt.Errorf("state %q failed: %s", state, failed)
		default:
			panic(failed)
		}
	}()
	b := newStateBackend(f.scope, nil)
	p, gateOn := seedProviderState(f.scope, b, state)
	if gateOn {
		validator, _ := newRoleIdp(f.scope)
		b = newStateBackend(f.scope, validator)
	}
	target, err := url.Parse(b.srv.URL)
	if err != nil {
		return nil, err
	}
	f.proxy = httputil.NewSingleHostReverseProxy(target)
	f.gateOn = gateOn
	return p, nil
}

func (f *providerFront) pin(pinned map[string]any, returned map[string]string) {
	if nested, ok := pinned["params"].(map[string]any); ok {
		pinned = nested
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pinned, f.returned = map[string]string{}, returned
	for k, v := range pinned {
		if v != nil {
			f.pinned[k] = fmt.Sprint(v)
		}
	}
}

func (f *providerFront) prepare(w http.ResponseWriter, r *http.Request) bool {
	f.mu.Lock()
	pinned, returned := f.pinned, f.returned
	f.mu.Unlock()
	if r.Body == nil || r.Body == http.NoBody {
		return true
	}
	raw, err := io.ReadAll(r.Body)
	r.Body.Close()
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return false
	}
	if rewritten, err := rewriteBody(raw, pinned, returned); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return false
	} else if rewritten != nil {
		raw = rewritten
	}
	r.Body = io.NopCloser(bytes.NewReader(raw))
	r.ContentLength = int64(len(raw))
	r.Header.Set("Content-Length", strconv.Itoa(len(raw)))
	return true
}

var bodyPlaceholderRe = regexp.MustCompile(`^\{([A-Za-z][A-Za-z0-9]*)\}$`)

func rewriteBody(raw []byte, pinned, returned map[string]string) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var root any
	if err := dec.Decode(&root); err != nil {
		return nil, nil
	}
	switch root.(type) {
	case map[string]any, []any:
	default:
		return nil, nil
	}
	byPinned := map[string]string{}
	for _, name := range slices.Sorted(maps.Keys(pinned)) {
		from := pinned[name]
		if to, ok := returned[name]; ok && from != to {
			byPinned[from] = to
		}
	}
	changed := false
	swap := func(s string) string {
		if m := bodyPlaceholderRe.FindStringSubmatch(s); m != nil {
			if to, ok := returned[m[1]]; ok {
				changed = true
				return to
			}
		}
		if to, ok := byPinned[s]; ok {
			changed = true
			return to
		}
		return s
	}
	var walk func(v any) any
	walk = func(v any) any {
		switch t := v.(type) {
		case map[string]any:
			out := make(map[string]any, len(t))
			for k, e := range t {
				out[swap(k)] = walk(e)
			}
			return out
		case []any:
			for i, e := range t {
				t[i] = walk(e)
			}
			return t
		case string:
			return swap(t)
		}
		return v
	}
	out := walk(root)
	if !changed {
		return nil, nil
	}
	return json.Marshal(out)
}

type scopeFail string

type stateScope struct {
	testing.TB
	mu       sync.Mutex
	cleanups []func()
}

func (s *stateScope) Cleanup(fn func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cleanups = append(s.cleanups, fn)
}

func (s *stateScope) FailNow()                          { panic(scopeFail("failed")) }
func (s *stateScope) Fatal(args ...any)                 { panic(scopeFail(fmt.Sprint(args...))) }
func (s *stateScope) Fatalf(format string, args ...any) { panic(scopeFail(fmt.Sprintf(format, args...))) }

func (s *stateScope) close() {
	s.mu.Lock()
	fs := s.cleanups
	s.cleanups = nil
	s.mu.Unlock()
	for i := len(fs) - 1; i >= 0; i-- {
		fs[i]()
	}
}

var _ = context.Background
