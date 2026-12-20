package proxy

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/toggle"
)

func TestStranglerProxiesWhenToggleOffOrUnimplemented(t *testing.T) {
	var seenAuth, seenPath, seenQuery, seenBody string
	legacy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenAuth = r.Header.Get("Authorization")
		seenPath = r.URL.Path
		seenQuery = r.URL.RawQuery
		b, _ := io.ReadAll(r.Body)
		seenBody = string(b)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("ETag", `"42"`)
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, `{"from":"legacy"}`)
	}))
	defer legacy.Close()

	lp, err := NewLegacyProxy(legacy.URL, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	native := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"from":"go"}`)
	})

	tog := &toggle.Static{}
	s := &Strangler{
		Toggle: tog,
		Native: native,
		Legacy: lp,
		Implemented: func(r *http.Request) bool {
			return r.URL.Path == "/deployments/api/environments"
		},
	}

	// 1. Toggle false -> proxies verbatim to legacy
	req := httptest.NewRequest(http.MethodPost, "/deployments/api/environments?foo=bar", strings.NewReader(`{"name":"dev"}`))
	req.Header.Set("Authorization", "Bearer test-jwt")
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", rec.Code)
	}
	if rec.Body.String() != `{"from":"legacy"}` {
		t.Fatalf("body = %q, want legacy", rec.Body.String())
	}
	if rec.Header().Get("ETag") != `"42"` {
		t.Fatalf("ETag = %q, want \"42\"", rec.Header().Get("ETag"))
	}
	if seenAuth != "Bearer test-jwt" || seenPath != "/deployments/api/environments" || seenQuery != "foo=bar" || seenBody != `{"name":"dev"}` {
		t.Fatalf("unexpected forwarded request: auth=%q path=%q query=%q body=%q", seenAuth, seenPath, seenQuery, seenBody)
	}

	// 2. Toggle true + implemented route -> handled by Go
	tog.Active.Store(true)
	req = httptest.NewRequest(http.MethodGet, "/deployments/api/environments", nil)
	rec = httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != `{"from":"go"}` {
		t.Fatalf("go route got %d %q", rec.Code, rec.Body.String())
	}

	// 3. Toggle true + unimplemented route -> still proxies to legacy
	req = httptest.NewRequest(http.MethodGet, "/deployments/api/database-moves", nil)
	rec = httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted || rec.Body.String() != `{"from":"legacy"}` {
		t.Fatalf("unimplemented route got %d %q", rec.Code, rec.Body.String())
	}
}
