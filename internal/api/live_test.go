package api

import (
	"bufio"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"qits.wohlben.eu/qits-integrations-golib/auth"
)

// Who may not list the deployment requests gets no stream of them, and the
// stream ends with the token.
func TestTheLiveStreamIsForWhoListsTheRequests(t *testing.T) {
	hh, idp := enforced(t)
	srv := httptest.NewServer(hh.mux)
	defer srv.Close()
	get := func(path, role string) *http.Response {
		t.Helper()
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/deployments/api/"+path, nil)
		req.Header = bearer(idp.mintAs(t, auth.Claims{Groups: []string{role}, RegisteredClaims: jwt.RegisteredClaims{Subject: "someone",
			Audience: jwt.ClaimStrings{auth.Audience}, ExpiresAt: jwt.NewNumericDate(time.Now().Add(3 * time.Second))}}))
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { res.Body.Close() })
		return res
	}
	for _, role := range []string{"qits:ci-run", "qits:user"} {
		for _, path := range []string{"live?project=qits", "deployment-requests?held=true"} {
			if got := get(path, role).StatusCode; got != http.StatusForbidden {
				t.Errorf("%s with %s = %d", path, role, got)
			}
		}
	}
	if got := get("live", "qits:agent").StatusCode; got != http.StatusBadRequest {
		t.Errorf("no project = %d", got)
	}
	res := get("live?project=qits", "qits:agent")
	if res.StatusCode != http.StatusOK || res.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatal(res.StatusCode, res.Header)
	}
	ready := false
	for lines := bufio.NewScanner(res.Body); lines.Scan(); { // to the end, which the token's is
		ready = ready || strings.Contains(lines.Text(), `{"kind":"ready"}`)
	}
	if !ready || t.Context().Err() != nil {
		t.Fatal("no ready")
	}
}

func TestTheLiveStreamOfAFailingStore(t *testing.T) {
	rec := call(t, newHarness(t, closedPool(t), nil, true).mux, "GET", "/deployments/api/live?project=qits", nil, nil)
	if rec.Code != http.StatusInternalServerError || message(t, rec) == "" {
		t.Fatal(rec.Code, rec.Body)
	}
}
