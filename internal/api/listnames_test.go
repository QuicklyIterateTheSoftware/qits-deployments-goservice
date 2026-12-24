package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/names"
	"qits.wohlben.eu/qits-deployments-goservice/internal/projects"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicingress"
)

// The answers with a list and the other refusals are golden masters (internal/contracts).
func TestNamesAnswerWithoutATokenAndNeverAPartialList(t *testing.T) {
	for _, path := range []string{names.Path, names.PublicPath} {
		t.Run(path, func(t *testing.T) { testNameSource(t, path) })
	}
}

func testNameSource(t *testing.T, path string) {
	pool := migratedPool(t)
	h := &Handlers{
		Validator: newFakeIdp(t).validator(),
		Names:     &names.Deployed{Pool: pool, Projects: &projects.Directory{Pool: pool}, Domain: "wohlben.eu"},
		PublicNames: &publicingress.Service{Pool: pool, Projects: &projects.Directory{Pool: pool}, Domain: "wohlben.eu",
			Served: (&endpoints.Service{Pool: pool}).Served},
		ReadPatience: ReadPatience{Deadline: time.Millisecond, Pause: time.Millisecond},
	}
	mux, _ := h.RouteSet()
	ask := func(query string) (int, map[string]any, http.Header) {
		t.Helper()
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path+query, nil))
		var body map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("%s: %v: %s", query, err, rec.Body)
		}
		return rec.Code, body, rec.Header()
	}
	code, body, header := ask("?project=qits")
	if list, ok := body["names"].([]any); code != 200 || !ok || len(list) != 0 || body["project"] != "qits" || header.Get("Cache-Control") != "no-store" || header.Get("Content-Length") == "" {
		t.Fatalf("%d %v %v", code, body, header)
	}
	for _, query := range []string{"", "?project=", "?project=a&project=b", "?project=A/b"} {
		if code, body, _ := ask(query); code != 400 || body["code"] != apigen.NameSourceErrorCodeInvalidRequest.String() || body["names"] != nil {
			t.Errorf("%q: %d %v", query, code, body)
		}
	}
	pool.Close()
	asked := map[string]string{names.Path: "?project=qits", names.PublicPath: "?project=public"}[path]
	if code, body, _ := ask(asked); code != 503 || body["code"] != apigen.NameSourceErrorCodeUnavailable.String() || body["names"] != nil || strings.Contains(body["message"].(string), "pool") {
		t.Errorf("without a database: %d %v", code, body)
	}
}
