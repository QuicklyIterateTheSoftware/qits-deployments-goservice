package apidocs

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const doc = "openapi: 3.1.0\ninfo:\n  title: deployments\npaths:\n  /x:\n    get:\n      operationId: listX\n"

func serve(t *testing.T, method, target, accept string) *httptest.ResponseRecorder {
	t.Helper()
	mux := http.NewServeMux()
	Register(mux, "/q", "/deployments/q", []byte(doc))
	req := httptest.NewRequest(method, target, nil)
	if accept != "" {
		req.Header.Set("Accept", accept)
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

func TestTheDocumentInEveryFormat(t *testing.T) {
	yaml := serve(t, "GET", "/q/openapi", "")
	if yaml.Code != 200 || !strings.HasPrefix(yaml.Header().Get("Content-Type"), "application/yaml") || yaml.Body.String() != doc {
		t.Fatalf("yaml: %d %q %q", yaml.Code, yaml.Header().Get("Content-Type"), yaml.Body.String())
	}
	for _, c := range []struct{ target, accept, kind string }{
		{"/q/openapi", "application/json", "json"},
		{"/q/openapi?format=json", "", "json"},
		{"/q/openapi.json", "", "json"},
		{"/q/openapi.json", "application/yaml", "json"},
		{"/q/openapi.yaml", "application/json", "yaml"},
		{"/q/openapi.yml", "application/json", "yaml"},
	} {
		rec := serve(t, "GET", c.target, c.accept)
		if rec.Code != 200 {
			t.Fatalf("%s: %d", c.target, rec.Code)
		}
		if c.kind == "json" {
			var got map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || got["openapi"] != "3.1.0" {
				t.Errorf("%s as json: %v %s", c.target, err, rec.Body.String())
			}
		} else if rec.Body.String() != doc {
			t.Errorf("%s as yaml: %q", c.target, rec.Body.String())
		}
	}
}

func TestSwaggerUIRedirectsToItsPage(t *testing.T) {
	rec := serve(t, "GET", "/q/swagger-ui", "")
	if rec.Code != http.StatusFound || rec.Header().Get("Location") != "/deployments/q/swagger-ui/" {
		t.Fatalf("%d %q", rec.Code, rec.Header().Get("Location"))
	}
}

func TestSwaggerUIServesItsFiles(t *testing.T) {
	index := serve(t, "GET", "/q/swagger-ui/", "")
	if index.Code != 200 || !strings.Contains(strings.ToLower(index.Body.String()), "<html") || index.Header().Get("Cache-Control") != "no-cache" {
		t.Fatalf("index: %d %q", index.Code, index.Header().Get("Cache-Control"))
	}
	for _, name := range []string{"init.js"} {
		if rec := serve(t, "GET", "/q/swagger-ui/"+name, ""); rec.Code != 200 || rec.Body.Len() == 0 {
			t.Errorf("%s: %d", name, rec.Code)
		}
	}
	for _, name := range []string{"missing.js", "a/b.js", "..%2Findex.html"} {
		if rec := serve(t, "GET", "/q/swagger-ui/"+name, ""); rec.Code != 404 {
			t.Errorf("%s: %d, want 404", name, rec.Code)
		}
	}
}

func TestOnlyGETIsServed(t *testing.T) {
	if rec := serve(t, "POST", "/q/openapi", ""); rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST: %d", rec.Code)
	}
}

func TestBrokenDocumentStopsRegistration(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("a document that is not YAML must panic")
		}
	}()
	Register(http.NewServeMux(), "/q", "/deployments/q", []byte("a: [unclosed"))
}
