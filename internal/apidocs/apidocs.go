// Package apidocs serves the API document and its browsable page, where the
// Java service serves them (java-surface.md, 18.10):
//
//	/deployments/q/openapi            docs/openapi.yml; ?format=json or an Accept of JSON gives JSON
//	/deployments/q/openapi.json       the same, as JSON
//	/deployments/q/openapi.yaml|.yml  the same, as YAML
//	/deployments/q/swagger-ui         302 to /deployments/q/swagger-ui/
//	/deployments/q/swagger-ui/        swagger-ui, showing ../openapi
//
// The gate decides who may read them (internal/ingress): a bearer, or the
// browser session on /deployments/q/openapi and /deployments/q/swagger-ui, which
// is how the landing app frames the page.
//
// swaggerui/ holds swagger-ui-dist 5.35.1 (Apache-2.0; LICENSE and NOTICE
// are beside it): the bundle and the stylesheet, unchanged, in the version
// the landing app uses. index.html and init.js are this service's.
package apidocs

import (
	"bytes"
	"embed"
	"io/fs"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"

	lib "qits.wohlben.eu/qits-integrations-golib/apidocs"
)

//go:embed swaggerui
var bundle embed.FS

// Mux is what Register registers on: *http.ServeMux is one.
type Mux interface {
	Handle(pattern string, handler http.Handler)
}

// Register registers the API document and swagger-ui on mux below
// localPrefix ("/q"). publicPrefix is the same place as a client sees it
// ("/deployments/q"), for the redirect. It panics when doc is not YAML, so a
// broken document stops the service at start.
func Register(mux Mux, localPrefix, publicPrefix string, doc []byte) {
	document := lib.Handler(doc)
	mux.Handle("GET "+localPrefix+"/openapi", document)
	for suffix, format := range map[string]string{".json": "json", ".yaml": "yaml", ".yml": "yaml"} {
		mux.Handle("GET "+localPrefix+"/openapi"+suffix, as(format, document))
	}
	mux.Handle("GET "+localPrefix+"/swagger-ui", http.RedirectHandler(publicPrefix+"/swagger-ui/", http.StatusFound))
	mux.Handle("GET "+localPrefix+"/swagger-ui/", http.StripPrefix(localPrefix+"/swagger-ui/", http.HandlerFunc(page)))
}

// as serves the document in one format, whatever the request asks for.
func as(format string, document http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		again := r.Clone(r.Context())
		u := *r.URL
		u.RawQuery = url.Values{"format": {format}}.Encode()
		again.URL = &u
		document.ServeHTTP(w, again)
	})
}

// page serves one file of swagger-ui; "" is index.html.
func page(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Path
	if name == "" {
		name = "index.html"
	}
	if strings.Contains(name, "/") || name != path.Base(name) {
		http.NotFound(w, r)
		return
	}
	raw, err := fs.ReadFile(bundle, "swaggerui/"+name)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	// The files change only with a release: a client asks again each time
	// and gets them in full.
	w.Header().Set("Cache-Control", "no-cache")
	http.ServeContent(w, r, name, time.Time{}, bytes.NewReader(raw))
}
