// Package proxy implements the strangler HTTP reverse proxy to qits-deployments-service (Java)
// while deployments-go-active is false or a route is not yet implemented in Go (qits-4276).
package proxy

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"

	"qits.wohlben.eu/qits-deployments-goservice/internal/toggle"
)

// Strangler routes requests to Native when deployments-go-active is true and Native handles the
// route, otherwise reverse-proxying verbatim to Legacy (qits-deployments-service).
type Strangler struct {
	Toggle     toggle.Reader
	Native     http.Handler
	Legacy     http.Handler
	Implemented func(r *http.Request) bool
}

// NewLegacyProxy builds a reverse proxy targeting legacyBaseURL (e.g. http://dev-qits-deployments:8080)
// that rewrites Host to the upstream target while preserving Authorization, Cookie, Content-Type,
// Accept, If-None-Match, X-Qits-*, status codes, headers, and bodies verbatim.
func NewLegacyProxy(legacyBaseURL string, transport http.RoundTripper, log *slog.Logger) (http.Handler, error) {
	target, err := url.Parse(legacyBaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse legacy url %q: %w", legacyBaseURL, err)
	}
	if log == nil {
		log = slog.Default()
	}
	rp := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(target)
			// Preserve inbound X-Qits-* headers (e.g. causation/on-behalf-of) and Authorization/Cookie.
			if auth := pr.In.Header.Get("Authorization"); auth != "" {
				pr.Out.Header.Set("Authorization", auth)
			}
			if cookie := pr.In.Header.Get("Cookie"); cookie != "" {
				pr.Out.Header.Set("Cookie", cookie)
			}
		},
		Transport: transport,
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			log.Warn("legacy proxy request failed", "method", r.Method, "path", r.URL.Path, "error", err)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadGateway)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"message": "upstream legacy deployments service unreachable: " + err.Error(),
			})
		},
	}
	return rp, nil
}

// ServeHTTP dispatches to Native only when Go is active and the route is implemented; otherwise
// proxies verbatim to Legacy.
func (s *Strangler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.Toggle != nil && s.Toggle.GoActive(r.Context()) && s.Native != nil && (s.Implemented == nil || s.Implemented(r)) {
		s.Native.ServeHTTP(w, r)
		return
	}
	if s.Legacy != nil {
		s.Legacy.ServeHTTP(w, r)
		return
	}
	http.Error(w, `{"message":"no deployments handler configured"}`, http.StatusServiceUnavailable)
}
