// Package ingress wires direct-ingress credential normalization, browser session paths for API
// docs, and CORS in front of the deployments HTTP handler (qits-3260).
package ingress

import (
	"bytes"
	"net/http"
	"slices"
	"strings"

	"qits.wohlben.eu/qits-deployments-goservice/internal/names"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/cors"
)

// HealthPaths are the deployer's probes under /deployments/q, left anonymous on exact match.
var HealthPaths = []string{
	"/deployments/q/health",
	"/deployments/q/health/live",
	"/deployments/q/health/ready",
	"/deployments/q/health/started",
}

// OpenPaths answer without a credential, on exact match: what they say is written into the public DNS
// zone. The service is exposure private, so only the private network reaches them.
var OpenPaths = []string{names.Path, names.PublicPath}

// SessionPaths are the paths a live browser session opens for a read without a bearer token
// (the landing app's API Docs viewer framing swagger-ui and reading openapi).
var SessionPaths = []string{
	"/deployments/q/swagger-ui",
	"/deployments/q/swagger-ui/*",
	"/deployments/q/openapi",
	"/deployments/q/openapi.json",
	"/deployments/q/openapi.yaml",
	"/deployments/q/openapi.yml",
}

// Options configure Wrap.
type Options struct {
	Gate     *auth.Normalizer
	Sessions *auth.SessionGate
	CORS     bool
	Domain   string
}

// Wrap puts CORS, browser-session handling on SessionPaths, and the credential gate in front of h.
func Wrap(h http.Handler, o Options) http.Handler {
	out := h
	if o.Gate != nil {
		o.Gate.HealthPaths = slices.Concat(HealthPaths, OpenPaths)
		checked := o.Gate.Middleware(h)
		if o.Sessions != nil {
			o.Sessions.Paths = nil
			sessionHandler := o.Sessions.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.(*sessionProbe).admitted = r
			}))
			out = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if carriesCredential(r) || matchesAny(r.URL.Path, o.Gate.HealthPaths) {
					checked.ServeHTTP(w, r)
					return
				}
				if matchesAny(r.URL.Path, SessionPaths) {
					if _, err := r.Cookie(auth.DefaultSessionCookie); err == nil {
						p := &sessionProbe{header: http.Header{}}
						sessionHandler.ServeHTTP(p, r)
						if p.admitted != nil {
							h.ServeHTTP(w, p.admitted)
							return
						}
						if isBrowser(r) {
							p.replay(w)
							return
						}
					} else if isBrowser(r) {
						p := &sessionProbe{header: http.Header{}}
						sessionHandler.ServeHTTP(p, r)
						p.replay(w)
						return
					}
				}
				checked.ServeHTTP(w, r)
			})
		} else {
			out = checked
		}
	}
	if o.CORS {
		out = cors.Middleware(o.Domain)(out)
	}
	return out
}

type sessionProbe struct {
	header   http.Header
	status   int
	body     bytes.Buffer
	admitted *http.Request
}

func (p *sessionProbe) Header() http.Header { return p.header }
func (p *sessionProbe) WriteHeader(code int) {
	if p.status == 0 {
		p.status = code
	}
}
func (p *sessionProbe) Write(b []byte) (int, error) {
	if p.status == 0 {
		p.status = http.StatusOK
	}
	return p.body.Write(b)
}
func (p *sessionProbe) replay(w http.ResponseWriter) {
	for k, v := range p.header {
		if strings.EqualFold(k, "Www-Authenticate") {
			continue
		}
		w.Header()[k] = v
	}
	w.WriteHeader(p.status)
	_, _ = w.Write(p.body.Bytes())
}

func carriesCredential(r *http.Request) bool {
	l := strings.ToLower(r.Header.Get("Authorization"))
	return strings.HasPrefix(l, "bearer ") || strings.HasPrefix(l, "basic ")
}

func isBrowser(r *http.Request) bool {
	if r.Header.Get("Sec-Fetch-Mode") != "" {
		return true
	}
	return r.Method == http.MethodGet && strings.Contains(strings.ToLower(r.Header.Get("Accept")), "text/html")
}

func matchesAny(p string, entries []string) bool {
	for _, e := range entries {
		if base, ok := strings.CutSuffix(e, "/*"); ok {
			if p == base || strings.HasPrefix(p, base+"/") {
				return true
			}
		} else if p == e {
			return true
		}
	}
	return false
}
