// Package ingress wires direct-ingress credential normalization and CORS in front of the
// deployments HTTP handler (qits-3260).
package ingress

import (
	"net/http"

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

// Options configure Wrap.
type Options struct {
	Gate   *auth.Normalizer
	CORS   bool
	Domain string
}

// Wrap puts CORS and the credential gate in front of h.
func Wrap(h http.Handler, o Options) http.Handler {
	out := h
	if o.Gate != nil {
		o.Gate.HealthPaths = append([]string{}, HealthPaths...)
		out = o.Gate.Middleware(out)
	}
	if o.CORS {
		out = cors.Middleware(o.Domain)(out)
	}
	return out
}
