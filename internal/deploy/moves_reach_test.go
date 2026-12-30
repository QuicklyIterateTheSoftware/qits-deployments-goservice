package deploy

import (
	"crypto/x509"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// The new copy is asked at its address, by the name of the service, and with a certificate that is trusted for it.
func TestAServiceIsReachedAtAnAddressByItsName(t *testing.T) {
	status, asked := http.StatusUnauthorized, ""
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked = r.TLS.ServerName + " " + r.Host + " " + r.URL.Path
		w.WriteHeader(status)
	}))
	defer srv.Close()
	address, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	reachPort, reachRoots = port, roots
	t.Cleanup(func() { reachPort, reachRoots = "443", nil })
	if err := reachService(t.Context(), "example.com", "", address); err != nil || asked != "example.com example.com /" {
		t.Errorf("%v, asked %q", err, asked)
	}
	status = http.StatusBadGateway
	if err := reachService(t.Context(), "example.com", "", address); err == nil || err.Error() != "it answered 502" {
		t.Errorf("%v", err)
	}
	// A readiness path (database service) requires 2xx: 404 and 503 both fail.
	status = http.StatusNotFound
	if err := reachService(t.Context(), "example.com", "/b/q/health/ready", address); err == nil || err.Error() != "/b/q/health/ready answered 404" {
		t.Errorf("readiness 404: %v", err)
	}
	status = http.StatusServiceUnavailable
	if err := reachService(t.Context(), "example.com", "/b/q/health/ready", address); err == nil || err.Error() != "/b/q/health/ready answered 503" {
		t.Errorf("readiness 503: %v", err)
	}
	status = http.StatusOK
	if err := reachService(t.Context(), "example.com", "/b/q/health/ready", address); err != nil || asked != "example.com example.com /b/q/health/ready" {
		t.Errorf("readiness 200: %v, asked %q", err, asked)
	}
	if err := reachService(t.Context(), "b.qits.wohlben.eu", "", address); err == nil || !strings.Contains(err.Error(), "certificate") {
		t.Errorf("with the certificate of another name: %v", err)
	}
	srv.Close()
	if err := reachService(t.Context(), "example.com", "", address); err == nil {
		t.Error("nobody is there")
	}
}
