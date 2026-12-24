package publicingress

import (
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// Without a valid certificate for the host, whatever listens there is not the ingress.
func TestOnlyTheIngressAnswers(t *testing.T) {
	secure, plain := httptest.NewTLSServer(http.NotFoundHandler()), httptest.NewServer(http.NotFoundHandler())
	defer secure.Close()
	defer plain.Close()
	roots := x509.NewCertPool()
	roots.AddCert(secure.Certificate()) // for example.com
	at := func(s *httptest.Server) string { return s.Listener.Addr().String() }
	for _, c := range []struct {
		what, address, host string
		roots               *x509.CertPool
		reached             bool
	}{
		{"the ingress", at(secure), "example.com", roots, true},
		{"another host's certificate", at(secure), "a.public.example.org", roots, false},
		{"a certificate of nobody", at(secure), "example.com", nil, false},
		{"no TLS", at(plain), "example.com", roots, false},
		{"no such name", "nowhere.invalid:8443", "example.com", roots, false},
	} {
		if err := reach(t.Context(), c.address, c.host, c.roots); (err == nil) != c.reached {
			t.Errorf("%s: %v", c.what, err)
		}
	}
}

func TestTheNamesOfTheTarget(t *testing.T) {
	s := &Service{Domain: "example.org"}
	if got := strings.Join([]string{s.target("host-1"), s.target("")}, " "); got != "public.host-1.nodes.example.org node.example.org" {
		t.Error(got)
	}
}
