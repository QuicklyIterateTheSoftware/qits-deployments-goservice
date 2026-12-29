package spec

import (
	"strings"
	"testing"
)

const ingressFile = "public_ingress: true\nexposure: isolated\ntls: own\nupdate_order: stop-first\npublishes: 8443:8443\n"

func TestAPublicIngressSharesNothingWithThePlatform(t *testing.T) {
	if s, err := Parse(ingressFile, "f"); err != nil || !s.PublicIngress {
		t.Fatalf("%+v %v", s, err)
	}
	for _, ports := range []string{"443:8444, 8443:8443", "8443:8443, 443:8444"} {
		if s, err := Parse(strings.Replace(ingressFile, "8443:8443", ports, 1), "f"); err != nil || len(s.Publishes) != 2 {
			t.Fatalf("%s: %+v %v", ports, s.Publishes, err)
		}
	}
	for name, c := range map[string][2]string{
		"on a network":           {"exposure: isolated\n", "exposure: private\n"},
		"the shared certificate": {"tls: own\n", "tls: wildcard\n"},
		"no certificate":         {"tls: own\n", ""},
		"a reload it cannot do":  {"tls: own\n", "tls: own\ncertificate_reload: memory\n"},
		"the old public name":    {"tls: own\n", "tls: own\npublic_name: true\n"},
		"a rename":               {"tls: own\n", "tls: own\nrenamed_from: x\n"},
		"no port":                {"publishes: 8443:8443\n", ""},
		"another port":           {"8443:8443", "443:8443"},
		"a second port":          {"8443:8443", "8443:8443, 80:80"},
		"443 alone":              {"8443:8443", "443:8444"},
		"one container port":     {"8443:8443", "443:8443, 8443:8443"},
		"the ports exchanged":    {"8443:8443", "443:8443, 8443:8444"},
		"443 over udp":           {"8443:8443", "443:8444/udp, 8443:8443"},
		"a third port":           {"8443:8443", "443:8444, 8443:8443, 80:8445"},
		"both in ingress mode":   {"8443:8443\n", "443:8444, 8443:8443\npublish_mode: ingress\n"},
		"another protocol":       {"8443:8443", "8443:8443/udp"},
		"swarm's ingress mode":   {"8443:8443\n", "8443:8443\npublish_mode: ingress\n"},
	} {
		if _, err := Parse(strings.Replace(ingressFile, c[0], c[1], 1), "f"); err == nil || !strings.Contains(err.Error(), "public_ingress") {
			t.Errorf("%s: %v", name, err)
		}
	}
	_, err := Parse(strings.Replace(ingressFile, "8443:8443", "443:8443, 8443:8443", 1), "f")
	if err == nil || !strings.Contains(err.Error(), "docker binds one host port per container port in host mode") {
		t.Errorf("it does not say why: %v", err)
	}
	if _, err := ParseVariant("application: x\n"+ingressFile, "f"); err == nil {
		t.Error("a variant is an ingress")
	}
}
