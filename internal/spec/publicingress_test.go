package spec

import (
	"strings"
	"testing"
)

const minimalIngressFile = "application: public-ingress\npublic_ingress: true\n"
const legacyIngressFile = "public_ingress: true\nexposure: isolated\ntls: own\nupdate_order: stop-first\npublishes: 8443:8443\n"

func TestAPublicIngressSharesNothingWithThePlatform(t *testing.T) {
	// Minimal daemon-only deployments.yml (qits-6061).
	if s, err := Parse(minimalIngressFile, "f"); err != nil || !s.PublicIngress || s.Exposure != ExposureIsolated {
		t.Fatalf("minimal: %+v %v", s, err)
	}
	if s, err := Parse(minimalIngressFile+"rollback_floor: 2026.1230.173743\nrollback_floor_reason: daemon only\n", "f"); err != nil || !s.PublicIngress {
		t.Fatalf("minimal with floor: %+v %v", s, err)
	}

	// Backward-compatible Swarm-era tagged deployments.yml files (for rollbacks).
	if s, err := Parse(legacyIngressFile, "f"); err != nil || !s.PublicIngress {
		t.Fatalf("legacy: %+v %v", s, err)
	}
	for _, ports := range []string{"443:8444, 8443:8443", "8443:8443, 443:8444"} {
		if s, err := Parse(strings.Replace(legacyIngressFile, "8443:8443", ports, 1), "f"); err != nil || len(s.Publishes) != 2 {
			t.Fatalf("%s: %+v %v", ports, s.Publishes, err)
		}
	}

	// Forbidden keys on minimal daemon-only deployments.yml.
	for name, extra := range map[string]string{
		"routes":           "routes: /api\n",
		"host":             "host: pub\nroutes: /api\n",
		"public_name":      "public_name: true\n",
		"renamed_from":     "renamed_from: x\n",
		"resources":        "resources: idp:client\n",
		"volumes":          "volumes: private:data:/data\n",
		"binds":            "binds: /host:/data:ro\n",
		"aliases":          "aliases: pub\n",
		"ingress":          "ingress: direct\ntls: own\n",
		"dns_resolver":     "dns_resolver: true\n",
		"variants":         "variants: extra\n",
		"exposure private": "exposure: private\n",
		"exposure public":  "exposure: public\n",
		"tls wildcard":     "tls: wildcard\n",
		"cert memory":      "tls: own\ncertificate_reload: memory\n",
		"publish ingress":  "publish_mode: ingress\n",
	} {
		if _, err := Parse(minimalIngressFile+extra, "f"); err == nil || !strings.Contains(err.Error(), "public_ingress") {
			t.Errorf("%s: %v", name, err)
		}
	}

	// Invalid legacy publishes/modes are still rejected.
	for name, c := range map[string][2]string{
		"on a network":           {"exposure: isolated\n", "exposure: private\n"},
		"the shared certificate": {"tls: own\n", "tls: wildcard\n"},
		"a reload it cannot do":  {"tls: own\n", "tls: own\ncertificate_reload: memory\n"},
		"the old public name":    {"tls: own\n", "tls: own\npublic_name: true\n"},
		"a rename":               {"tls: own\n", "tls: own\nrenamed_from: x\n"},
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
		if _, err := Parse(strings.Replace(legacyIngressFile, c[0], c[1], 1), "f"); err == nil || !strings.Contains(err.Error(), "public_ingress") {
			t.Errorf("%s: %v", name, err)
		}
	}
	_, err := Parse(strings.Replace(legacyIngressFile, "8443:8443", "443:8443, 8443:8443", 1), "f")
	if err == nil || !strings.Contains(err.Error(), "docker binds one host port per container port in host mode") {
		t.Errorf("it does not say why: %v", err)
	}
	if _, err := ParseVariant("application: x\n"+minimalIngressFile, "f"); err == nil {
		t.Error("a variant is an ingress")
	}
}
