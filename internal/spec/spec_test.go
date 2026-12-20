package spec

import (
	"os"
	"path/filepath"
	"testing"
)

func TestParseOwnDeploymentsYmlAndJavaDeploymentsYml(t *testing.T) {
	ownPath := filepath.Join("..", "..", ".config", "qits", "deployments.yml")
	raw, err := os.ReadFile(ownPath)
	if err != nil {
		t.Fatal(err)
	}
	s, err := Parse(string(raw), ownPath)
	if err != nil {
		t.Fatalf("failed parsing own deployments.yml: %v", err)
	}
	if s.Host != "deployments" || s.TakesHostFrom != "" {
		t.Fatalf("unexpected host/takes_host_from: %+v", s)
	}
	if s.UpdateOrder != UpdateOrderStopFirst || s.Exposure != ExposurePrivate || s.TLS != TLSWildcard || s.Ingress != IngressDirect {
		t.Fatalf("unexpected deployment flags: %+v", s)
	}
	if len(s.Navigation) != 2 || s.Navigation[1].Subpath != "deployment-requests" {
		t.Fatalf("unexpected navigation: %+v", s.Navigation)
	}
	if len(s.Resources) != 3 || s.Resources[0].Database != "qits_deployments" || s.Resources[1].Database != "qits_deployments_go_eventstream" || s.Resources[2].Type != ResourceIdpClient {
		t.Fatalf("unexpected resources: %+v", s.Resources)
	}
	if len(s.Binds) != 1 || s.Binds[0].Source != "/var/run/docker.sock" {
		t.Fatalf("unexpected binds: %+v", s.Binds)
	}
}

func TestParserRejections(t *testing.T) {
	cases := []struct {
		name string
		raw  string
	}{
		{"unknown key", "port: 8080\n"},
		{"indented", "  application: foo\n"},
		{"both exposure", "exposure: both\n"},
		{"edge ingress", "ingress: edge\n"},
		{"direct without tls", "ingress: direct\n"},
		{"replicas with stop-first", "replicas: 2\nupdate_order: stop-first\n"},
		{"cap with CAP_ prefix", "cap_add: CAP_NET_ADMIN\n"},
		{"isolated with routes", "exposure: isolated\nroutes: /foo\n"},
		{"api-docs outside routes", "routes: /a\napi-docs: /b/swagger\n"},
		{"memory too small", "memory: 4m\n"},
		{"health_path and health_cmd", "health_path: /q/health\nhealth_cmd: true\n"},
		{"idp reserved resource name", "resources: postgresql:idp\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Parse(tc.raw, "test.yml"); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}
