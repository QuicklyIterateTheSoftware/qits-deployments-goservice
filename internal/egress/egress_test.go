package egress

import (
	"slices"
	"testing"
)

func TestParseApplicationAndProject(t *testing.T) {
	appYAML := `---
version: 1
routes:
  - name: hetzner
    target: https://api.hetzner.cloud
    secret: HETZNER_DNS
    inject: bearer
    methods: [PUT, GET, POST, DELETE]
  - name: local-githost
    target: platform:githost
    methods:
      - GET
`
	routes, err := ParseApplication(appYAML, "egress.yml")
	if err != nil {
		t.Fatalf("ParseApplication failed: %v", err)
	}
	if len(routes) != 2 {
		t.Fatalf("expected 2 routes, got %d", len(routes))
	}
	if !slices.Equal(routes[0].Methods, []string{"DELETE", "GET", "POST", "PUT"}) {
		t.Fatalf("expected sorted methods, got %v", routes[0].Methods)
	}
	if routes[0].Secret == nil || *routes[0].Secret != "HETZNER_DNS" {
		t.Fatalf("unexpected secret: %v", routes[0].Secret)
	}
	if routes[1].Secret != nil || routes[1].Inject != nil {
		t.Fatalf("platform route must have nil secret/inject: %+v", routes[1])
	}

	projYAML := `version: 1
routes:
  - name: github
    target: https://api.github.com
    secret: GITHUB_READ
    inject: header:X-Api-Key
    for: application:qits-ci
    methods: [GET]
`
	pRoutes, err := ParseProject(projYAML, "egress.yml", "my-proj")
	if err != nil {
		t.Fatalf("ParseProject failed: %v", err)
	}
	if *pRoutes[0].Secret != "PROJECT_MY_PROJ_GITHUB_READ" {
		t.Fatalf("expected prefixed secret, got %q", *pRoutes[0].Secret)
	}
	if pRoutes[0].ForApplication == nil || *pRoutes[0].ForApplication != "qits-ci" {
		t.Fatalf("expected forApplication=qits-ci, got %v", pRoutes[0].ForApplication)
	}

	// Reject plain http, tabs, PROJECT_ in app file, platform in project file.
	if _, err := ParseApplication("version: 1\nroutes:\n  - name: a\n    target: http://example.com\n    secret: S\n    inject: bearer\n    methods: [GET]\n", "test"); err == nil {
		t.Fatal("expected error for plain http")
	}
	if _, err := ParseApplication("version: 1\n\troutes: []\n", "test"); err == nil {
		t.Fatal("expected error for tab indentation")
	}
	if _, err := ParseApplication("version: 1\nroutes:\n  - name: a\n    target: https://a.test\n    secret: PROJECT_X\n    inject: bearer\n    methods: [GET]\n", "test"); err == nil {
		t.Fatal("expected error for PROJECT_ secret in application file")
	}
	if _, err := ParseProject("version: 1\nroutes:\n  - name: a\n    target: platform:idp\n    methods: [GET]\n", "test", "qits"); err == nil {
		t.Fatal("expected error for platform target in project file")
	}
}
