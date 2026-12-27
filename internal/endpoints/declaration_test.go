package endpoints

import (
	"reflect"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

func TestParse(t *testing.T) {
	got, err := Parse("version: 1\nendpoints:\n  - https: /join          # a comment\n    cookies: [state, lang]\n  - port: 27812/udp\n  - https: /join/x\n", "f")
	want := []Endpoint{{Kind: apigen.DeclaredEndpointKindHttps.String(), Target: "/join", Cookies: []string{"lang", "state"}}, {Kind: apigen.DeclaredEndpointKindPort.String(), Target: "27812/udp"}, {Kind: apigen.DeclaredEndpointKindHttps.String(), Target: "/join/x"}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("%+v, %v", got, err)
	}
	if got, err := Parse("version: 1\nendpoints: []\n", "f"); err != nil || len(got) != 0 {
		t.Fatalf("%+v, %v", got, err)
	}
}

func TestParseRefusesTheWholeFile(t *testing.T) {
	const head = "version: 1\nendpoints:\n"
	for raw, want := range map[string]string{
		"":                                                  "missing required `version: 1`",
		"endpoints: []\n":                                   "missing required `version: 1`",
		"version: 2\nendpoints: []\n":                       "unsupported version 2",
		"version: 1\n":                                      "missing required `endpoints:`",
		"version: 1\nendpoints:\n":                          "missing required `endpoints:`",
		"version: 1\nendpoints: /join\n":                    "cannot unmarshal",
		"version: 1\nclaims: []\n":                          "claims not found",
		"version: 1\nversion: 1\n":                          "already defined",
		"version: 1\nendpoints: [\n":                        "yaml:",
		head + "  - prefix: /join\n":                        "prefix not found",
		head + "  - https: /a\n    port: 1/tcp\n":           "exactly one of",
		head + "  - cookies: [a]\n":                         "exactly one of",
		head + "  - https: join\n":                          "invalid public prefix",
		head + "  - https: /../x\n":                         "invalid public prefix",
		head + "  - https: /auth/x\n":                       "overlaps reserved prefix",
		head + "  - https: /a\n  - https: /a\n":             "duplicate public prefix",
		head + "  - https: /" + strings.Repeat("a", 200):    "longer than 200",
		head + "  - https: /a\n    cookies: [qits-session]": "reserved for platform login",
		head + "  - https: /a\n    cookies: [a, b, c]\n  - https: /b\n    cookies: [d, e]\n": "5 cookie names, at most 4",
		head + "  - port: 27812\n":                        "invalid port `27812`",
		head + "  - port: 027812/udp\n":                   "invalid port",
		head + "  - port: 65536/udp\n":                    "at most 65535",
		head + "  - port: 1/sctp\n":                       "invalid port",
		head + "  - port: 1/udp\n  - port: 1/udp\n":       "duplicate port",
		head + "  - port: 1/udp\n    cookies: [a]\n":      "only an https endpoint has cookies",
		head + "  - port: 1/udp\n    access: key\n":       "only an https endpoint has an access",
		head + "  - port: 1/udp\n    on_demand: true\n":   "only an https endpoint opens on demand",
		head + "  - https: /a\n    on_demand: maybe\n":    "cannot unmarshal",
		"version: 1\non_demand: true\nendpoints: []\n":    "field on_demand not found",
		head + "  - https: /a\n    access: closed\n":      "the access of /a is open or key, not \"closed\"",
		head + "  - https: /a\n    access: \"\"\n":        "the access of /a is open or key, not \"\"",
		head + "  - https: /a\n    access: [key]\n":       "cannot unmarshal",
		head + "  - https: /a\n    issuer: true\n":        "field issuer not found",
		"version: 1\nissuer: yes please\nendpoints: []\n": "cannot unmarshal",
		head + strings.Repeat("  - https: /a\n", 33):      "33 endpoints, at most 32",
		"version: 1\nendpoints: []\n---\nversion: 1\n":    "more than one document",
	} {
		got, err := Parse(raw, "the-file")
		if err == nil || got != nil || !strings.HasPrefix(err.Error(), "the-file: ") || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "\n") {
			t.Errorf("%q: %v, %v; want %q", raw, got, err, want)
		}
	}
}

func TestAPortMustBePublishedWithItsProtocol(t *testing.T) {
	eps := []Endpoint{{Kind: apigen.DeclaredEndpointKindPort.String(), Target: "443/tcp"}, {Kind: apigen.DeclaredEndpointKindPort.String(), Target: "443/udp"}, {Kind: apigen.DeclaredEndpointKindPort.String(), Target: "8443/tcp"}, {Kind: apigen.DeclaredEndpointKindHttps.String(), Target: "/a"}}
	matchPublishes(eps, []spec.PublishSpec{{Published: "443", Target: 8443, Protocol: "tcp"}})
	if eps[0].Refused != "" || eps[3].Refused != "" {
		t.Fatalf("%+v", eps)
	}
	for _, e := range eps[1:3] {
		if !strings.Contains(e.Refused, "matches no `publishes:` entry") || !strings.Contains(e.Refused, "it publishes 443/tcp") {
			t.Fatalf("%+v", e)
		}
	}
	matchPublishes(eps, nil)
	if !strings.Contains(eps[0].Refused, "it publishes nothing") {
		t.Fatalf("%+v", eps[0])
	}
}

// qits-5197: `access: open | key` on a path, open when it says none, and the file's `issuer:` on
// each path. Nested paths of one file may have another access each.
func TestParseTheAccessAndTheIssuer(t *testing.T) {
	https := apigen.DeclaredEndpointKindHttps.String()
	got, err := Parse("version: 1\nissuer: true\nendpoints:\n  - https: /join\n    access: open\n  - https: /join/sh\n    access: key\n"+
		"  - https: /join/nodes-agent\n    access: key\n  - port: 27812/udp\n", "f")
	want := []Endpoint{
		{Kind: https, Target: "/join", Issuer: true},
		{Kind: https, Target: "/join/sh", Access: "key", Issuer: true},
		{Kind: https, Target: "/join/nodes-agent", Access: "key", Issuer: true},
		{Kind: apigen.DeclaredEndpointKindPort.String(), Target: "27812/udp"},
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("%+v, %v", got, err)
	}
	if got[0].AccessOf() != "open" || got[1].AccessOf() != "key" {
		t.Fatalf("%q %q", got[0].AccessOf(), got[1].AccessOf())
	}
	for _, issuer := range []string{"", "issuer: false\n"} {
		got, err := Parse("version: 1\n"+issuer+"endpoints:\n  - https: /a\n", "f")
		if err != nil || !reflect.DeepEqual(got, []Endpoint{{Kind: https, Target: "/a"}}) {
			t.Fatalf("%q: %+v, %v", issuer, got, err)
		}
	}
}

// qits-5479, qits-5395: each path says for itself whether it opens on demand.
func TestParseOnDemand(t *testing.T) {
	https := apigen.DeclaredEndpointKindHttps.String()
	got, err := Parse("version: 1\nendpoints:\n  - https: /join\n    on_demand: true\n  - https: /join/sh\n    access: key\n    on_demand: true\n"+
		"  - https: /a\n    on_demand: false\n  - https: /b\n", "f")
	want := []Endpoint{
		{Kind: https, Target: "/join", OnDemand: true},
		{Kind: https, Target: "/join/sh", Access: "key", OnDemand: true},
		{Kind: https, Target: "/a"},
		{Kind: https, Target: "/b"},
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("%+v, %v", got, err)
	}
}
