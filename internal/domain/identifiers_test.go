package domain

import (
	"errors"
	"net/http"
	"strings"
	"testing"
)

// requireBadRequest asserts err is a 400 HTTPError.
func requireBadRequest(t *testing.T, err error, input string) {
	t.Helper()
	var he *HTTPError
	if !errors.As(err, &he) || he.Status != http.StatusBadRequest {
		t.Fatalf("%q: want a 400 HTTPError, got %v", input, err)
	}
}

func ptr(s string) *string { return &s }

// Ported from PdIdentifiersTest.

func TestRequireNameAcceptsADNSLabel(t *testing.T) {
	for _, name := range []string{"qits-platform-deployments", "dev", "a1", "a", strings.Repeat("a", 63)} {
		got, err := RequireName(name, "service name")
		if err != nil || got != name {
			t.Fatalf("%q: got (%q, %v)", name, got, err)
		}
	}
}

func TestRequireNameRefusesAnythingOutsideTheLabelCharset(t *testing.T) {
	for _, name := range []string{"", " ", "Dev", "qits_cd", "qits.cd", "qits cd", "sh;rm", "-dev", "dev-", strings.Repeat("a", 64)} {
		_, err := RequireName(name, "environment name")
		requireBadRequest(t, err, name)
		if !strings.Contains(err.Error(), "Invalid environment name") {
			t.Fatalf("%q: message names what was refused: %v", name, err)
		}
	}
}

func TestRequireBranch(t *testing.T) {
	for _, b := range []string{"main", "environment/dev", "release/1.2.3"} {
		if got, err := RequireBranch(b); err != nil || got != b {
			t.Fatalf("%q: got (%q, %v)", b, got, err)
		}
	}
	for _, b := range []string{"", "a..b", "a//b", "trailing/", "main.lock", "-dash", "with space"} {
		_, err := RequireBranch(b)
		requireBadRequest(t, err, b)
	}
}

func TestRequireHealthPath(t *testing.T) {
	for _, p := range []string{"/deployments/q/health/ready", "/q/health/ready", "/healthz"} {
		if got, err := RequireHealthPath(p); err != nil || got != p {
			t.Fatalf("%q: got (%q, %v)", p, got, err)
		}
	}
	for _, p := range []string{"", "healthz", "/ok; curl evil|sh", "/ok && rm -rf /", "/ok$(id)", "/ok`id`", "/ok health", "/ok\"", "/ok'", "/q&whoami"} {
		_, err := RequireHealthPath(p)
		requireBadRequest(t, err, p)
	}
}

func TestRequireResourceName(t *testing.T) {
	for _, n := range []string{"db", "read-replica", strings.Repeat("a", 32)} {
		if got, err := RequireResourceName(n); err != nil || got != n {
			t.Fatalf("%q: got (%q, %v)", n, got, err)
		}
	}
	for _, n := range []string{"", " ", "DB", "1db", "-db", "db-", "db_name", "db name", "db=x", strings.Repeat("a", 33)} {
		_, err := RequireResourceName(n)
		requireBadRequest(t, err, n)
	}
}

func TestRequireDatabaseName(t *testing.T) {
	for _, n := range []string{"qits_deployments", "qits_a", "qits_" + strings.Repeat("a", 58)} {
		if got, err := RequireDatabaseName(n); err != nil || got != n {
			t.Fatalf("%q: got (%q, %v)", n, got, err)
		}
	}
	for _, n := range []string{"", "postgres", "template0", "template1", "pg_catalog", "qits_", "QITS_x", "qits_x-y", "qits_x; drop database postgres", "qits_" + strings.Repeat("a", 59)} {
		_, err := RequireDatabaseName(n)
		requireBadRequest(t, err, n)
	}
}

func TestRequireSettingKey(t *testing.T) {
	for _, k := range []string{"A", "_X", "QITS_FOO_1", strings.Repeat("A", 255)} {
		if got, err := RequireSettingKey(k); err != nil || got != k {
			t.Fatalf("%q: got (%q, %v)", k, got, err)
		}
	}
	for _, k := range []string{"", "lower", "1ABC", "A-B", "A B", strings.Repeat("A", 256)} {
		_, err := RequireSettingKey(k)
		requireBadRequest(t, err, k)
		if k != "" && len(k) < 10 && !strings.Contains(err.Error(), "'"+k+"'") {
			t.Fatalf("%q: message quotes the key: %v", k, err)
		}
	}
}

func TestRequireWritableSettingKey(t *testing.T) {
	if got, err := RequireWritableSettingKey("QITS_EDGE_ACME_EMAIL"); err != nil || got != "QITS_EDGE_ACME_EMAIL" {
		t.Fatalf("got (%q, %v)", got, err)
	}
	_, err := RequireWritableSettingKey("bad-key")
	requireBadRequest(t, err, "bad-key")
	_, err = RequireWritableSettingKey(TrustAnchorsKey)
	requireBadRequest(t, err, TrustAnchorsKey)
	if !strings.Contains(err.Error(), "written by the deployer itself") {
		t.Fatalf("trust anchors refusal explains itself: %v", err)
	}
}

func TestNetworksAndWireAlias(t *testing.T) {
	if got := BundleNetwork("dev"); got != "qits-env-dev" {
		t.Fatalf("BundleNetwork = %q", got)
	}
	if got := ApplicationNetwork("dev", "qits-ci"); got != "qits-env-dev-qits-ci" {
		t.Fatalf("ApplicationNetwork = %q", got)
	}
	// The wire alias is tier-qualified for every service, the former platform plane included.
	cases := map[[2]string]string{
		{"dev", "qits-platform-idp"}: "dev-qits-platform-idp",
		{"dev", "qits-gateway"}:      "dev-qits-gateway",
		{"prod", "qits-gateway"}:     "prod-qits-gateway",
	}
	for in, want := range cases {
		if got := WireAlias(in[0], in[1]); got != want {
			t.Fatalf("WireAlias(%v) = %q, want %q", in, got, want)
		}
	}
	// Two tiers' copies of one application never share an address.
	if WireAlias("dev", "qits-gateway") == WireAlias("prod", "qits-gateway") {
		t.Fatal("dev and prod aliases collide")
	}
}

func TestApplicationKeyIsJoinableFromBothSides(t *testing.T) {
	if got := ApplicationKeyOf(ptr("env-1"), "qits-workspaces"); got != "env-1:qits-workspaces" {
		t.Fatalf("got %q", got)
	}
	if got := ApplicationKeyOf(ptr("env-dev"), "qits-ci"); got != "env-dev:qits-ci" {
		t.Fatalf("got %q", got)
	}
	if got := ApplicationKeyOf(nil, "qits-ci"); got != ":qits-ci" {
		t.Fatalf("no tier: got %q", got)
	}

	k, err := ParseApplicationKey("env-dev:qits-ci")
	if err != nil || k.EnvironmentID != "env-dev" || k.ApplicationName != "qits-ci" {
		t.Fatalf("parse: %+v %v", k, err)
	}
	// A cached `platform:` id parses as a tier named platform, which names no tier.
	k, err = ParseApplicationKey("platform:qits-ci")
	if err != nil || k.EnvironmentID != "platform" {
		t.Fatalf("platform parse: %+v %v", k, err)
	}
	for _, bad := range []string{"", "nocolon", ":qits-ci", "env-dev:"} {
		_, err := ParseApplicationKey(bad)
		requireBadRequest(t, err, bad)
		if !strings.Contains(err.Error(), "is not an application id") {
			t.Fatalf("%q: %v", bad, err)
		}
	}
}

func TestImageTagPrefersTheVersionOverTheSha(t *testing.T) {
	if got := ImageTag(ptr("2026.812.90042"), ptr("abc")); got != "2026.812.90042" {
		t.Fatalf("got %q", got)
	}
	if got := ImageTag(ptr(""), ptr("abc")); got != "abc" {
		t.Fatalf("empty version falls back to sha: %q", got)
	}
	if got := ImageTag(nil, ptr("abc")); got != "abc" {
		t.Fatalf("nil version falls back to sha: %q", got)
	}
	if got := ImageTag(nil, nil); got != "" {
		t.Fatalf("neither: %q", got)
	}
}

func TestLooksSecret(t *testing.T) {
	for _, k := range []string{"REGISTRY_AUTH", "api_key", "MY_SECRET_THING", "GH_TOKEN", "DB_PASSWORD", "AWS_CREDENTIALS"} {
		if !LooksSecret(k) {
			t.Fatalf("%q should look secret", k)
		}
	}
	for _, k := range []string{"QITS_DOMAIN", "AUTHOR", "KEYBOARD", "LOG_LEVEL"} {
		if LooksSecret(k) {
			t.Fatalf("%q should not look secret", k)
		}
	}
}

func TestKeptByDeployer(t *testing.T) {
	for _, k := range []string{
		"QITS_ENVIRONMENT", "QITS_APPLICATION", "QITS_VARIANT", "QITS_DOMAIN", "QITS_TRUST_ANCHORS",
		"QITS_PUBLIC_CLAIM_TABLE", "OTEL_RESOURCE_ATTRIBUTES", "QUARKUS_OTEL_RESOURCE_ATTRIBUTES",
		"OTEL_SERVICE_NAME", "QUARKUS_OTEL_SERVICE_NAME", "QITS_RESOURCE_DB_URL",
	} {
		if !KeptByDeployer(k) {
			t.Fatalf("%q is the deployer's", k)
		}
	}
	for _, k := range []string{"QITS_RESOURCE_DB_MOVE", "QITS_EDGE_ACME_EMAIL", "LOG_LEVEL"} {
		if KeptByDeployer(k) {
			t.Fatalf("%q is not the deployer's", k)
		}
	}
}

func TestEveryResourceKeyButTheCertificatesLeavesWithItsResource(t *testing.T) {
	for _, k := range []string{"QITS_RESOURCE_DB_URL", "QITS_RESOURCE_IDP_CLIENT_SECRET", "QITS_RESOURCE_STATS_MOVE"} {
		if !LeavesWithItsResource(k) {
			t.Fatalf("%q leaves with its resource", k)
		}
	}
	for _, k := range []string{"QITS_RESOURCE_CERTIFICATE_SERIAL", "QITS_RESOURCE_CERTIFICATE_PEM", "QITS_ENVIRONMENT", "OTEL_SERVICE_NAME", "LOG_LEVEL"} {
		if LeavesWithItsResource(k) {
			t.Fatalf("%q does not", k)
		}
	}
}

func TestFormatError(t *testing.T) {
	if got := FormatError("boom", "Internal Server Error"); got != "boom" {
		t.Fatalf("got %q", got)
	}
	if got := FormatError("  \t", "Not Found"); got != "Not Found" {
		t.Fatalf("blank falls back: %q", got)
	}
}
