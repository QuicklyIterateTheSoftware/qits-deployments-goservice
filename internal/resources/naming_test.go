package resources

import (
	"reflect"
	"regexp"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

func TestServerForExposure(t *testing.T) {
	if ServerForExposure(spec.ExposurePrivate) != ServerPrivate {
		t.Fatal("a private application's databases live on the private server")
	}
	for _, e := range []spec.Exposure{spec.ExposurePublic, spec.ExposureIsolated, ""} {
		if ServerForExposure(e) != ServerPublic {
			t.Fatalf("exposure %q must map to the public server", e)
		}
	}
}

func TestServerHostAndJDBCURL(t *testing.T) {
	if got := ServerHost(ServerPublic, "dev"); got != "dev-qits-oci-postgresql" {
		t.Fatalf("public host %q", got)
	}
	if got := ServerHost(ServerPrivate, "dev"); got != "dev-qits-oci-postgresql-private" {
		t.Fatalf("private host %q", got)
	}
	if got := JDBCURL(ServerPrivate, "prod", "qits_ci"); got != "jdbc:postgresql://prod-qits-oci-postgresql-private:5432/qits_ci" {
		t.Fatalf("jdbc url %q", got)
	}
}

func TestTheDefaultDatabaseIsTheApplicationNameWithoutTheQitsPrefix(t *testing.T) {
	got, err := Resolve("qits-artifacts", "dev", []spec.ResourceSpec{{Type: spec.ResourcePostgres, Name: "db"}})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, []Resolved{{Type: spec.ResourcePostgres, Name: "db", Database: "qits_artifacts", Role: "qits_artifacts"}}) {
		t.Fatalf("resolved %+v", got)
	}
	// Dashes become underscores, because a dash is not a postgres identifier character here.
	if ConventionDatabase("qits-platform-deployments") != "qits_platform_deployments" {
		t.Fatal("dashes must become underscores")
	}
	// A name without the prefix keeps the whole of itself, lowercased.
	if ConventionDatabase("Gateway") != "qits_gateway" {
		t.Fatal("a name without the prefix keeps the whole of itself")
	}
	if MonitorRoleFor("qits-ci") != "qits_ci_monitor" {
		t.Fatal("monitor role")
	}
	// An explicit database wins over the convention.
	got, err = Resolve("qits-something", "dev", []spec.ResourceSpec{{Type: spec.ResourcePostgres, Name: "db", Database: "qits_chosen"}})
	if err != nil || got[0].Database != "qits_chosen" || got[0].Role != "qits_chosen" {
		t.Fatalf("explicit database: %+v %v", got, err)
	}
}

func TestTwoResourcesWhoseDefaultsCollideAreRefusedAfterResolution(t *testing.T) {
	_, err := Resolve("qits-twice", "dev", []spec.ResourceSpec{
		{Type: spec.ResourcePostgres, Name: "primary"},
		{Type: spec.ResourcePostgres, Name: "replica"},
	})
	mustContain(t, err, "qits_twice", "name one of them explicitly")
}

func TestResolveRefusals(t *testing.T) {
	cases := map[string]struct {
		app      string
		declared []spec.ResourceSpec
		want     string
	}{
		"duplicate name":       {"qits-a", []spec.ResourceSpec{{Type: spec.ResourcePostgres, Name: "db"}, {Type: spec.ResourcePostgresMonitor, Name: "db"}}, "duplicate resource name"},
		"invalid database":     {"qits-a", []spec.ResourceSpec{{Type: spec.ResourcePostgres, Name: "db", Database: "not_qits"}}, "Invalid database name"},
		"invalid convention":   {"qits-a.b", []spec.ResourceSpec{{Type: spec.ResourcePostgres, Name: "db"}}, "Invalid database name"},
		"invalid monitor role": {"qits-a.b", []spec.ResourceSpec{{Type: spec.ResourcePostgresMonitor, Name: "stats"}}, "Invalid database name"},
		"invalid idp client":   {strings.Repeat("a", 63), []spec.ResourceSpec{{Type: spec.ResourceIdpClient, Name: "idp"}}, "idp client id"},
		"unknown type":         {"qits-a", []spec.ResourceSpec{{Type: "redis", Name: "cache"}}, "unknown resource type"},
	}
	for name, c := range cases {
		_, err := Resolve(c.app, "dev", c.declared)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: got %v, want %q", name, err, c.want)
		}
	}
}

func TestResolveKeepsTheMonitorTypeAndNoDatabase(t *testing.T) {
	got, err := Resolve("qits-mon", "dev", []spec.ResourceSpec{
		{Type: spec.ResourcePostgresMonitor, Name: "stats"},
		{Type: spec.ResourceIdpClient, Name: "whatever"},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []Resolved{
		{Type: spec.ResourcePostgresMonitor, Name: "stats", Role: "qits_mon_monitor"},
		// The idp client's resource is always called idp, and its id is the wire alias.
		{Type: spec.ResourceIdpClient, Name: "idp", ClientID: "dev-qits-mon"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("resolved %+v", got)
	}
	if got, err := Resolve("qits-none", "dev", nil); err != nil || len(got) != 0 {
		t.Fatalf("nothing declared: %+v %v", got, err)
	}
}

// RotationGuardTest: the D9 guard's decision. The id this process is signed in as is never rotated,
// and nothing else is refused for being qits-deployments'. main.go trims QITS_RESOURCE_IDP_CLIENT_ID
// before it reaches OwnClientID, so the Java whitespace cases arrive here already trimmed.
func TestRotationGuard(t *testing.T) {
	cases := []struct {
		own, app, client string
		refused          bool
	}{
		// The id this process is signed in as is refused.
		{"qits-deployments", "qits-deployments-goservice", "qits-deployments", true},
		{"dev-qits-deployments", "qits-deployments-goservice", "dev-qits-deployments", true},
		// The recovery path: running as the bootstrap client, the derived client is rotated.
		{"qits-deployments", "qits-deployments-goservice", "dev-qits-deployments", false},
		// Another application's client is allowed.
		{"qits-deployments", "qits-ci", "dev-qits-ci", false},
		// Not knowing who it is, it keeps the wider refusal for both deployer names.
		{"", "qits-deployments-goservice", "dev-qits-deployments-goservice", true},
		{"", "qits-deployments", "dev-qits-deployments", true},
		{"", "qits-ci", "dev-qits-ci", false},
	}
	for _, c := range cases {
		p := &Provisioner{OwnClientID: c.own}
		if got := p.rotationRefused(c.app, c.client); got != c.refused {
			t.Errorf("rotationRefused(own=%q, %q, %q) = %v, want %v", c.own, c.app, c.client, got, c.refused)
		}
	}
}

func TestHelpers(t *testing.T) {
	pw, err := randomHexPassword()
	if err != nil || !regexp.MustCompile(`^[0-9a-f]{32}$`).MatchString(pw) {
		t.Fatalf("password %q %v", pw, err)
	}
	if got := redact("pw=s3cret admin=adm1n s3cret", "s3cret", "", "adm1n"); got != "pw=*** admin=*** ***" {
		t.Fatalf("redact %q", got)
	}
	if got := conditionalAlterRole("qits_x", true); got != "ALTER ROLE qits_x WITH LOGIN PASSWORD :'role_password';" {
		t.Fatalf("rotate %q", got)
	}
	if got := conditionalAlterRole("qits_x", false); !strings.HasPrefix(got, "--") {
		t.Fatalf("no rotate must be a comment, got %q", got)
	}
	jdbc := []struct{ raw, host, db string }{
		{"jdbc:postgresql://dev-qits-oci-postgresql:5432/qits_deployments", "dev-qits-oci-postgresql", "qits_deployments"},
		{" jdbc:postgresql://h:5432/qits_a?sslmode=disable ", "h", "qits_a"},
		{"jdbc:postgresql://h:5432/nested/qits_b", "h", "qits_b"},
		{"jdbc:postgresql://[::1/qits_c", "", "qits_c"},
		{"jdbc:%zz", "", ""},
		{"jdbc:postgresql://h:5432/", "h", ""},
	}
	for _, c := range jdbc {
		if h, d := parseJDBCHostAndDB(c.raw); h != c.host || d != c.db {
			t.Errorf("parseJDBCHostAndDB(%q) = %q, %q; want %q, %q", c.raw, h, d, c.host, c.db)
		}
	}
	if (&Provisioner{}).log() == nil {
		t.Fatal("log falls back to the default logger")
	}
}
