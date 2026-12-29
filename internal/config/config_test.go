package config

import (
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
)

// clear blanks every variable Load reads, so a test starts from nothing.
func clearEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{
		"QITS_DOMAIN", "QITS_ENVIRONMENT", "QITS_HTTP_ADDR", "QITS_HTTPS_ADDR",
		"QITS_INGRESS_TLS_ENABLED", "QITS_INGRESS_AUTH_ENABLED", "QITS_INGRESS_CORS_ENABLED",
		"QITS_ARTIFACTS_IMAGE_REPOSITORY",
	} {
		t.Setenv(k, "")
	}
	for _, tail := range []string{
		"GIT_HOST_URL", "EGRESS_URL", "PROJECTS_URL", "RELEASE_URL", "TOGGLES_URL", "CERTIFICATES_URL", "ARTIFACTS_URL",
		"DB_RETRY_DEADLINE", "OBSERVE_INTERVAL_SECONDS", "OWED_RELEASE_SWEEP_SECONDS",
		"HOLD_ISSUE_SWEEP_SECONDS", "CONTAINER_RUNTIME", "REGISTRY_AUTH",
		"POSTGRES_ADMIN_USERNAME", "POSTGRES_ADMIN_PASSWORD", "DATABASE_DROP_HOLD", "DATABASE_DROP_SWEEP_SECONDS",
		"PULL_RETRY_DELAYS",
	} {
		t.Setenv("QITS_DEPLOYMENTS_"+tail, "")
		t.Setenv("QITS_PLATFORM_DEPLOYMENTS_"+tail, "")
	}
}

func mustLoad(t *testing.T) Config {
	t.Helper()
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestDefaultsWithoutAnEnvironment(t *testing.T) {
	clearEnv(t)
	cfg := mustLoad(t)
	if cfg.Addr != ":8080" || cfg.TLSAddr != ":443" || cfg.Environment != "dev" {
		t.Errorf("addresses/environment: %+v", cfg)
	}
	if !cfg.Ingress.TLS || !cfg.Ingress.Gate || !cfg.Ingress.CORS {
		t.Errorf("ingress defaults are all on: %+v", cfg.Ingress)
	}
	if cfg.DBRetryDeadline != 15*time.Second || cfg.ObserveInterval != 30*time.Second ||
		cfg.OwedSweepInterval != time.Minute || cfg.HoldSweepInterval != 5*time.Minute {
		t.Errorf("durations: %+v", cfg)
	}
	if cfg.ContainerRuntime != "docker" || cfg.RegistryAuth || cfg.ImageRepository != "qits" ||
		cfg.PostgresAdminUser != "postgres" || cfg.PostgresAdminPass != "" {
		t.Errorf("runtime defaults: %+v", cfg)
	}
	// No domain, no explicit URL: no peer URL is invented.
	if cfg.GithostURL != "" || cfg.EgressURL != "" || cfg.ProjectsURL != "" || cfg.ReleaseURL != "" || cfg.TogglesURL != "" ||
		cfg.CertificatesURL != "" || cfg.ArtifactsURL != "" {
		t.Errorf("urls without a domain: %+v", cfg)
	}
}

// Port of CertificatesUrlConfigTest: the certificates URL by the service host name.
func TestPeerURLsFollowTheDomain(t *testing.T) {
	clearEnv(t)
	t.Setenv("QITS_DOMAIN", " example.test ")
	cfg := mustLoad(t)
	want := map[string][2]string{
		"githost":      {cfg.GithostURL, "https://githost.qits.example.test"},
		"egress":       {cfg.EgressURL, "https://egress.qits.example.test/egress/api"},
		"projects":     {cfg.ProjectsURL, "https://projects.qits.example.test/projects/api"},
		"release":      {cfg.ReleaseURL, "https://release.qits.example.test/release/api"},
		"toggles":      {cfg.TogglesURL, "https://toggles.qits.example.test"},
		"certificates": {cfg.CertificatesURL, "https://certificates.qits.example.test/certificates/api/public-certificate"},
		"artifacts":    {cfg.ArtifactsURL, "https://registry.qits.example.test"},
	}
	for name, p := range want {
		if p[0] != p[1] {
			t.Errorf("%s url = %q, want %q", name, p[0], p[1])
		}
	}
	if cfg.Domain != "example.test" {
		t.Errorf("domain %q", cfg.Domain)
	}
}

func TestExplicitURLsWinAndLoseTheirTrailingSlash(t *testing.T) {
	clearEnv(t)
	t.Setenv("QITS_DOMAIN", "example.test")
	t.Setenv("QITS_DEPLOYMENTS_CERTIFICATES_URL", "https://own.internal/certs/")
	t.Setenv("QITS_PLATFORM_DEPLOYMENTS_CERTIFICATES_URL", "https://legacy.internal/certs")
	t.Setenv("QITS_PLATFORM_DEPLOYMENTS_GIT_HOST_URL", "http://legacy-git:3000/")
	t.Setenv("QITS_DEPLOYMENTS_ARTIFACTS_URL", "https://reg.internal//")
	cfg := mustLoad(t)
	if cfg.CertificatesURL != "https://own.internal/certs" {
		t.Errorf("QITS_ beats QITS_PLATFORM_: %q", cfg.CertificatesURL)
	}
	if cfg.GithostURL != "http://legacy-git:3000" {
		t.Errorf("the legacy name is the fallback: %q", cfg.GithostURL)
	}
	if cfg.ArtifactsURL != "https://reg.internal" {
		t.Errorf("artifacts: %q", cfg.ArtifactsURL)
	}
}

func TestArtifactsURLFallsBackToTheLegacyName(t *testing.T) {
	clearEnv(t)
	t.Setenv("QITS_DOMAIN", "example.test")
	t.Setenv("QITS_PLATFORM_DEPLOYMENTS_ARTIFACTS_URL", "https://legacy-reg.internal")
	if got := mustLoad(t).ArtifactsURL; got != "https://legacy-reg.internal" {
		t.Errorf("artifacts: %q", got)
	}
}

func TestEnvPairPrecedence(t *testing.T) {
	clearEnv(t)
	t.Setenv("QITS_PLATFORM_DEPLOYMENTS_CONTAINER_RUNTIME", "podman")
	t.Setenv("QITS_PLATFORM_DEPLOYMENTS_POSTGRES_ADMIN_USERNAME", "legacy-admin")
	t.Setenv("QITS_DEPLOYMENTS_POSTGRES_ADMIN_USERNAME", " admin ")
	t.Setenv("QITS_PLATFORM_DEPLOYMENTS_POSTGRES_ADMIN_PASSWORD", "legacy-secret")
	t.Setenv("QITS_ENVIRONMENT", "prod")
	t.Setenv("QITS_HTTP_ADDR", ":9090")
	t.Setenv("QITS_HTTPS_ADDR", ":9443")
	t.Setenv("QITS_ARTIFACTS_IMAGE_REPOSITORY", "mine")
	cfg := mustLoad(t)
	if cfg.ContainerRuntime != "podman" || cfg.PostgresAdminUser != "admin" || cfg.PostgresAdminPass != "legacy-secret" {
		t.Errorf("%+v", cfg)
	}
	if cfg.Environment != "prod" || cfg.Addr != ":9090" || cfg.TLSAddr != ":9443" || cfg.ImageRepository != "mine" {
		t.Errorf("%+v", cfg)
	}
}

func TestBooleans(t *testing.T) {
	clearEnv(t)
	t.Setenv("QITS_INGRESS_TLS_ENABLED", "false")
	t.Setenv("QITS_INGRESS_AUTH_ENABLED", "garbage") // unparsable: the default stays
	t.Setenv("QITS_INGRESS_CORS_ENABLED", "0")
	cfg := mustLoad(t)
	if cfg.Ingress.TLS || !cfg.Ingress.Gate || cfg.Ingress.CORS {
		t.Errorf("%+v", cfg.Ingress)
	}

	// boolEnvPair: primary when it parses, else the legacy name, else the default.
	cases := []struct {
		primary, legacy string
		def, want       bool
	}{
		{"true", "false", false, true},
		{"false", "true", true, false},
		{"", "true", false, true},
		{"nonsense", "true", false, true},
		{"nonsense", "", true, true},
		{"", "", false, false},
	}
	for _, c := range cases {
		t.Setenv("QITS_DEPLOYMENTS_REGISTRY_AUTH", c.primary)
		t.Setenv("QITS_PLATFORM_DEPLOYMENTS_REGISTRY_AUTH", c.legacy)
		if got := boolEnvPair("QITS_DEPLOYMENTS_REGISTRY_AUTH", "QITS_PLATFORM_DEPLOYMENTS_REGISTRY_AUTH", c.def); got != c.want {
			t.Errorf("boolEnvPair(%+v) = %v", c, got)
		}
	}
	t.Setenv("QITS_DEPLOYMENTS_REGISTRY_AUTH", "true")
	if !mustLoad(t).RegistryAuth {
		t.Error("registry auth is on")
	}
}

func TestSeconds(t *testing.T) {
	clearEnv(t)
	t.Setenv("QITS_DEPLOYMENTS_OBSERVE_INTERVAL_SECONDS", "7")
	t.Setenv("QITS_PLATFORM_DEPLOYMENTS_OWED_RELEASE_SWEEP_SECONDS", "11")
	t.Setenv("QITS_DEPLOYMENTS_HOLD_ISSUE_SWEEP_SECONDS", "not-a-number")
	cfg := mustLoad(t)
	if cfg.ObserveInterval != 7*time.Second || cfg.OwedSweepInterval != 11*time.Second ||
		cfg.HoldSweepInterval != 300*time.Second {
		t.Errorf("%v %v %v", cfg.ObserveInterval, cfg.OwedSweepInterval, cfg.HoldSweepInterval)
	}
}

func TestDBRetryDeadline(t *testing.T) {
	clearEnv(t)
	for raw, want := range map[string]time.Duration{"PT30S": 30 * time.Second, "2m": 2 * time.Minute, "pt1m": time.Minute} {
		t.Setenv("QITS_DEPLOYMENTS_DB_RETRY_DEADLINE", raw)
		if got := mustLoad(t).DBRetryDeadline; got != want {
			t.Errorf("%s: %v, want %v", raw, got, want)
		}
	}
	t.Setenv("QITS_DEPLOYMENTS_DB_RETRY_DEADLINE", "")
	t.Setenv("QITS_PLATFORM_DEPLOYMENTS_DB_RETRY_DEADLINE", "PT5S")
	if got := mustLoad(t).DBRetryDeadline; got != 5*time.Second {
		t.Errorf("legacy name: %v", got)
	}
	t.Setenv("QITS_DEPLOYMENTS_DB_RETRY_DEADLINE", "soon")
	_, err := Load()
	if err == nil || !strings.Contains(err.Error(), "QITS_DEPLOYMENTS_DB_RETRY_DEADLINE") || !strings.Contains(err.Error(), `"soon"`) {
		t.Fatalf("an unparsable deadline must stop Load, naming the variable: %v", err)
	}
}

func TestDatabaseDropSettings(t *testing.T) {
	clearEnv(t)
	cfg := mustLoad(t)
	if cfg.DatabaseDropHold != nil || cfg.DatabaseDropSweepInterval != time.Hour {
		t.Fatalf("defaults: hold %q, every %s", cfg.DatabaseDropHold, cfg.DatabaseDropSweepInterval)
	}
	t.Setenv("QITS_DEPLOYMENTS_DATABASE_DROP_HOLD", " qits_projects, ,qits_epics ,, qits_ci")
	t.Setenv("QITS_DEPLOYMENTS_DATABASE_DROP_SWEEP_SECONDS", "60")
	cfg = mustLoad(t)
	if strings.Join(cfg.DatabaseDropHold, "|") != "qits_projects|qits_epics|qits_ci" || cfg.DatabaseDropSweepInterval != time.Minute {
		t.Fatalf("set: hold %q, every %s", cfg.DatabaseDropHold, cfg.DatabaseDropSweepInterval)
	}
}

func TestPullRetryDelaysDefaultToThreeWaitsInAboutAMinute(t *testing.T) {
	clearEnv(t)
	got := mustLoad(t).PullRetryDelays
	want := []time.Duration{5 * time.Second, 15 * time.Second, 40 * time.Second}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Fatalf("PullRetryDelays = %v, want %v", got, want)
	}
}

func TestPullRetryDelaysAreReadFromEitherNameAndNoneTurnsThemOff(t *testing.T) {
	clearEnv(t)
	t.Setenv("QITS_PLATFORM_DEPLOYMENTS_PULL_RETRY_DELAYS", "10ms, PT2S")
	if got := mustLoad(t).PullRetryDelays; len(got) != 2 || got[0] != 10*time.Millisecond || got[1] != 2*time.Second {
		t.Fatalf("legacy name: %v", got)
	}
	t.Setenv("QITS_DEPLOYMENTS_PULL_RETRY_DELAYS", "none")
	if got := mustLoad(t).PullRetryDelays; len(got) != 0 {
		t.Fatalf("none: %v", got)
	}
	t.Setenv("QITS_DEPLOYMENTS_PULL_RETRY_DELAYS", "5s,soon")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "soon") {
		t.Fatalf("an unreadable delay refuses to start, naming it: %v", err)
	}
}

func TestTheAddressOfNodesControl(t *testing.T) {
	clearEnv(t)
	for _, k := range []string{"QITS_DEPLOYMENTS_NODES_URL", "QITS_DEPLOYMENTS_NODES_SWARM"} {
		t.Setenv(k, "")
	}
	if cfg := mustLoad(t); cfg.NodesURL != "" {
		t.Fatalf("an address without a domain: %q", cfg.NodesURL)
	}
	t.Setenv("QITS_DOMAIN", "example.test")
	if cfg := mustLoad(t); cfg.NodesURL != "https://nodes.example.test" || cfg.NodesAlias != "dev-nodes-control:443" || cfg.NodesSwarm != "" {
		t.Fatalf("%q %q %q", cfg.NodesURL, cfg.NodesAlias, cfg.NodesSwarm)
	}
	if got := mustLoad(t).NodesControl(); got != (domain.Called{Service: "dev-nodes-control", Host: "nodes.example.test"}) {
		t.Fatalf("%+v", got)
	}
	t.Setenv("QITS_DEPLOYMENTS_NODES_URL", "http://127.0.0.1:8080/")
	t.Setenv("QITS_DEPLOYMENTS_NODES_SWARM", "home")
	if cfg := mustLoad(t); cfg.NodesURL != "http://127.0.0.1:8080" || cfg.NodesAlias != "" || cfg.NodesSwarm != "home" {
		t.Fatalf("%q %q %q", cfg.NodesURL, cfg.NodesAlias, cfg.NodesSwarm)
	}
	if got := mustLoad(t).NodesControl(); got != (domain.Called{}) {
		t.Fatalf("%+v", got)
	}
}

func TestTheHomeOfNewServices(t *testing.T) {
	clearEnv(t)
	t.Setenv("QITS_DEPLOYMENTS_NODES_URL", "")
	t.Setenv("QITS_DOMAIN", "example.test")
	for value, want := range map[string]bool{"": false, "docker": false, " nodes ": true} {
		t.Setenv("QITS_DEPLOYMENTS_NEW_SERVICE_HOME", value)
		if cfg := mustLoad(t); cfg.NewServicesAtNodes != want {
			t.Errorf("%q: %v", value, cfg.NewServicesAtNodes)
		}
	}
	t.Setenv("QITS_DEPLOYMENTS_NEW_SERVICE_HOME", "node")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), `docker or nodes, not "node"`) {
		t.Errorf("another value refuses to start: %v", err)
	}
	t.Setenv("QITS_DOMAIN", "")
	t.Setenv("QITS_DEPLOYMENTS_NEW_SERVICE_HOME", "nodes")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "no address of nodes-control") {
		t.Errorf("without nodes-control it refuses to start: %v", err)
	}
}
