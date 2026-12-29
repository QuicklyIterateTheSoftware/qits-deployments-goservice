// Package config reads qits-deployments-goservice settings from the environment.
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
)

// Config holds every runtime setting of qits-deployments-goservice.
type Config struct {
	Addr            string
	TLSAddr         string
	Ingress         Ingress
	DBRetryDeadline time.Duration
	Domain          string
	Environment     string
	GithostURL      string
	EgressURL       string
	ProjectsURL     string
	ReleaseURL      string
	TogglesURL      string // an origin, without a path
	CertificatesURL string
	ArtifactsURL    string
	// NodesURL is the origin of nodes-control, "" without a platform domain.
	NodesURL string
	// NodesAlias is the host and port under which Docker knows it in the private network.
	NodesAlias string
	// NodesSwarm is how nodes-control knows this swarm. Empty is Docker's own id of it.
	NodesSwarm string
	// NewServicesAtNodes has nodes-control make the services that Docker does not have yet.
	NewServicesAtNodes bool
	ObserveInterval    time.Duration
	OwedSweepInterval  time.Duration
	HoldSweepInterval  time.Duration
	ContainerRuntime   string
	RegistryAuth       bool
	ImageRepository    string
	PostgresAdminUser  string
	PostgresAdminPass  string
	// DatabaseDropHold names databases the retired-database sweep never drops.
	DatabaseDropHold []string
	// DatabaseDropSweepInterval is how often the retired-database sweep runs.
	DatabaseDropSweepInterval time.Duration
	// PullRetryDelays are the waits between the attempts of an image pull that failed with an
	// error (Java qits.deployments.pull-retry-delays): 5s,15s,40s, four attempts in about a minute.
	PullRetryDelays []time.Duration
}

// Ingress controls direct TLS, credential normalization, and CORS when the deployer hands over a
// certificate (`tls: wildcard`).
type Ingress struct {
	TLS  bool
	Gate bool
	CORS bool
}

// NodesControl is the service that is called as nodes-control, and at which host. There is none with a stated
// NodesURL, which may be any address.
func (c Config) NodesControl() domain.Called {
	service, _, dialled := strings.Cut(c.NodesAlias, ":")
	if !dialled {
		return domain.Called{}
	}
	return domain.Called{Service: service, Host: strings.TrimPrefix(c.NodesURL, "https://")}
}

// Load reads Config from environment variables and validates required origins.
func Load() (Config, error) {
	domain := strings.TrimSpace(os.Getenv("QITS_DOMAIN"))
	envName := strings.TrimSpace(os.Getenv("QITS_ENVIRONMENT"))
	if envName == "" {
		envName = "dev"
	}

	githostURL := envOrDomain("QITS_DEPLOYMENTS_GIT_HOST_URL", "QITS_PLATFORM_DEPLOYMENTS_GIT_HOST_URL", domain, "githost", "")
	egressURL := envOrDomain("QITS_DEPLOYMENTS_EGRESS_URL", "QITS_PLATFORM_DEPLOYMENTS_EGRESS_URL", domain, "egress", "/egress/api")
	projectsURL := envOrDomain("QITS_DEPLOYMENTS_PROJECTS_URL", "QITS_PLATFORM_DEPLOYMENTS_PROJECTS_URL", domain, "projects", "/projects/api")
	releaseURL := envOrDomain("QITS_DEPLOYMENTS_RELEASE_URL", "QITS_PLATFORM_DEPLOYMENTS_RELEASE_URL", domain, "release", "/release/api")
	togglesURL := envOrDomain("QITS_DEPLOYMENTS_TOGGLES_URL", "QITS_PLATFORM_DEPLOYMENTS_TOGGLES_URL", domain, "toggles", "")
	certsURL := envOrDomain("QITS_DEPLOYMENTS_CERTIFICATES_URL", "QITS_PLATFORM_DEPLOYMENTS_CERTIFICATES_URL", domain, "certificates", "/certificates/api/public-certificate")
	artifactsURL := strings.TrimSpace(os.Getenv("QITS_DEPLOYMENTS_ARTIFACTS_URL"))
	if artifactsURL == "" {
		artifactsURL = strings.TrimSpace(os.Getenv("QITS_PLATFORM_DEPLOYMENTS_ARTIFACTS_URL"))
	}
	if artifactsURL == "" && domain != "" {
		artifactsURL = "https://registry.qits." + domain
	}

	// nodes-control is of another project, so its host has no qits label.
	nodesURL, nodesAlias := strings.TrimSpace(os.Getenv("QITS_DEPLOYMENTS_NODES_URL")), ""
	if nodesURL == "" && domain != "" {
		nodesURL, nodesAlias = "https://nodes."+domain, envName+"-nodes-control:443"
	}

	newAtNodes := false
	switch home := strings.TrimSpace(os.Getenv("QITS_DEPLOYMENTS_NEW_SERVICE_HOME")); home {
	case "", "docker":
	case "nodes":
		if newAtNodes = true; nodesURL == "" {
			return Config{}, errors.New("QITS_DEPLOYMENTS_NEW_SERVICE_HOME is nodes, but there is no address of nodes-control: set QITS_DOMAIN or QITS_DEPLOYMENTS_NODES_URL")
		}
	default:
		return Config{}, fmt.Errorf("QITS_DEPLOYMENTS_NEW_SERVICE_HOME must be docker or nodes, not %q", home)
	}

	dbRetry, err := parseDurationEnv("QITS_DEPLOYMENTS_DB_RETRY_DEADLINE", "QITS_PLATFORM_DEPLOYMENTS_DB_RETRY_DEADLINE", 15*time.Second)
	if err != nil {
		return Config{}, err
	}

	pullRetryDelays, err := durationListEnv("QITS_DEPLOYMENTS_PULL_RETRY_DELAYS", "QITS_PLATFORM_DEPLOYMENTS_PULL_RETRY_DELAYS",
		[]time.Duration{5 * time.Second, 15 * time.Second, 40 * time.Second})
	if err != nil {
		return Config{}, err
	}

	cfg := Config{
		Addr:    envOrDefault("QITS_HTTP_ADDR", ":8080"),
		TLSAddr: envOrDefault("QITS_HTTPS_ADDR", ":443"),
		Ingress: Ingress{
			TLS:  boolEnv("QITS_INGRESS_TLS_ENABLED", true),
			Gate: boolEnv("QITS_INGRESS_AUTH_ENABLED", true),
			CORS: boolEnv("QITS_INGRESS_CORS_ENABLED", true),
		},
		DBRetryDeadline:           dbRetry,
		Domain:                    domain,
		Environment:               envName,
		GithostURL:                strings.TrimRight(githostURL, "/"),
		EgressURL:                 strings.TrimRight(egressURL, "/"),
		ProjectsURL:               strings.TrimRight(projectsURL, "/"),
		ReleaseURL:                strings.TrimRight(releaseURL, "/"),
		TogglesURL:                strings.TrimRight(togglesURL, "/"),
		CertificatesURL:           strings.TrimRight(certsURL, "/"),
		ArtifactsURL:              strings.TrimRight(artifactsURL, "/"),
		NodesURL:                  strings.TrimRight(nodesURL, "/"),
		NodesAlias:                nodesAlias,
		NodesSwarm:                strings.TrimSpace(os.Getenv("QITS_DEPLOYMENTS_NODES_SWARM")),
		NewServicesAtNodes:        newAtNodes,
		ObserveInterval:           secondsEnv("QITS_DEPLOYMENTS_OBSERVE_INTERVAL_SECONDS", "QITS_PLATFORM_DEPLOYMENTS_OBSERVE_INTERVAL_SECONDS", 30),
		OwedSweepInterval:         secondsEnv("QITS_DEPLOYMENTS_OWED_RELEASE_SWEEP_SECONDS", "QITS_PLATFORM_DEPLOYMENTS_OWED_RELEASE_SWEEP_SECONDS", 60),
		HoldSweepInterval:         secondsEnv("QITS_DEPLOYMENTS_HOLD_ISSUE_SWEEP_SECONDS", "QITS_PLATFORM_DEPLOYMENTS_HOLD_ISSUE_SWEEP_SECONDS", 300),
		ContainerRuntime:          envPairDefault("QITS_DEPLOYMENTS_CONTAINER_RUNTIME", "QITS_PLATFORM_DEPLOYMENTS_CONTAINER_RUNTIME", "docker"),
		RegistryAuth:              boolEnvPair("QITS_DEPLOYMENTS_REGISTRY_AUTH", "QITS_PLATFORM_DEPLOYMENTS_REGISTRY_AUTH", false),
		ImageRepository:           envOrDefault("QITS_ARTIFACTS_IMAGE_REPOSITORY", "qits"),
		PostgresAdminUser:         envPairDefault("QITS_DEPLOYMENTS_POSTGRES_ADMIN_USERNAME", "QITS_PLATFORM_DEPLOYMENTS_POSTGRES_ADMIN_USERNAME", "postgres"),
		PostgresAdminPass:         envPairDefault("QITS_DEPLOYMENTS_POSTGRES_ADMIN_PASSWORD", "QITS_PLATFORM_DEPLOYMENTS_POSTGRES_ADMIN_PASSWORD", ""),
		DatabaseDropHold:          listEnv("QITS_DEPLOYMENTS_DATABASE_DROP_HOLD"),
		PullRetryDelays:           pullRetryDelays,
		DatabaseDropSweepInterval: secondsEnv("QITS_DEPLOYMENTS_DATABASE_DROP_SWEEP_SECONDS", "QITS_PLATFORM_DEPLOYMENTS_DATABASE_DROP_SWEEP_SECONDS", 3600),
	}
	return cfg, nil
}

// listEnv reads a comma-separated list: spaces trimmed, empty entries dropped.
func listEnv(key string) []string {
	var out []string
	for _, v := range strings.Split(os.Getenv(key), ",") {
		if v = strings.TrimSpace(v); v != "" {
			out = append(out, v)
		}
	}
	return out
}

func envOrDefault(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func envPairDefault(primary, legacy, def string) string {
	if v := strings.TrimSpace(os.Getenv(primary)); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv(legacy)); v != "" {
		return v
	}
	return def
}

func envOrDomain(primary, legacy, domain, host, path string) string {
	if v := envPairDefault(primary, legacy, ""); v != "" {
		return v
	}
	if domain == "" {
		return ""
	}
	return "https://" + host + ".qits." + domain + path
}

func boolEnv(key string, def bool) bool {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return def
	}
	return b
}

func boolEnvPair(primary, legacy string, def bool) bool {
	if v := strings.TrimSpace(os.Getenv(primary)); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	return boolEnv(legacy, def)
}

func secondsEnv(primary, legacy string, defSeconds int) time.Duration {
	raw := envPairDefault(primary, legacy, "")
	if raw == "" {
		return time.Duration(defSeconds) * time.Second
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return time.Duration(defSeconds) * time.Second
	}
	return time.Duration(n) * time.Second
}

// durationListEnv reads a comma-separated list of durations (`5s,15s,40s`, ISO `PT5S` too). Unset
// is def; an explicit empty list (`,`) or `none` means no retries.
func durationListEnv(primary, legacy string, def []time.Duration) ([]time.Duration, error) {
	raw := envPairDefault(primary, legacy, "")
	if raw == "" {
		return def, nil
	}
	if strings.EqualFold(raw, "none") {
		return nil, nil
	}
	var out []time.Duration
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		d, err := time.ParseDuration(strings.ToLower(strings.TrimPrefix(strings.ToUpper(part), "PT")))
		if err != nil || d < 0 {
			return nil, fmt.Errorf("invalid duration %q in %s (%q)", part, primary, raw)
		}
		out = append(out, d)
	}
	return out, nil
}

func parseDurationEnv(primary, legacy string, def time.Duration) (time.Duration, error) {
	raw := envPairDefault(primary, legacy, "")
	if raw == "" {
		return def, nil
	}
	normalized := strings.ToLower(strings.TrimPrefix(strings.ToUpper(raw), "PT"))
	d, err := time.ParseDuration(normalized)
	if err != nil {
		return 0, fmt.Errorf("invalid duration %q for %s: %w", raw, primary, err)
	}
	return d, nil
}
