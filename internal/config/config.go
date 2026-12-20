// Package config reads qits-deployments-goservice settings from the environment.
package config

import (
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds every runtime setting of qits-deployments-goservice.
type Config struct {
	Addr               string
	TLSAddr            string
	Ingress            Ingress
	DBRetryDeadline    time.Duration
	Domain             string
	Environment        string
	LegacyURL          string
	TogglesURL         string
	TogglesPollEvery   time.Duration
	TogglesEnabled     bool
	GithostURL         string
	EgressURL          string
	ProjectsURL        string
	ReleaseURL         string
	CertificatesURL    string
	ArtifactsURL       string
	ObserveInterval    time.Duration
	OwedSweepInterval  time.Duration
	HoldSweepInterval  time.Duration
	ContainerRuntime   string
	RegistryAuth       bool
	ImageRepository    string
	PostgresAdminUser  string
	PostgresAdminPass  string
}

// Ingress controls direct TLS, credential normalization, and CORS when the deployer hands over a
// certificate (`tls: wildcard`).
type Ingress struct {
	TLS  bool
	Gate bool
	CORS bool
}

// Load reads Config from environment variables and validates required origins.
func Load() (Config, error) {
	domain := strings.TrimSpace(os.Getenv("QITS_DOMAIN"))
	envName := strings.TrimSpace(os.Getenv("QITS_ENVIRONMENT"))
	if envName == "" {
		envName = "dev"
	}

	legacyURL := strings.TrimSpace(os.Getenv("QITS_DEPLOYMENTS_LEGACY_URL"))
	if legacyURL == "" {
		legacyURL = fmt.Sprintf("http://%s-qits-deployments:8080", envName)
	}
	if _, err := url.ParseRequestURI(legacyURL); err != nil {
		return Config{}, fmt.Errorf("invalid QITS_DEPLOYMENTS_LEGACY_URL %q: %w", legacyURL, err)
	}

	togglesURL := strings.TrimSpace(os.Getenv("QITS_TOGGLES_URL"))
	if togglesURL == "" {
		togglesURL = strings.TrimSpace(os.Getenv("QITS_DEPLOYMENTS_TOGGLES_URL"))
	}
	if togglesURL == "" && domain != "" {
		togglesURL = "https://toggles.qits." + domain
	}

	githostURL := envOrDomain("QITS_DEPLOYMENTS_GIT_HOST_URL", "QITS_PLATFORM_DEPLOYMENTS_GIT_HOST_URL", domain, "githost", "")
	egressURL := envOrDomain("QITS_DEPLOYMENTS_EGRESS_URL", "QITS_PLATFORM_DEPLOYMENTS_EGRESS_URL", domain, "egress", "/egress/api")
	projectsURL := envOrDomain("QITS_DEPLOYMENTS_PROJECTS_URL", "QITS_PLATFORM_DEPLOYMENTS_PROJECTS_URL", domain, "projects", "/projects/api")
	releaseURL := envOrDomain("QITS_DEPLOYMENTS_RELEASE_URL", "QITS_PLATFORM_DEPLOYMENTS_RELEASE_URL", domain, "release", "/release/api")
	certsURL := envOrDomain("QITS_DEPLOYMENTS_CERTIFICATES_URL", "QITS_PLATFORM_DEPLOYMENTS_CERTIFICATES_URL", domain, "certificates", "/certificates/api/public-certificate")
	artifactsURL := strings.TrimSpace(os.Getenv("QITS_DEPLOYMENTS_ARTIFACTS_URL"))
	if artifactsURL == "" {
		artifactsURL = strings.TrimSpace(os.Getenv("QITS_PLATFORM_DEPLOYMENTS_ARTIFACTS_URL"))
	}
	if artifactsURL == "" && domain != "" {
		artifactsURL = "https://registry.qits." + domain
	}

	dbRetry, err := parseDurationEnv("QITS_DEPLOYMENTS_DB_RETRY_DEADLINE", "QITS_PLATFORM_DEPLOYMENTS_DB_RETRY_DEADLINE", 15*time.Second)
	if err != nil {
		return Config{}, err
	}
	togglesPoll, err := parseDurationEnv("QITS_DEPLOYMENTS_TOGGLES_POLL_INTERVAL", "QITS_PLATFORM_DEPLOYMENTS_TOGGLES_POLL_INTERVAL", 5*time.Second)
	if err != nil {
		return Config{}, err
	}

	cfg := Config{
		Addr:        envOrDefault("QITS_HTTP_ADDR", ":8080"),
		TLSAddr:     envOrDefault("QITS_HTTPS_ADDR", ":443"),
		Ingress: Ingress{
			TLS:  boolEnv("QITS_INGRESS_TLS_ENABLED", true),
			Gate: boolEnv("QITS_INGRESS_AUTH_ENABLED", true),
			CORS: boolEnv("QITS_INGRESS_CORS_ENABLED", true),
		},
		DBRetryDeadline:   dbRetry,
		Domain:            domain,
		Environment:       envName,
		LegacyURL:         strings.TrimRight(legacyURL, "/"),
		TogglesURL:        strings.TrimRight(togglesURL, "/"),
		TogglesPollEvery:  togglesPoll,
		TogglesEnabled:    boolEnv("QITS_DEPLOYMENTS_TOGGLES_ENABLED", togglesURL != ""),
		GithostURL:        strings.TrimRight(githostURL, "/"),
		EgressURL:         strings.TrimRight(egressURL, "/"),
		ProjectsURL:       strings.TrimRight(projectsURL, "/"),
		ReleaseURL:        strings.TrimRight(releaseURL, "/"),
		CertificatesURL:   strings.TrimRight(certsURL, "/"),
		ArtifactsURL:      strings.TrimRight(artifactsURL, "/"),
		ObserveInterval:   secondsEnv("QITS_DEPLOYMENTS_OBSERVE_INTERVAL_SECONDS", "QITS_PLATFORM_DEPLOYMENTS_OBSERVE_INTERVAL_SECONDS", 30),
		OwedSweepInterval: secondsEnv("QITS_DEPLOYMENTS_OWED_RELEASE_SWEEP_SECONDS", "QITS_PLATFORM_DEPLOYMENTS_OWED_RELEASE_SWEEP_SECONDS", 60),
		HoldSweepInterval: secondsEnv("QITS_DEPLOYMENTS_HOLD_ISSUE_SWEEP_SECONDS", "QITS_PLATFORM_DEPLOYMENTS_HOLD_ISSUE_SWEEP_SECONDS", 300),
		ContainerRuntime:  envPairDefault("QITS_DEPLOYMENTS_CONTAINER_RUNTIME", "QITS_PLATFORM_DEPLOYMENTS_CONTAINER_RUNTIME", "docker"),
		RegistryAuth:      boolEnvPair("QITS_DEPLOYMENTS_REGISTRY_AUTH", "QITS_PLATFORM_DEPLOYMENTS_REGISTRY_AUTH", false),
		ImageRepository:   envOrDefault("QITS_ARTIFACTS_IMAGE_REPOSITORY", "qits"),
		PostgresAdminUser: envPairDefault("QITS_DEPLOYMENTS_POSTGRES_ADMIN_USERNAME", "QITS_PLATFORM_DEPLOYMENTS_POSTGRES_ADMIN_USERNAME", "postgres"),
		PostgresAdminPass: envPairDefault("QITS_DEPLOYMENTS_POSTGRES_ADMIN_PASSWORD", "QITS_PLATFORM_DEPLOYMENTS_POSTGRES_ADMIN_PASSWORD", ""),
	}
	return cfg, nil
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
