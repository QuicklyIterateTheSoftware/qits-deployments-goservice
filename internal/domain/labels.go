package domain

// Swarm service and network labels matching qits-deployments-service's DeploymentDriver byte-for-byte.
const (
	LabelPrefix            = "qits.platform.deployments."
	LabelPublicClaims      = LabelPrefix + "public-claims"
	LabelTrustAnchors      = LabelPrefix + "trust-anchors"
	LabelEnvironment       = LabelPrefix + "environment"
	LabelApplication       = LabelPrefix + "application"
	LabelDeployment        = LabelPrefix + "deployment"
	LabelAvailableOnEnv    = LabelPrefix + "available-on-env"
	LabelNetwork           = LabelPrefix + "network"
	LabelAppName           = LabelPrefix + "app-name"
	LabelExposure          = LabelPrefix + "exposure"
	LabelPlacement         = LabelPrefix + "placement"
	LabelHosts             = LabelPrefix + "hosts"
	LabelRoutes            = LabelPrefix + "routes"
	LabelUpstreamPort      = LabelPrefix + "upstream-port"
	LabelApiDocs           = LabelPrefix + "api-docs"
	LabelNavigation        = LabelPrefix + "navigation"
	LabelIngress           = LabelPrefix + "ingress"
	LabelTakesHostFrom     = LabelPrefix + "takes-host-from"
	LabelPublicName        = LabelPrefix + "public-name"
	LabelTLS               = LabelPrefix + "tls"
	LabelCertificateReload = LabelPrefix + "certificate-reload"
	LabelCertificateSerial = LabelPrefix + "certificate-serial"
	LabelServedHosts       = LabelPrefix + "served-hosts"
)

// Deployer-injected environment variable names matching DeploymentDriver.
const (
	EnvEnvironment       = "QITS_ENVIRONMENT"
	EnvApplication       = "QITS_APPLICATION"
	EnvVariant           = "QITS_VARIANT"
	EnvDomain            = "QITS_DOMAIN"
	EnvTrustAnchors      = "QITS_TRUST_ANCHORS"
	EnvPublicClaimTable  = "QITS_PUBLIC_CLAIM_TABLE"
	EnvResourcePrefix    = "QITS_RESOURCE_"
	EnvServerPassword    = "POSTGRES_PASSWORD"
	EnvTLSCertFile       = "QITS_TLS_CERT_FILE"
	EnvTLSKeyFile        = "QITS_TLS_KEY_FILE"
	EnvServedHosts       = "QITS_SERVED_HOSTS"
	TLSMountTarget       = "/run/qits/tls"
	CertificateResource  = "certificate"
	DefaultUpstreamPort  = 8080
)

// LabelledService is a running swarm service and its labels read from Docker.
type LabelledService struct {
	Service string
	Labels  map[string]string
}

// Label returns the value of key, or "" if absent.
func (s LabelledService) Label(key string) string {
	if s.Labels == nil {
		return ""
	}
	return s.Labels[key]
}

// HasLabel reports whether key is present in Labels.
func (s LabelledService) HasLabel(key string) bool {
	if s.Labels == nil {
		return false
	}
	_, ok := s.Labels[key]
	return ok
}
