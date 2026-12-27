package domain

// Swarm service and network labels matching qits-deployments-service's DeploymentDriver byte-for-byte.
const (
	LabelPrefix            = "qits.platform.deployments."
	LabelPublicClaims      = LabelPrefix + "public-claims"
	LabelPublicIngress     = LabelPrefix + "public-ingress"
	LabelPublicEndpoints   = LabelPrefix + "public-endpoints" // no longer written, see publicingress.CheckRollout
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

// LabelCertificateTemporary is "true" on a public ingress that runs with a temporary certificate. An
// ingress without it that has a serial counts as trusted, as does one from before this label.
const LabelCertificateTemporary = LabelPrefix + "certificate-temporary"

// The labels that let a release which changes nothing keep the running task (qits-4730).
const (
	// LabelSpecHash is the fingerprint of what the last Apply asked swarm to run, the deployment
	// and the commit left out (swarm.SpecHash). A service label only: it never changes a task.
	LabelSpecHash = LabelPrefix + "spec-hash"
	// LabelTaskDeployment names the deployment whose tasks still run after a release that changed
	// nothing kept them: their container label names it, while the service label names the
	// release. Every Apply removes it, since the tasks it starts are its own.
	LabelTaskDeployment = LabelPrefix + "task-deployment"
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

// Where a service with an https endpoint registers it (qits-5006). The table is handed to nobody any more
// (qits-5263), but the public ingress still reads it, so its name stays refused as a setting.
const (
	EnvPublicEndpointTable = "QITS_PUBLIC_ENDPOINT_TABLE"
	EnvPublicEndpointHost  = "QITS_PUBLIC_ENDPOINT_HOST"
	EnvPublicEndpointPort  = "QITS_PUBLIC_ENDPOINT_PORT"
)

// IdpRegistrarKeys are the settings of qits-idp that name who may write what the credential of a service
// states, and who may manage service clients. Everybody with qits:system may write a setting, so as one
// each would let any service name itself (qits-5401).
var IdpRegistrarKeys = []string{
	"QITS_IDP_SERVICE_PROJECT_REGISTRARS",
	"QITS_IDP_PUBLIC_ENDPOINT_REGISTRARS",
	"QITS_IDP_SERVICE_CLIENT_MANAGERS",
}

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
