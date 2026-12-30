package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

// TrustAnchorsDigest hashes a PEM bundle identically to DeploymentDriver.trustAnchorsDigest.
func TrustAnchorsDigest(pem string) string {
	if strings.TrimSpace(pem) == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(pem))
	return hex.EncodeToString(sum[:])
}

// Swarm service and network labels matching qits-deployments-service's DeploymentDriver byte-for-byte.
const (
	LabelPrefix            = "qits.platform.deployments."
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

// LabelNameWaits is "true" on the new copy of a service that moves to another node (qits-5939), until it was tested:
// qits-dns answers with it only when no other copy has an address (qits-5938).
const LabelNameWaits = LabelPrefix + "name-waits"

// LabelCertificateTemporary is "true" on a public ingress that runs with a temporary certificate. An
// ingress without it that has a serial counts as trusted, as does one from before this label.
const LabelCertificateTemporary = LabelPrefix + "certificate-temporary"

// Deployer-injected environment variable names matching DeploymentDriver.
const (
	EnvEnvironment      = "QITS_ENVIRONMENT"
	EnvApplication      = "QITS_APPLICATION"
	EnvVariant          = "QITS_VARIANT"
	EnvDomain           = "QITS_DOMAIN"
	EnvTrustAnchors     = "QITS_TRUST_ANCHORS"
	EnvResourcePrefix   = "QITS_RESOURCE_"
	EnvServerPassword   = "POSTGRES_PASSWORD"
	EnvTLSCertFile      = "QITS_TLS_CERT_FILE"
	EnvTLSKeyFile       = "QITS_TLS_KEY_FILE"
	EnvServedHosts      = "QITS_SERVED_HOSTS"
	TLSMountTarget      = "/run/qits/tls"
	CertificateResource = "certificate"
	DefaultUpstreamPort = 8080
)

// Where a service with an https endpoint registers it (qits-5006). The table is handed to nobody any more
// (qits-5263), but the public ingress still reads it, so its name stays refused as a setting.
const (
	EnvPublicEndpointTable = "QITS_PUBLIC_ENDPOINT_TABLE"
	EnvPublicEndpointHost  = "QITS_PUBLIC_ENDPOINT_HOST"
	EnvPublicEndpointPort  = "QITS_PUBLIC_ENDPOINT_PORT"
	EnvPublicSessionHost   = "QITS_PUBLIC_SESSION_HOST"
)

// IdpRegistrarKeys are the settings of qits-idp that name who may write what the credential of a service
// states, and who may manage service clients. Everybody with qits:system may write a setting, so as one
// each would let any service name itself (qits-5401).
var IdpRegistrarKeys = []string{
	"QITS_IDP_SERVICE_PROJECT_REGISTRARS",
	"QITS_IDP_PUBLIC_ENDPOINT_REGISTRARS",
	"QITS_IDP_SERVICE_CLIENT_MANAGERS",
}

// LabelledService is a running swarm service and its labels, as nodes-control says them.
type LabelledService struct {
	Service string
	Labels  map[string]string
}

// UnknownService is a service that is there, and of which it is not known now what it has.
type UnknownService struct {
	Service     string
	Application string // <environment id>:<name>, "" when that is not known either
	// Dark says that it is at home in another swarm than the platform's own, which says nothing now. So it is not even
	// known whether it still is there.
	Dark bool
}

// MayBeIn reports whether the service may be one of an environment.
func (u UnknownService) MayBeIn(envID string) bool {
	env, _, known := strings.Cut(u.Application, ":")
	return !known || env == envID
}

// MayBeOf reports whether the service may be the one of a place, which is recorded under the name recorded.
func (u UnknownService) MayBeOf(envID, appName, recorded string) bool {
	env, app, known := strings.Cut(u.Application, ":")
	return !known || env == envID && (app == appName || u.Service == recorded || u.Service == "qits_"+recorded)
}

// UnknownNames are the names of the services.
func UnknownNames(unknown []UnknownService) string {
	names := make([]string, len(unknown))
	for i, u := range unknown {
		names[i] = u.Service
	}
	return strings.Join(names, ", ")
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
