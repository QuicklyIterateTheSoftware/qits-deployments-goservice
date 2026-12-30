// Package swarm deploys services to a Docker swarm. nodes-control writes them, and says what runs: this service has
// no access to Docker itself (qits-5343, qits-5768).
package swarm

import (
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

// ApplyOutcome is the result of applying a service spec.
type ApplyOutcome string

const (
	ApplyApplied   ApplyOutcome = "APPLIED"
	ApplyHandedOff ApplyOutcome = "HANDED_OFF"
)

// PullStatus is what the registry says of an image.
type PullStatus string

const (
	PullOK           PullStatus = "OK"
	PullImageMissing PullStatus = "IMAGE_MISSING"
	PullAuthRefused  PullStatus = "AUTH_REFUSED"
	PullError        PullStatus = "ERROR"
)

// PullResult is the outcome of asking for an image.
type PullResult struct {
	Status PullStatus
	Detail string
	// Digest is that of the image, sha256:<hex>, when it is there.
	Digest string
	// Unreached: the registry said nothing of the image.
	Unreached bool
}

// ConvergeStatus classifies awaiting a Swarm rolling update / start.
type ConvergeStatus string

const (
	ConvergeHealthy    ConvergeStatus = "HEALTHY"
	ConvergeRolledBack ConvergeStatus = "ROLLED_BACK"
	ConvergeFailed     ConvergeStatus = "FAILED"
	// ConvergeUnknown is no verdict: nodes-control does not answer, or has no result. The deployment is asked
	// for again.
	ConvergeUnknown ConvergeStatus = "UNKNOWN"
)

// ConvergeResult is the outcome of AwaitConverged.
type ConvergeResult struct {
	Status ConvergeStatus
	// Detail is everything known of a failure, log tails included. It is stored on the row.
	Detail string
	// Event is the part of Detail that is published: the sentence and the failed task list.
	Event string
	// Kept says that nodes-control kept the running tasks, as the version changes nothing that they run.
	Kept bool
}

// Poll is a single runtime observation of a service's tasks (HealthGate).
type Poll struct {
	State string
	Gone  string
	// Unanswered: how the service goes, or whether it is there, is not known. Gone says why.
	Unanswered bool
}

// Healthy reports whether observed indicates a healthy running service.
func (p Poll) Healthy() bool {
	return p.Gone == "" && strings.HasSuffix(p.State, "/healthy")
}

// ResourceBinding represents one QITS_RESOURCE_<NAME>_* group injected into a container.
type ResourceBinding struct {
	Name   string            // e.g. "db", "eventstream", "idp", "certificate"
	Values map[string]string // uppercase suffix -> value, e.g. "URL", "USERNAME", "PASSWORD", "CLIENT_ID", "CLIENT_SECRET", "SERIAL"
	// Elsewhere overrides Values when the service runs in another swarm than the platform's own (qits-5946).
	Elsewhere map[string]string
	// Certificate PEM & Key go into Docker Swarm secrets rather than env vars.
	CertPEM string
	CertKey string
	// Temporary is a certificate of the platform's own CA, which nobody outside trusts.
	Temporary bool
}

// RouteLabels holds service-only routing/navigation labels written to Swarm.
type RouteLabels struct {
	Hosts        []string
	Routes       []string
	UpstreamPort int
	ApiDocs      string
	Navigation   []spec.NavigationEntry
}

// AccessShape holds ingress/TLS/public-name settings written to Swarm labels & env.
type AccessShape struct {
	Ingress           spec.Ingress
	TLS               spec.TLSMode
	PublicName        bool
	PublicIngress     bool
	DNSResolver       bool
	CertificateReload spec.CertificateReload
	TakesHostFrom     string
	ServedHosts       []string
}

// ServesTLS reports whether TLS is configured on this service.
func (a AccessShape) ServesTLS() bool {
	return a.TLS == spec.TLSWildcard || a.TLS == spec.TLSOwn
}

// ServiceSpec is the complete desired state passed to Driver.Apply.
type ServiceSpec struct {
	ServiceName      string // wire alias, e.g. dev-qits-ci
	EnvironmentID    string
	EnvironmentName  string
	ApplicationID    string // <envId>:<appName>
	ApplicationName  string
	Variant          string
	DeploymentID     string
	RepositoryID     string // the qits.repository.id resource attribute; "" leaves it out
	ProjectSlug      string // catalog project slug for managed /srv/<project>/<component>/<name> directories
	Component        string // catalog component slug for managed /srv/<project>/<component>/<name> directories
	CutoverStorage   bool   // explicit operator request to switch live Docker named volumes to /srv/<project>/<component>/<name>
	CommitSha        string
	ImageRef         string
	AvailableOnEnv   bool
	Exposure         spec.Exposure
	PlacementNetwork string // qits-net or qits-private (empty for isolated)
	Aliases          []string
	HealthPath       string
	HealthCmd        string
	UpdateOrder      spec.UpdateOrder
	PublishMode      spec.PublishMode
	Replicas         int
	StopGracePeriod  time.Duration
	Memory           string
	CapAdd           []string
	Sysctls          []string
	Volumes          []spec.VolumeSpec
	Binds            []spec.BindSpec
	RetiredMounts    []string // mounts of the live service that this update may drop (mounts.go)
	Publishes        []spec.PublishSpec
	RenamedFrom      string
	// TakesOverPredecessor is set when the renamed_from predecessor is live in this tier: a
	// successor that exists without the predecessor's wire alias is recreated once to gain it.
	TakesOverPredecessor bool
	// PutsBack is set for a version that is requested again as it was, since its successor failed. Its deployment
	// has a result at nodes-control already.
	PutsBack bool
	// RestoredAfter is the failed deployment that this one is restored after, "" for none. When nodes-control does not
	// take it by its own name, it is requested by RestoreName. OwnNameUsedUp is that this is known before.
	RestoredAfter string
	OwnNameUsedUp bool
	// PrivateVolumeSources maps a private volume's target to the volume the deployment already
	// resolved for it (ResolvePrivateVolumes); a target missing here is resolved by Apply.
	PrivateVolumeSources map[string]string
	Routing              RouteLabels
	Access               AccessShape
	Resources            []ResourceBinding
	// ResourcesComplete states that Resources are every resource the deployment declares, so a
	// live QITS_RESOURCE_* key no binding states is a leftover an update removes (qits-5000). A
	// restore, whose bindings are read back and may be partial, leaves it false and keeps them.
	ResourcesComplete bool
	ExtraEnv          map[string]string // from settings + inherited settings
	// WithheldEnv are the stored settings the release retires. The service is not handed them; they are
	// known here so that they are redacted, and so that a restored version that reads them gets them.
	WithheldEnv   map[string]string
	SecretEnvKeys []string // the ExtraEnv and WithheldEnv keys whose setting is flagged secret
	// PublicEndpointHost is where the service registers its https endpoints, "" when it has none.
	PublicEndpointHost string
	// PublicEndpointPort is the port there. A service takes another one with its
	// next deployment, also with an unchanged image. Nothing deploys a service because of it.
	PublicEndpointPort int
	// PublicSessionHost is the DNS name carrying the active public ingress IPv4 address(es)
	// (sessions.ingress.public.<domain>) so services keep a session at each ingress (qits-5943 / qits-5995).
	PublicSessionHost  string
	TrustAnchorsPEM    string
	TrustAnchorsDigest string
	CertificateSerial  string
	// CertificateTemporary marks the public ingress as running with a temporary certificate, which a
	// further temporary one may replace. No other service is marked.
	CertificateTemporary bool
}

// RunningImageInfo is returned by Driver.RunningImage for startup self-deploy adoption.
type RunningImageInfo struct {
	Image        string
	DeploymentID string
	Updating     bool // something is under way at the service
}
