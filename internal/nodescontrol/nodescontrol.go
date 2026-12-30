// Package nodescontrol is this service's client of the swarm services of nodes-control (qits-5343;
// nodes-control-goservice, docs/contract.md, section 16). It has only what the deployer asks for. Every call
// carries the service's own bearer, whose qits:system passes every route there.
package nodescontrol

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-integrations-golib/httpx"
)

// Consumer is the name under which nodes-control keeps this service's requests.
const Consumer = "qits-deployments"

// LabelID is what a service carries that nodes-control has: its id there. Only the agent writes it.
const LabelID = "qits.nodes.id"

// The codes of the refusals that this service acts on (contract, 16.1, 16.7 and 16.8).
const (
	CodeUnknownService      = "unknown-service"
	CodeUpdateRunning       = "update-running"
	CodeEnded               = "ended"
	CodeNoVersionBefore     = "no-version-before"
	CodeInvalidRequest      = "invalid-request"
	CodeUnknownSwarm        = "unknown-swarm"
	CodeTooLarge            = "too-large"
	CodeNoSpace             = "no-space"
	CodeNodeAway            = "node-away" // the manager that a comparison is asked of
	CodeNoAnswer            = "no-answer" // it did not answer in time
	CodeDirectoryInUse      = "directory-in-use"
	CodeDirectoryRefused    = "directory-refused"
	CodeAgentTooOld         = "agent-too-old"
	CodeUnknownNode         = "unknown-node"
	CodeNotAPublicEndpoint  = "not-a-public-endpoint"
	CodeEnrollmentNotOpen   = "enrollment-not-open"
	CodeHMACMismatch        = "hmac-mismatch"
	CodePublicEndpointUnsup = "public-endpoint-unsupported"
)

// Node kinds reported by nodes-control (nodes-156 / qits-5995).
const (
	NodeKindNode           = "node"
	NodeKindPublicEndpoint = "public-endpoint"
)

// The outcomes of a result (16.2).
const (
	OutcomePending    = "pending"
	OutcomeHealthy    = "healthy"
	OutcomeRolledBack = "rolled-back"
	OutcomeFailed     = "failed"
	OutcomeSuperseded = "superseded"
)

// The operations of a generation.
const (
	OperationDeploy   = "deploy"
	OperationTakeover = "takeover"
)

// StateSwarmAway is the state of a service whose manager has not called for a minute.
const StateSwarmAway = "swarm-away"

// StateEnding is the state of a service that is being removed or handed back. Its id is not taken again.
const StateEnding = "ending"

// StateGone is the state of a service that the swarm has not, or has without the label of nodes-control.
const StateGone = "gone"

// Client calls nodes-control.
type Client struct {
	// BaseURL is its origin, https://nodes.<domain>.
	BaseURL string
	// HTTP makes the calls; it adds the bearer.
	HTTP *http.Client
}

// New is a client of nodes-control at base, sending the bearer of tokens. alias, when set, is the host and
// port under which Docker itself knows nodes-control in the private network. It is dialled first, and the
// certificate is still checked for the host of base: so a qits-dns that does not answer cuts nobody off.
// A comparison may take nodes-control 20 s, so a call may take 30. Every other is answered at once, or not at all:
// callWithin.
func New(base, alias string, tokens httpx.TokenSource) *Client {
	base = strings.TrimRight(base, "/")
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if u, err := url.Parse(base); err == nil && alias != "" {
		dialer := &net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}
		own := u.Host
		if u.Port() == "" {
			own = net.JoinHostPort(u.Hostname(), map[string]string{"http": "80"}[u.Scheme])
			if u.Scheme != "http" {
				own = net.JoinHostPort(u.Hostname(), "443")
			}
		}
		transport.Proxy = nil // it is in the private network
		transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			if address == own {
				if c, err := dialer.DialContext(ctx, network, alias); err == nil {
					return c, nil
				}
			}
			return dialer.DialContext(ctx, network, address)
		}
	}
	t := &httpx.Transport{Base: transport, Tokens: tokens, AllowedHosts: []string{base}}
	return &Client{BaseURL: base, HTTP: &http.Client{Transport: t, Timeout: 30 * time.Second}}
}

// callWithin is the time for a call that nodes-control answers from its database. The deploy worker may wait for it.
const callWithin = 5 * time.Second

const comparisonPath = "/nodes/api/services/comparison"

// Problem is a refusal of nodes-control: its status and its body.
type Problem struct {
	Status  int
	Code    string
	Message string
}

func (p *Problem) Error() string {
	if p.Message != "" {
		return fmt.Sprintf("nodes-control answered %d %s: %s", p.Status, p.Code, p.Message)
	}
	return fmt.Sprintf("nodes-control answered %d %s", p.Status, p.Code)
}

// Is tells whether err is a refusal with code.
func Is(err error, code string) bool {
	var p *Problem
	return errors.As(err, &p) && p.Code == code
}

// Silent tells whether err says nothing about what was asked for: nodes-control was not reached, or what
// answered is not able to now. A 401 is among them: the token or the keys to check it were not to be had.
// So is a 404 without a code, which nodes-control itself never answers: something in between did, for the moment.
// What was asked for may have been done all the same.
func Silent(err error) bool {
	var p *Problem
	if errors.As(err, &p) {
		return p.Status == http.StatusNotFound && p.Code == "" || p.Status == http.StatusUnauthorized || p.Status == http.StatusTooManyRequests || p.Status >= 500
	}
	return err != nil
}

// RegistryLogin is what the node pulls the image with. It prints as ***.
type RegistryLogin struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

// Format is for every verb of fmt.
func (RegistryLogin) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, "***") }

// LogValue is for slog, whose JSON would else have the fields.
func (RegistryLogin) LogValue() slog.Value { return slog.StringValue("***") }

// Secret is a value that prints as ***.
type Secret string

// Format is for every verb of fmt.
func (Secret) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, "***") }

// LogValue is for slog.
func (Secret) LogValue() slog.Value { return slog.StringValue("***") }

// Network is a network that a service is in.
type Network struct {
	Name    string         `json:"name"`
	Aliases []string       `json:"aliases,omitempty"`
	Create  *NetworkCreate `json:"create,omitempty"`
}

// NetworkCreate is how the agent makes the network when it is missing: an attachable overlay.
type NetworkCreate struct {
	Encrypted bool              `json:"encrypted,omitempty"`
	Subnet    string            `json:"subnet,omitempty"`
	Labels    map[string]string `json:"labels,omitempty"`
}

// DNS is one of the two: Resolver names the service whose address in a network is the first DNS server, and
// those of the machine follow; Servers are addresses, in this order.
type DNS struct {
	Resolver *Resolver `json:"resolver,omitempty"`
	Servers  []string  `json:"servers,omitempty"`
}

// Resolver is a service in a network.
type Resolver struct {
	Service string `json:"service"`
	Network string `json:"network"`
}

// Port is a published port.
type Port struct {
	Target    int    `json:"target"`
	Published int    `json:"published"`
	Protocol  string `json:"protocol"`
	Mode      string `json:"mode"`
}

// Volume is a mounted volume.
type Volume struct {
	Name     string `json:"name"`
	Path     string `json:"path"`
	ReadOnly bool   `json:"readOnly,omitempty"`
}

// Bind is a mounted path of the machine.
type Bind struct {
	Source   string `json:"source"`
	Path     string `json:"path"`
	ReadOnly bool   `json:"readOnly,omitempty"`
}

// Directory is a managed host directory under /srv/<project>/<component>/<name>.
type Directory struct {
	Name     string `json:"name"`
	Path     string `json:"path"`
	ReadOnly bool   `json:"readOnly,omitempty"`
	Shared   bool   `json:"shared,omitempty"`
	Cache    bool   `json:"cache,omitempty"`
}

// DefinedDirectory is a managed host directory of a service's last definition.
type DefinedDirectory struct {
	Name     string `json:"name"`
	Source   string `json:"source"`
	Path     string `json:"path"`
	ReadOnly bool   `json:"readOnly"`
	Shared   bool   `json:"shared"`
	Cache    bool   `json:"cache,omitempty"`
}

// SecretFile is a Docker secret below /run/secrets. Without Content it has to be there.
type SecretFile struct {
	Secret  string            `json:"secret"`
	Path    string            `json:"path"`
	Content *Secret           `json:"content,omitempty"`
	Mode    int               `json:"mode"`
	Labels  map[string]string `json:"labels,omitempty"`
}

// Health is the health check. A timeout is not stated: Docker's default is meant.
type Health struct {
	Command            string `json:"command"`
	IntervalSeconds    int    `json:"intervalSeconds"`
	Retries            int    `json:"retries"`
	StartPeriodSeconds int    `json:"startPeriodSeconds"`
}

// Update is how Swarm replaces the tasks.
type Update struct {
	Order          string `json:"order"`
	MonitorSeconds int    `json:"monitorSeconds"`
}

// Volatile names what differs in every version and means nothing to the program.
type Volatile struct {
	Environment     []string `json:"environment,omitempty"`
	ContainerLabels []string `json:"containerLabels,omitempty"`
}

// Request is the complete definition of a service (ServiceRequest): what it leaves out, the service loses.
type Request struct {
	Consumer         string            `json:"consumer"`
	Swarm            string            `json:"swarm"`
	Name             string            `json:"name"`
	Deployment       string            `json:"deployment"`
	Replicas         int               `json:"replicas"`
	Image            string            `json:"image"`
	RegistryLogin    *RegistryLogin    `json:"registryLogin,omitempty"`
	MemoryMb         int               `json:"memoryMb,omitempty"`
	Init             bool              `json:"init"`
	Environment      map[string]string `json:"environment,omitempty"`
	Secrets          map[string]Secret `json:"secrets,omitempty"`
	Labels           map[string]string `json:"labels,omitempty"`
	ContainerLabels  map[string]string `json:"containerLabels,omitempty"`
	Capabilities     []string          `json:"capabilities,omitempty"`
	Sysctls          map[string]string `json:"sysctls,omitempty"`
	Networks         []Network         `json:"networks,omitempty"`
	DNS              *DNS              `json:"dns,omitempty"`
	Ports            []Port            `json:"ports,omitempty"`
	Volumes          []Volume          `json:"volumes,omitempty"`
	Binds            []Bind            `json:"binds,omitempty"`
	Project          string            `json:"project,omitempty"`
	Component        string            `json:"component,omitempty"`
	Directories      []Directory       `json:"directories,omitempty"`
	SecretFiles      []SecretFile      `json:"secretFiles,omitempty"`
	Health           *Health           `json:"health,omitempty"`
	Update           Update            `json:"update"`
	StopGraceSeconds int               `json:"stopGraceSeconds"`
	TimeoutSeconds   int               `json:"timeoutSeconds,omitempty"`
	Volatile         Volatile          `json:"volatile"`
}

// FailedTask is one that did not get healthy, with the end of its output.
type FailedTask struct {
	ID       string  `json:"id"`
	State    string  `json:"state"`
	Error    *string `json:"error"`
	ExitCode *int    `json:"exitCode"`
	Log      *string `json:"log"`
}

// Result is what became of one generation (ServiceResult), the fields this service reads.
type Result struct {
	Generation   int64        `json:"generation"`
	Operation    string       `json:"operation"`
	Deployment   *string      `json:"deployment"`
	Outcome      string       `json:"outcome"`
	Kept         bool         `json:"kept"`
	Reason       *string      `json:"reason"`
	Problem      *string      `json:"problem"`
	FailedTasks  []FailedTask `json:"failedTasks"`
	RequestedAt  time.Time    `json:"requestedAt"`
	HealthySince *time.Time   `json:"healthySince"`
}

// Version is one that can be put back.
type Version struct {
	Generation int64   `json:"generation"`
	Deployment *string `json:"deployment"`
	Image      string  `json:"image"`
}

// Service is a service as nodes-control shows it, the fields this service reads.
type Service struct {
	ID            string             `json:"id"`
	Consumer      string             `json:"consumer"`
	Swarm         string             `json:"swarm"`
	Name          *string            `json:"name"`
	Generation    int64              `json:"generation"`
	Image         *string            `json:"image"`
	Environment   map[string]string  `json:"environment"` // of the definition; {} before the first one
	SecretNames   []string           `json:"secretNames"`
	Wanted        string             `json:"wanted"`
	State         string             `json:"state"`
	Running       *int               `json:"running"`
	Problem       *string            `json:"problem"`
	Result        *Result            `json:"result"`
	VersionBefore *Version           `json:"versionBefore"`
	Live          *Live              `json:"live"`
	Directories   []DefinedDirectory `json:"directories,omitempty"`
	Tasks         []Task             `json:"tasks"`   // null in a list
	Inspect       *Inspect           `json:"inspect"` // null in a list, and until the agent has sent it
}

// Live is what Swarm has of a service now (16.3), up to 5 s old. A service without it is one of which it is not
// known, never one that has nothing.
type Live struct {
	Labels    map[string]string `json:"labels"` // only those that begin with qits.platform.deployments.
	Image     string            `json:"image"`
	Replicas  *int              `json:"replicas"` // nil for a global service
	Ports     []LivePort        `json:"ports"`
	Networks  []LiveNetwork     `json:"networks"`
	DNS       []string          `json:"dns"`
	Mounts    []LiveMount       `json:"mounts,omitempty"`
	UpdatedAt time.Time         `json:"updatedAt"`
}

// LiveMount is a volume or bind mount of a service's containers.
type LiveMount struct {
	Type     string `json:"type"`
	Source   string `json:"source"`
	Target   string `json:"target"`
	ReadOnly bool   `json:"readOnly"`
}

// LivePort is a published port. Published is nil when Docker chose it and does not say it.
type LivePort struct {
	Published *int   `json:"published"`
	Target    int    `json:"target"`
	Protocol  string `json:"protocol"`
	Mode      string `json:"mode"`
}

// LiveNetwork is a network that a service is in. Name is nil when it could not be read.
type LiveNetwork struct {
	Name    *string `json:"name"`
	Address *string `json:"address"`
}

// Task is a task of a service: those that are wanted, and the last ones that ended by themselves.
type Task struct {
	ID   string `json:"id"`
	Node *struct {
		ID       string `json:"id"`
		Hostname string `json:"hostname"`
	} `json:"node"`
	Wanted     string     `json:"wanted"`
	State      string     `json:"state"`
	Since      *time.Time `json:"since"`
	Error      *string    `json:"error"`
	Image      string     `json:"image"`
	Deployment *string    `json:"deployment"`
	ExitCode   *int       `json:"exitCode"`
}

// Inspect is what this service reads of `docker service inspect`.
type Inspect struct {
	Spec struct {
		TaskTemplate struct {
			ContainerSpec struct {
				Labels map[string]string
				Mounts []struct {
					Type, Source, Target string
					ReadOnly             bool
				}
				Secrets []struct {
					SecretName string
					File       *struct{ Name string }
				}
				StopGracePeriod *time.Duration
			}
			Networks []struct{ Aliases []string }
		}
		UpdateConfig *struct{ Order string }
	}
}

// Swarm is a swarm as nodes-control shows it, the fields this service reads.
type Swarm struct {
	ID string `json:"id"`
	// ActingManager is the node that speaks for the swarm, nil when none does.
	ActingManager *struct {
		Target string `json:"target"`
	} `json:"actingManager"`
	// LiveAt is when the acting manager last said what Swarm has, by the clock of nodes-control. It stands still
	// while Swarm is silent.
	LiveAt      *time.Time         `json:"liveAt"`
	Nodes       []SwarmNode        `json:"nodes"`
	UpstreamDNS []string           `json:"upstreamDns"`
	Abilities   []string           `json:"abilities"`
	Unmanaged   []UnmanagedService `json:"unmanaged"`
}

// NodeName is the name of the swarm's node, as nodes-control has it. Of several it is all their hostnames.
func (s Swarm) NodeName() string {
	if len(s.Nodes) < 2 && s.ActingManager != nil && s.ActingManager.Target != "" {
		return s.ActingManager.Target
	}
	names := make([]string, len(s.Nodes))
	for i, n := range s.Nodes {
		names[i] = n.Hostname
	}
	slices.Sort(names)
	return strings.Join(names, ", ")
}

// AbilityLive is that the acting manager's agent says what Swarm has.
const AbilityLive = "live"

// SwarmNode is a machine of a swarm.
type SwarmNode struct {
	ID           string     `json:"id"`
	Hostname     string     `json:"hostname"`
	State        string     `json:"state"`
	Availability string     `json:"availability"`
	ChangedAt    *time.Time `json:"changedAt"` // nil when it is not known
	Node         *struct {
		ID string `json:"id"`
	} `json:"node"` // nil without an agent
}

// UnmanagedService is one with the label of an application that nodes-control does not have.
type UnmanagedService struct {
	Name        string `json:"name"`
	Application string `json:"application"`
	Image       string `json:"image"`
	Live        *Live  `json:"live"`
}

// Change is a field that a definition would change, never its value.
type Change struct {
	Field         string  `json:"field"`
	Name          *string `json:"name"`
	Change        string  `json:"change"`
	ReplacesTasks bool    `json:"replacesTasks"`
}

// Comparison is what a definition would change (16.7). Found and ReplacesTasks are nil when it is not known.
type Comparison struct {
	Swarm         string   `json:"swarm"`
	Name          string   `json:"name"`
	Service       *string  `json:"service"`
	Found         *bool    `json:"found"`
	ReplacesTasks *bool    `json:"replacesTasks"`
	Problem       *string  `json:"problem"`
	Changes       []Change `json:"changes"`
	Problems      []string `json:"problems"`
	// Room is nil when nodes-control does not say, as one from before nodes-75.
	Room *Room `json:"room"`
}

// Room is whether the allotments let the request in now. Else Code and Message are those of the refusal.
type Room struct {
	Free    bool    `json:"free"`
	Code    *string `json:"code"`
	Message *string `json:"message"`
}

// Why is what a refusal would say.
func (r Room) Why() string {
	why := "there is no room"
	if r.Code != nil {
		why = *r.Code
	}
	if r.Message != nil {
		why += ": " + *r.Message
	}
	return why
}

// Swarms are all swarms, and now is the clock of nodes-control when it answered.
func (c *Client) Swarms(ctx context.Context) (out []Swarm, now time.Time, err error) {
	header, err := c.call(ctx, http.MethodGet, "/nodes/api/swarms", nil, nil, &out, http.StatusOK)
	if now, dErr := http.ParseTime(header.Get("Date")); dErr == nil {
		return out, now, err
	}
	return out, time.Now(), err
}

// Services are the services of these swarms that nodes-control has, without their tasks and inspect.
func (c *Client) Services(ctx context.Context, swarms ...string) (out []Service, err error) {
	if err := c.do(ctx, http.MethodGet, "/nodes/api/services", nil, nil, &out, http.StatusOK); err != nil {
		return nil, err
	}
	return slices.DeleteFunc(out, func(s Service) bool { return !slices.Contains(swarms, s.Swarm) }), nil
}

// NodeRef is a node named in a shared network.
type NodeRef struct {
	ID     string `json:"id"`
	Target string `json:"target"`
}

// Share is a network of a swarm whose services the other nodes can reach (contract, section 19), the fields this service
// reads.
type Share struct {
	Node    NodeRef `json:"node"`
	Network string  `json:"network"`
	Subnet  string  `json:"subnet"`
	// DNS is the service that answers at port 53 of the first address of Subnet. Without one nothing does.
	DNS *string `json:"dns"`
	// Ports are those that every user reaches.
	Ports []int `json:"ports"`
	// RestrictedPorts are ports open only to named nodes (nodes-138).
	RestrictedPorts []RestrictedPort `json:"restrictedPorts,omitempty"`
	// Uses are the nodes that have this network, or are to have it.
	Uses []ShareUse `json:"uses"`
}

// RestrictedPort is a port of a shared network open only to named nodes.
type RestrictedPort struct {
	Port  int       `json:"port"`
	Nodes []NodeRef `json:"nodes"`
}

// ShareUse is a node that is to use a shared network.
type ShareUse struct {
	Node    NodeRef `json:"node"`
	Setting string  `json:"setting"`
	State   *string `json:"state"` // as the node itself says it
}

// UsedBy reports whether a node has the network now, by its own word.
func (s Share) UsedBy(node string) bool {
	return slices.ContainsFunc(s.Uses, func(u ShareUse) bool {
		return u.Node.ID == node && u.Setting == "on" && u.State != nil && *u.State == "on"
	})
}

// PortOpenTo reports whether port is open to node, either to every user or to that node alone.
func (s Share) PortOpenTo(port int, node string) bool {
	if slices.Contains(s.Ports, port) {
		return true
	}
	return slices.ContainsFunc(s.RestrictedPorts, func(rp RestrictedPort) bool {
		return rp.Port == port && slices.ContainsFunc(rp.Nodes, func(n NodeRef) bool { return n.ID == node })
	})
}

// PublicAddress is a public IP address recorded for a node in nodes-control.
type PublicAddress struct {
	Address string `json:"address"`
	Port    *int   `json:"port,omitempty"`
}

// PublicEndpointStatus is the management and enrollment state of a public-endpoint node (nodes-156).
type PublicEndpointStatus struct {
	ManagementPort  int        `json:"managementPort"`
	CertFingerprint *string    `json:"certFingerprint"`
	PinnedAt        *time.Time `json:"pinnedAt"`
	EnrollExpiresAt *time.Time `json:"enrollExpiresAt"`
	PinnedVersion   *string    `json:"pinnedVersion"`
}

// Node is a machine of nodes-control, the fields this service reads.
type Node struct {
	ID              string                `json:"id"`
	Kind            string                `json:"kind"`
	PublicEndpoint  *PublicEndpointStatus `json:"publicEndpoint,omitempty"`
	Target          string                `json:"target"`
	Name            string                `json:"name"`
	JoinedAt        *time.Time            `json:"joinedAt"`
	LastContactAt   *time.Time            `json:"lastContactAt"`
	PublicAddresses []PublicAddress       `json:"publicAddresses"`
	Maintenance     *struct{}             `json:"maintenance"` // nil for none
	Capabilities    *struct {
		Architecture string `json:"architecture"`
	} `json:"capabilities"`
}

// IsPublicEndpoint reports whether n is a standalone public-endpoint node (no WireGuard/Docker/agent).
func (n Node) IsPublicEndpoint() bool {
	return n.Kind == NodeKindPublicEndpoint
}

// ManagementPort returns the public-endpoint management port (default 8443).
func (n Node) ManagementPort() int {
	if n.PublicEndpoint != nil && n.PublicEndpoint.ManagementPort > 0 {
		return n.PublicEndpoint.ManagementPort
	}
	return 8443
}

// PinnedFingerprint returns the pinned SHA-256 hex fingerprint of mgmt-host.crt, or "" if unpinned.
func (n Node) PinnedFingerprint() string {
	if n.PublicEndpoint != nil && n.PublicEndpoint.CertFingerprint != nil {
		return strings.TrimSpace(*n.PublicEndpoint.CertFingerprint)
	}
	return ""
}

// IPv4Addresses returns the deduplicated public IPv4 literals recorded on n.
func (n Node) IPv4Addresses() []string {
	var out []string
	for _, pa := range n.PublicAddresses {
		addr, err := netip.ParseAddr(strings.TrimSpace(pa.Address))
		if err != nil || !addr.Is4() {
			continue
		}
		s := addr.String()
		if !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	return out
}

// Architecture is that of the machine, "" while it is not known.
func (n Node) Architecture() string {
	if n.Capabilities == nil {
		return ""
	}
	return n.Capabilities.Architecture
}

// Nodes are all machines, and now is the clock of nodes-control when it answered.
func (c *Client) Nodes(ctx context.Context) (out []Node, now time.Time, err error) {
	header, err := c.call(ctx, http.MethodGet, "/nodes/api/nodes", nil, nil, &out, http.StatusOK)
	if now, dErr := http.ParseTime(header.Get("Date")); dErr == nil {
		return out, now, err
	}
	return out, time.Now(), err
}

// PinPublicEndpointRequest is the body of PUT /nodes/api/public-endpoints/{node}/pin.
type PinPublicEndpointRequest struct {
	CertDER string `json:"certDer"`
	HMAC    string `json:"hmac"`
}

// PinPublicEndpoint verifies the enrollment HMAC and pins mgmt-host.crt's SHA-256 fingerprint on node.
func (c *Client) PinPublicEndpoint(ctx context.Context, node, certDER, hmacHex string) (out Node, err error) {
	err = c.do(ctx, http.MethodPut, "/nodes/api/public-endpoints/"+url.PathEscape(node)+"/pin", nil,
		PinPublicEndpointRequest{CertDER: certDER, HMAC: hmacHex}, &out, http.StatusOK)
	return out, err
}

// Shares are the networks that nodes share. A node shares one.
func (c *Client) Shares(ctx context.Context) ([]Share, error) {
	var out struct {
		Shares []Share `json:"shares"`
	}
	err := c.do(ctx, http.MethodGet, "/nodes/api/shares", nil, nil, &out, http.StatusOK)
	if err == nil && out.Shares == nil {
		err = domain.NotReached(errors.New("nodes-control answered no list of shared networks"))
	}
	return out.Shares, err
}

// VolumeNodes are the machines of a swarm that have a volume of this name.
func (c *Client) VolumeNodes(ctx context.Context, swarm, name string) (out []SwarmNode, err error) {
	return out, c.do(ctx, http.MethodGet, "/nodes/api/swarms/"+url.PathEscape(swarm)+"/volumes", url.Values{"name": {name}}, nil, &out, http.StatusOK)
}

// OrphanServices maps the id to the name in Docker of each service with the label of nodes-control that it has no
// request for, as after it lost its database.
func (c *Client) OrphanServices(ctx context.Context) (map[string]string, error) {
	var rows []struct{ Kind, ID, Name string }
	if err := c.do(ctx, http.MethodGet, "/nodes/api/orphans", nil, nil, &rows, http.StatusOK); err != nil {
		return nil, err
	}
	out := map[string]string{}
	for _, r := range rows {
		if r.Kind == "service" {
			out[r.ID] = r.Name
		}
	}
	return out, nil
}

func path(id string) string { return "/nodes/api/services/" + url.PathEscape(id) }

// Put requests service id, or its next version. The same request again changes nothing.
func (c *Client) Put(ctx context.Context, id string, req Request) (Service, error) {
	return c.service(ctx, http.MethodPut, path(id), req, http.StatusCreated, http.StatusOK)
}

// Get shows service id. found is false when nodes-control knows none.
func (c *Client) Get(ctx context.Context, id string) (s Service, found bool, err error) {
	s, err = c.service(ctx, http.MethodGet, path(id), nil, http.StatusOK)
	if Is(err, CodeUnknownService) {
		return Service{}, false, nil
	}
	return s, err == nil, err
}

// Results are those of the generations of service id with that deployment, the newest first. found is false
// when nodes-control knows no such service.
func (c *Client) Results(ctx context.Context, id, deployment string) (out []Result, found bool, err error) {
	q := url.Values{}
	if deployment != "" {
		q.Set("deployment", deployment)
	}
	err = c.do(ctx, http.MethodGet, path(id)+"/results", q, nil, &out, http.StatusOK)
	if Is(err, CodeUnknownService) {
		return nil, false, nil
	}
	return out, err == nil, err
}

// Compare says what req would change. It changes nothing. replaces are the services, by their names in Docker, that
// go before req is requested: they take no room from it.
func (c *Client) Compare(ctx context.Context, req Request, replaces ...string) (out Comparison, err error) {
	q := url.Values{}
	if len(replaces) > 0 {
		q.Set("replaces", strings.Join(replaces, ","))
	}
	err = c.do(ctx, http.MethodPost, comparisonPath, q, req, &out, http.StatusOK)
	return out, err
}

// Rollback puts the version before back, as deployment.
func (c *Client) Rollback(ctx context.Context, id, deployment string) (Service, error) {
	return c.service(ctx, http.MethodPost, path(id)+"/rollback", map[string]string{"deployment": deployment}, http.StatusOK)
}

// Restart replaces the tasks. The same deployment again changes nothing.
func (c *Client) Restart(ctx context.Context, id, deployment string) (Service, error) {
	return c.service(ctx, http.MethodPost, path(id)+"/restart", map[string]string{"deployment": deployment}, http.StatusOK)
}

// Scale changes the number of tasks.
func (c *Client) Scale(ctx context.Context, id string, replicas int, deployment string) (Service, error) {
	return c.service(ctx, http.MethodPut, path(id)+"/replicas", map[string]any{"replicas": replicas, "deployment": deployment}, http.StatusOK)
}

// Remove removes the service. found is false when nodes-control knows no such one. It is done once Get finds
// none any more.
func (c *Client) Remove(ctx context.Context, id string) (found bool, err error) {
	return c.end(ctx, http.MethodDelete, path(id))
}

// TakeOver takes over the service of application in swarm, under the new id. The same call again changes
// nothing.
func (c *Client) TakeOver(ctx context.Context, id, swarm, application string) (Service, error) {
	return c.service(ctx, http.MethodPost, path(id)+"/takeover",
		map[string]string{"consumer": Consumer, "swarm": swarm, "application": application}, http.StatusCreated, http.StatusOK)
}

// HandBack leaves the service alone again. It is done once Get finds none any more.
func (c *Client) HandBack(ctx context.Context, id string) (found bool, err error) {
	return c.end(ctx, http.MethodPost, path(id)+"/handback")
}

func (c *Client) end(ctx context.Context, method, p string) (bool, error) {
	err := c.do(ctx, method, p, nil, nil, nil, http.StatusAccepted, http.StatusNoContent)
	if Is(err, CodeUnknownService) {
		return false, nil
	}
	if Is(err, CodeEnded) { // it is under way
		return true, nil
	}
	return err == nil, err
}

func (c *Client) service(ctx context.Context, method, p string, in any, ok ...int) (out Service, err error) {
	err = c.do(ctx, method, p, nil, in, &out, ok...)
	if err == nil && out.ID == "" {
		err = domain.NotReached(errors.New("nodes-control answered a service without an id"))
	}
	return out, err
}

// do makes one call and decodes an answer in ok into out. Another answer is a *Problem; no answer, or one
// that is not nodes-control's, is domain.NotReached.
func (c *Client) do(ctx context.Context, method, p string, q url.Values, in, out any, ok ...int) error {
	_, err := c.call(ctx, method, p, q, in, out, ok...)
	return err
}

func (c *Client) call(ctx context.Context, method, p string, q url.Values, in, out any, ok ...int) (http.Header, error) {
	if p != comparisonPath {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, callWithin)
		defer cancel()
	}
	u := c.BaseURL + p
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return nil, err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := c.HTTP.Do(req)
	if err != nil {
		return nil, domain.NotReached(fmt.Errorf("nodes-control could not be asked: %w", err))
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(res.Body, 16<<20))
	if err != nil {
		return nil, domain.NotReached(fmt.Errorf("nodes-control's answer could not be read: %w", err))
	}
	for _, s := range ok {
		if res.StatusCode != s {
			continue
		}
		if out != nil {
			if err := json.Unmarshal(raw, out); err != nil {
				return nil, domain.NotReached(fmt.Errorf("nodes-control's answer to %s %s is unreadable: %w", method, p, err))
			}
		}
		return res.Header, nil
	}
	refusal := &Problem{Status: res.StatusCode}
	var said struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	if json.Unmarshal(raw, &said) == nil {
		refusal.Code, refusal.Message = said.Code, said.Message
	}
	return nil, refusal
}
