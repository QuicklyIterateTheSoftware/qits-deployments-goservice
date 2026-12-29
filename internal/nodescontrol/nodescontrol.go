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
	"net/url"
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
	CodeUnknownService  = "unknown-service"
	CodeUpdateRunning   = "update-running"
	CodeEnded           = "ended"
	CodeNoVersionBefore = "no-version-before"
	CodeInvalidRequest  = "invalid-request"
	CodeUnknownSwarm    = "unknown-swarm"
	CodeTooLarge        = "too-large"
	CodeNoSpace         = "no-space"
	CodeNodeAway        = "node-away" // the manager that a comparison is asked of
	CodeNoAnswer        = "no-answer" // it did not answer in time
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
	Name    string   `json:"name"`
	Aliases []string `json:"aliases,omitempty"`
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
	ID            string   `json:"id"`
	Name          *string  `json:"name"`
	Generation    int64    `json:"generation"`
	Wanted        string   `json:"wanted"`
	State         string   `json:"state"`
	Problem       *string  `json:"problem"`
	Result        *Result  `json:"result"`
	VersionBefore *Version `json:"versionBefore"`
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
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, body)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := c.HTTP.Do(req)
	if err != nil {
		return domain.NotReached(fmt.Errorf("nodes-control could not be asked: %w", err))
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(res.Body, 16<<20))
	if err != nil {
		return domain.NotReached(fmt.Errorf("nodes-control's answer could not be read: %w", err))
	}
	for _, s := range ok {
		if res.StatusCode != s {
			continue
		}
		if out != nil {
			if err := json.Unmarshal(raw, out); err != nil {
				return domain.NotReached(fmt.Errorf("nodes-control's answer to %s %s is unreadable: %w", method, p, err))
			}
		}
		return nil
	}
	refusal := &Problem{Status: res.StatusCode}
	var said struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	if json.Unmarshal(raw, &said) == nil {
		refusal.Code, refusal.Message = said.Code, said.Message
	}
	return refusal
}
