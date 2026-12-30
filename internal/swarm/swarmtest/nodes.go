package swarmtest

import (
	"cmp"
	"context"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// SwarmID is how nodes-control knows the swarm.
const SwarmID = "swarm-1"

// NodeService is a service as nodes-control has it.
type NodeService struct {
	Name, Application string
	in                *Docker // the swarm, nil for the first one
	last              string  // the body of the last definition
	defined           bool
	Results           []nodescontrol.Result // the newest first
	Ending            bool                  // it is removed, and no manager has confirmed that
	givenUp           bool                  // as Ending, by a removal while the swarm was silent
	returns           map[int64]bool        // the generations that a rollback made
	requested         int                   // the number of its newest request among all
}

// Nodes is nodes-control: it keeps requests by id as its contract says, and changes the services of the swarm.
type Nodes struct {
	server *httptest.Server
	docker *Docker
	others []*Docker                    // the swarms beside it
	placed func(name, id, swarm string) // stores the home of a service that a test puts there

	mu    sync.Mutex
	begun int // the requests of all services

	// Set touches these while a deployer may run.
	Services map[string]*NodeService // by id
	Calls    []string                // method and path, of those that ask for a change
	Bodies   []nodescontrol.Request
	Down     bool
	Asked    int  // every call, also those that got no answer
	Shared   int  // the calls for the shared networks
	NoShares bool // they get no answer
	Foreign  int  // so many next calls are answered by something else, with a 404
	AllOf    bool // it answers the results of every deployment, whichever was asked for
	// Lose answers nothing to the next change, after it was made.
	Lose bool
	// Outcome is what the next generations end with when the swarm has no Outcome: "healthy", or "pending" for no end.
	Outcome    string
	Failed     []nodescontrol.FailedTask
	SwarmAway  bool // no manager calls
	Stale      bool // the acting manager has not said for long what runs
	OldAgent   bool // it cannot say it
	NotYet     bool // it can, and has not said it since nodes-control started
	Lost       bool // the database: what has its label is an orphan
	Keeps      bool // the tasks, whatever is defined
	Comparison *nodescontrol.Comparison
	Room       *nodescontrol.Room // what a comparison says of it, nil as from before nodes-75
	NoCompare  string             // the code that a comparison is refused with
	Replaces   []string           // what the comparisons named that goes
	Slow       time.Duration      // how long a comparison takes
	Compared   int                // how often one was asked for
	Stuck      bool               // the removals do not end, until End says so
	NoScale    bool               // there is no room for a scale
	Full       bool               // nor for a definition
	Keys       []string           // the applications that takeovers asked for
	// Before and After are called with the number of each call, before it is taken up and before it is answered.
	Before, After func(call int)
	// Machines changes what is said of the machines, one for each node of each swarm.
	Machines func([]map[string]any) []map[string]any
	Beside   []string // the services that were made while their hand-started copy was there
}

// of is the swarm of a service.
func (n *Nodes) of(s *NodeService) *Docker {
	if s == nil || s.in == nil {
		return n.docker
	}
	return s.in
}

// swarm is the one with that id, the first one when there is none.
func (n *Nodes) swarm(id string) *Docker {
	for _, other := range n.others {
		if other.ID == id {
			return other
		}
	}
	return n.docker
}

type tokens struct{}

func (tokens) Token(context.Context) (string, error) { return "test-token", nil }

// Pace is a fast one.
func Pace() swarm.Pace {
	return swarm.Pace{Poll: time.Millisecond, Patience: 10 * time.Millisecond, Busy: 50 * time.Millisecond, Away: 10 * time.Millisecond,
		Overdue: 100 * time.Millisecond, Removal: 50 * time.Millisecond, LabelsGone: 10 * time.Millisecond,
		Asked: 200 * time.Millisecond, Compared: 2 * time.Second, Unanswered: time.Hour}
}

// Serve starts nodes-control and the registry.
func (f *Docker) Serve(t testing.TB) string {
	n := f.Control
	if n.server == nil {
		n.server = httptest.NewServer(http.HandlerFunc(n.serve))
		t.Cleanup(n.server.Close)
	}
	return n.server.URL
}

// Driver is a driver of the swarm, as main.go makes one. The services that are there and those that are put later have
// their home stored in h.
func (f *Docker) Driver(t testing.TB, cfg swarm.Config, h *homes.Homes) *swarm.Driver {
	cfg.Self = cmp.Or(cfg.Self, f.Self)
	d := swarm.NewDriver(cfg)
	f.Connect(t, d, h)
	return d
}

// Connect gives a driver the swarm, and the homes that h has.
func (f *Docker) Connect(t testing.TB, d *swarm.Driver, h *homes.Homes) {
	url := f.Serve(t)
	d.UseNodes(&swarm.NodesHome{Homes: h, Client: nodescontrol.New(url, "", tokens{}), Username: "deployer", Password: "pull-secret", Pace: Pace(),
		KeepCopies: []string{"qits-oci-postgresql-private", "nodes-control"}})
	d.Registry = &swarm.Registry{BaseURL: url, HTTP: http.DefaultClient}
	store := func(name, id, swarm string) {
		in := f.Control.swarm(swarm)
		in.Mu.Lock()
		application := ""
		if svc := in.Services[name]; svc != nil {
			application = cmp.Or(svc.Labels[domain.LabelApplication], svc.Labels[domain.LabelEnvironment]+":"+cmp.Or(svc.Labels[domain.LabelAppName], strings.TrimPrefix(name, "dev-")))
		}
		in.Mu.Unlock()
		if err := h.Set(context.Background(), homes.Home{Service: name, Application: application, State: homes.Nodes, ID: id, ChangedBy: "test", Swarm: swarm}); err != nil {
			t.Error(err)
		}
	}
	n := f.Control
	n.mu.Lock()
	n.placed = store
	there, swarms := map[string]string{}, map[string]string{}
	for id, s := range n.Services {
		there[s.Name] = id
		if s.in != nil {
			swarms[s.Name] = s.in.ID
		}
	}
	n.mu.Unlock()
	for name, id := range there {
		if h.Of(name).State == homes.Docker {
			store(name, id, swarms[name])
		}
	}
}

// Listing is a driver of a swarm that has what services returns. When it returns false, that is not known.
func Listing(t testing.TB, services func() ([]domain.LabelledService, bool)) *swarm.Driver {
	f := New()
	f.SetScript(func(args []string) (Result, bool) {
		if args[1] != "ls" {
			return Result{}, false
		}
		have, known := services()
		f.Mu.Lock()
		defer f.Mu.Unlock()
		clear(f.Services)
		for _, s := range have {
			f.Services[s.Service] = &Service{ByHand: true, Tasks: "Running", Replicas: 1, Labels: s.Labels}
		}
		return Fail("not known"), !known
	})
	d := swarm.NewDriver(swarm.Config{Self: f.Self})
	d.UseNodes(&swarm.NodesHome{Homes: &homes.Homes{}, Client: nodescontrol.New(f.Serve(t), "", tokens{}), Pace: Pace()})
	return d
}

// adopt has nodes-control have a service that runs already.
func (n *Nodes) adopt(in *Docker, name string, svc *Service) {
	n.mu.Lock()
	id := ""
	for other, s := range n.Services {
		if s.Name == name && n.of(s) == in {
			id = other
		}
	}
	swarm := in.ID
	if in == n.docker {
		in, swarm = nil, ""
	}
	if id == "" {
		id = ids.New().String()
	}
	deployment := cmp.Or(svc.DeploymentID, svc.Labels[domain.LabelDeployment])
	outcome := nodescontrol.OutcomeHealthy
	if svc.UpdateState == "updating" {
		outcome = nodescontrol.OutcomePending
	}
	n.Services[id] = &NodeService{Name: name, in: in, Application: svc.Labels[domain.LabelApplication], defined: true, Results: []nodescontrol.Result{
		{Generation: 1, Operation: nodescontrol.OperationDeploy, Deployment: &deployment, Outcome: outcome}}}
	placed := n.placed
	n.label(n.of(n.Services[id]), name, id)
	n.mu.Unlock()
	if placed != nil {
		placed(name, id, swarm)
	}
}

// Set touches the fields while a deployer may run.
func (n *Nodes) Set(fn func()) {
	n.mu.Lock()
	defer n.mu.Unlock()
	fn()
}

// Called are the calls for a change.
func (n *Nodes) Called() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.Calls)
}

// Defined are the definitions that were taken.
func (n *Nodes) Defined() []nodescontrol.Request {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.Bodies)
}

// ID is the id of a service, "" when there is none.
func (n *Nodes) ID(name string) string {
	n.mu.Lock()
	defer n.mu.Unlock()
	for id, s := range n.Services {
		if s.Name == name {
			return id
		}
	}
	return ""
}

// Forget is that nodes-control has no such service any more, which goes on running. With label it keeps that.
func (n *Nodes) Forget(id string, label bool) {
	n.mu.Lock()
	s := n.Services[id]
	delete(n.Services, id)
	n.mu.Unlock()
	if s != nil && !label {
		n.label(n.of(s), s.Name, "")
	}
}

// End is that a service is being removed there, and when gone, that it is.
func (n *Nodes) End(id string, gone bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	s := n.Services[id]
	if s.Ending = true; gone {
		in := n.of(s)
		in.Mu.Lock()
		delete(in.Services, s.Name)
		in.Mu.Unlock()
		delete(n.Services, id)
	}
}

func (f *Docker) silent() bool {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	return !f.SaidAt.IsZero()
}

// catchUp is a manager that has heard of the removals.
func (n *Nodes) catchUp(in *Docker) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for id, s := range n.Services {
		if s.givenUp && n.of(s) == in {
			in.Mu.Lock()
			delete(in.Services, s.Name)
			in.Mu.Unlock()
			delete(n.Services, id)
		}
	}
}

// LeadsTo is the address that qits-dns has for a service, "" for none, by the rules of its internal/resolve/nodes.go: no
// copy that ends; one whose name waits only when there is no other; then one that runs; then the newest request. What a
// silent swarm said last counts.
func (n *Nodes) LeadsTo(name string) string {
	n.mu.Lock()
	defer n.mu.Unlock()
	type candidate struct {
		waits, runs bool
		requested   int
		address     string
	}
	var best *candidate
	for id, s := range n.Services {
		if s.Name != name || s.Ending {
			continue
		}
		d := n.of(s)
		d.Mu.Lock()
		shown, svc := n.show(id, s, false), d.Services[name]
		c := candidate{runs: shown["state"] == "running", requested: s.requested}
		if live, _ := shown["live"].(map[string]any); live != nil && svc != nil && len(svc.Networks) > 0 {
			c.waits = svc.Labels[domain.LabelNameWaits] == "true"
			c.address = cmp.Or(svc.Addresses[svc.Networks[0]], "10.0.0.9")
		}
		d.Mu.Unlock()
		switch {
		case c.address == "":
		case best == nil, best.waits && !c.waits, best.waits == c.waits && !best.runs && c.runs,
			best.waits == c.waits && best.runs == c.runs && c.requested > best.requested:
			best = &c
		}
	}
	if best == nil {
		return ""
	}
	return best.address
}

// Finish ends the pending generation of a service.
func (n *Nodes) Finish(id, outcome string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	s := n.Services[id]
	s.Results[0].Outcome = outcome
	if s.Results[0].Operation == nodescontrol.OperationTakeover && outcome == nodescontrol.OutcomeHealthy {
		n.label(n.of(s), s.Name, id)
	}
	if outcome == nodescontrol.OutcomeHealthy && s.last != "" {
		var req nodescontrol.Request
		_ = json.Unmarshal([]byte(s.last), &req)
		in := n.of(s)
		in.Mu.Lock()
		n.apply(id, s, req, false)
		in.Mu.Unlock()
	}
}

// ended is the end of an update of the swarm.
func (n *Nodes) ended(in *Docker, service, state, message string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, s := range n.Services {
		if s.Name == service && n.of(s) == in && len(s.Results) > 0 {
			n.outcome(&s.Results[0], state, message)
		}
	}
}

func (n *Nodes) outcome(r *nodescontrol.Result, state, message string) {
	fails := func(outcome string) {
		r.Outcome, r.FailedTasks, r.Reason, r.Problem = outcome, n.Failed, ptr("unhealthy"), ptr(cmp.Or(message, "the health check said no"))
	}
	switch state {
	case "completed":
		r.Outcome = nodescontrol.OutcomeHealthy
	case "rollback_completed":
		fails(nodescontrol.OutcomeRolledBack)
	case "paused", "failed":
		fails(nodescontrol.OutcomeFailed)
	default:
		r.Outcome = nodescontrol.OutcomePending
	}
}

// apply is the agent making the service what is defined. The caller holds the locks of n and of the swarm.
func (n *Nodes) apply(id string, s *NodeService, req nodescontrol.Request, settle bool) (state, message string) {
	f := n.of(s)
	svc := f.Services[s.Name]
	made := svc == nil
	if made {
		svc = &Service{Addresses: f.addresses(req)}
		f.Services[s.Name] = svc
	} else {
		before := *svc
		before.Labels, before.Previous = maps.Clone(svc.Labels), nil
		svc.Previous = &before
	}
	svc.DeploymentID, svc.Replicas = cmp.Or(req.Labels[domain.LabelDeployment], req.Deployment), req.Replicas
	svc.TemplateDep = svc.DeploymentID
	svc.Tasks = "Running 1 second ago"
	svc.Image, svc.Order, svc.UpdateState, svc.UpdateMsg = req.Image, req.Update.Order, "completed", ""
	svc.Networks, svc.Aliases, svc.Ports, svc.Mounts, svc.ReadOnly, svc.Secrets, svc.Env = []string{}, nil, nil, nil, nil, map[string]string{}, nil
	for _, network := range req.Networks {
		svc.Networks = append(svc.Networks, network.Name)
		svc.Aliases = append(svc.Aliases, network.Aliases...)
	}
	for _, p := range req.Ports {
		svc.Ports = append(svc.Ports, strconv.Itoa(p.Published)+":"+strconv.Itoa(p.Target)+"/"+p.Protocol+"/"+p.Mode)
	}
	slices.Sort(svc.Ports)
	for _, v := range req.Volumes {
		if svc.Mounts = append(svc.Mounts, v.Name+"|"+v.Path); v.ReadOnly {
			svc.ReadOnly = append(svc.ReadOnly, v.Path)
		}
	}
	for _, b := range req.Binds {
		if svc.Mounts = append(svc.Mounts, b.Source+"|"+b.Path); b.ReadOnly {
			svc.ReadOnly = append(svc.ReadOnly, b.Path)
		}
	}
	for _, d := range req.Directories {
		src := "/srv/" + req.Project + "/" + req.Component + "/" + d.Name
		if svc.Mounts = append(svc.Mounts, src+"|"+d.Path); d.ReadOnly {
			svc.ReadOnly = append(svc.ReadOnly, d.Path)
		}
	}
	for _, file := range req.SecretFiles {
		svc.Secrets[file.Secret] = file.Path
	}
	for _, k := range slices.Sorted(maps.Keys(req.Environment)) {
		svc.Env = append(svc.Env, k+"="+req.Environment[k])
	}
	for _, k := range slices.Sorted(maps.Keys(req.Secrets)) {
		svc.Env = append(svc.Env, k+"="+string(req.Secrets[k]))
	}
	svc.DNS = f.dnsOf(req)
	svc.Labels = map[string]string{nodescontrol.LabelID: id}
	maps.Copy(svc.Labels, req.Labels)
	if !settle {
		svc.TaskDep = svc.DeploymentID
		return "completed", ""
	}
	f.settle(svc)
	if state, message = svc.UpdateState, svc.UpdateMsg; made && state != "completed" {
		svc.Tasks = "Starting 1 second ago"
		if state == "rollback_completed" {
			state = "failed" // there is no version before
		}
	}
	return state, message
}

// dnsOf are the servers that a definition gives. The caller holds Mu.
func (f *Docker) dnsOf(req nodescontrol.Request) []string {
	switch {
	case req.DNS == nil:
		return nil
	case req.DNS.Resolver == nil:
		return req.DNS.Servers
	}
	address := ""
	if r := f.Services[req.DNS.Resolver.Service]; r != nil {
		address = cmp.Or(r.Addresses[req.DNS.Resolver.Network], "10.0.0.9")
	}
	return append([]string{address}, f.Upstream...)
}

// addresses are those of a new service, others in each swarm. The caller holds Mu.
func (f *Docker) addresses(req nodescontrol.Request) map[string]string {
	if f.ID == SwarmID {
		return nil // live says it
	}
	out := map[string]string{}
	for _, network := range req.Networks {
		out[network.Name] = Elsewhere
	}
	return out
}

// Elsewhere is the address of a service that was made in another swarm than the first one.
const Elsewhere = "10.231.16.9"

// node is the id of the swarm's only node.
func (f *Docker) node() string {
	for id := range f.Nodes {
		return id
	}
	return "n1"
}

func (n *Nodes) sameDNS(in *Docker, req nodescontrol.Request) bool {
	in.Mu.Lock()
	defer in.Mu.Unlock()
	svc := in.Services[req.Name]
	return svc != nil && slices.Equal(svc.DNS, in.dnsOf(req))
}

// Label writes the label of nodes-control on a service, or takes it off without an id.
func (n *Nodes) Label(name, id string) { n.label(n.docker, name, id) }

func (n *Nodes) label(in *Docker, name, id string) {
	in.Mu.Lock()
	defer in.Mu.Unlock()
	if svc := in.Services[name]; svc != nil && id != "" {
		svc.Labels[nodescontrol.LabelID] = id
		svc.ByHand = false
	} else if svc != nil {
		delete(svc.Labels, nodescontrol.LabelID)
		svc.ByHand = true
	}
}

// command is a definition as the command that would make the same service.
// One that keeps the tasks has no --image.
func command(verb, name string, req nodescontrol.Request, kept bool) []string {
	args := []string{"service", verb}
	add := func(flag, value string) { args = append(args, flag, value) }
	if verb == "create" {
		add("--name", name)
	}
	add("--replicas", strconv.Itoa(req.Replicas))
	add("--update-order", req.Update.Order)
	if req.MemoryMb > 0 {
		add("--limit-memory", strconv.Itoa(req.MemoryMb)+"m")
	}
	for _, k := range slices.Sorted(maps.Keys(req.Labels)) {
		add("--label", k+"="+req.Labels[k])
	}
	for _, k := range slices.Sorted(maps.Keys(req.ContainerLabels)) {
		add("--container-label", k+"="+req.ContainerLabels[k])
	}
	env := maps.Clone(req.Environment)
	if env == nil {
		env = map[string]string{}
	}
	for k, v := range req.Secrets {
		env[k] = string(v)
	}
	for _, k := range slices.Sorted(maps.Keys(env)) {
		add("--env", k+"="+env[k])
	}
	for _, n := range req.Networks {
		value := "name=" + n.Name
		for _, a := range n.Aliases {
			value += ",alias=" + a
		}
		add("--network", value)
	}
	for _, p := range req.Ports {
		add("--publish", "published="+strconv.Itoa(p.Published)+",target="+strconv.Itoa(p.Target)+",protocol="+p.Protocol+",mode="+p.Mode)
	}
	for _, v := range req.Volumes {
		add("--mount", "type=volume,source="+v.Name+",target="+v.Path)
	}
	for _, b := range req.Binds {
		add("--mount", "type=bind,source="+b.Source+",target="+b.Path)
	}
	for _, d := range req.Directories {
		add("--mount", "type=bind,source=/srv/"+req.Project+"/"+req.Component+"/"+d.Name+",target="+d.Path)
	}
	for _, s := range req.SecretFiles {
		add("--secret", "source="+s.Secret+",target="+s.Path)
	}
	for _, c := range req.Capabilities {
		add("--cap-add", c)
	}
	if req.Health != nil {
		add("--health-cmd", req.Health.Command)
	}
	if verb == "create" {
		return append(args, req.Image)
	}
	if !kept {
		add("--image", req.Image)
	}
	return append(args, name)
}

// content is what an image has, its digest when that is known. The caller holds Mu.
func (f *Docker) content(image string) string {
	_, digest, _ := strings.Cut(cmp.Or(f.Digests[image], image), "@")
	return cmp.Or(digest, image)
}

// same reports whether two definitions start the same tasks.
func (n *Nodes) same(a, b string) bool {
	n.docker.Mu.Lock()
	defer n.docker.Mu.Unlock()
	strip := func(raw string) string {
		var req nodescontrol.Request
		_ = json.Unmarshal([]byte(raw), &req)
		req.Deployment, req.Labels, req.RegistryLogin, req.Image = "", nil, nil, n.docker.content(req.Image)
		for _, k := range req.Volatile.Environment {
			delete(req.Environment, k)
		}
		for _, k := range req.Volatile.ContainerLabels {
			delete(req.ContainerLabels, k)
		}
		for i := range req.SecretFiles { // the name says which it is
			req.SecretFiles[i].Content, req.SecretFiles[i].Labels = nil, nil
		}
		out, _ := json.Marshal(req)
		return string(out)
	}
	return a != "" && strip(a) == strip(b)
}

func ptr(s string) *string { return &s }

func (n *Nodes) serve(w http.ResponseWriter, r *http.Request) {
	if ref, ok := strings.CutPrefix(r.URL.Path, "/v2/"); ok {
		n.docker.registry(w, ref)
		return
	}
	raw, _ := io.ReadAll(r.Body)
	n.mu.Lock()
	defer n.mu.Unlock()
	refuse := func(status int, code string) {
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]string{"code": code, "message": "said " + code})
	}
	n.Asked++
	if n.Before != nil {
		n.Before(n.Asked)
	}
	if n.After != nil {
		defer n.After(n.Asked)
	}
	if n.Down {
		refuse(http.StatusServiceUnavailable, "")
		return
	}
	if n.Foreign > 0 {
		n.Foreign--
		http.NotFound(w, r)
		return
	}
	if r.Header.Get("Authorization") != "Bearer test-token" {
		refuse(http.StatusForbidden, "forbidden")
		return
	}
	in := n.docker // the swarm of the service that is asked for
	// scripted asks the script of the swarm, which may wait or call the deployer.
	scripted := func(args ...string) (Result, bool) {
		n.mu.Unlock()
		defer n.mu.Lock()
		return in.scripted(args...)
	}
	change := func(args ...string) bool {
		n.mu.Unlock()
		res, ok := in.run(args...)
		n.mu.Lock()
		if ok && res.ExitCode != 0 {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]string{"code": "refused", "message": res.Stderr})
			return false
		}
		return true
	}
	path := strings.TrimPrefix(r.URL.Path, "/nodes/api/")
	switch {
	case path == "swarms":
		res, answered := scripted("service", "ls")
		n.swarms(w, answered && res.ExitCode != 0)
		return
	case path == "nodes":
		out := []map[string]any{}
		for _, d := range append([]*Docker{n.docker}, n.others...) {
			now := time.Now().UTC()
			out = append(out, map[string]any{"id": d.node(), "target": d.node(), "name": d.node(), "joinedAt": now, "lastContactAt": now, "maintenance": nil,
				"capabilities": map[string]any{"docker": true, "architecture": "amd64"}})
		}
		if n.Machines != nil {
			out = n.Machines(out)
		}
		_ = json.NewEncoder(w).Encode(out)
		return
	case path == "shares":
		n.Shared++
		if n.NoShares {
			refuse(http.StatusServiceUnavailable, "")
			return
		}
		out := []nodescontrol.Share{}
		for _, d := range append([]*Docker{n.docker}, n.others...) {
			if d.Share != nil {
				share := *d.Share
				share.Node.ID = d.node()
				if share.Uses == nil {
					for _, user := range append([]*Docker{n.docker}, n.others...) {
						use := nodescontrol.ShareUse{Setting: "on", State: ptr("on")}
						use.Node.ID = user.node()
						share.Uses = append(share.Uses, use)
					}
				}
				out = append(out, share)
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"shares": out})
		return
	case path == "services":
		out := []map[string]any{}
		for id, s := range n.Services {
			if !n.Lost {
				d := n.of(s)
				d.Mu.Lock()
				out = append(out, n.show(id, s, false))
				d.Mu.Unlock()
			}
		}
		_ = json.NewEncoder(w).Encode(out)
		return
	case path == "orphans":
		out := []map[string]string{}
		for _, d := range append([]*Docker{n.docker}, n.others...) {
			d.Mu.Lock()
			for name, svc := range d.Services {
				if id := svc.Labels[nodescontrol.LabelID]; id != "" && (n.Lost || n.Services[id] == nil) {
					out = append(out, map[string]string{"kind": "service", "id": id, "name": name})
				}
			}
			d.Mu.Unlock()
		}
		_ = json.NewEncoder(w).Encode(out)
		return
	case strings.HasSuffix(path, "/volumes"):
		name := r.URL.Query().Get("name")
		in = n.swarm(strings.TrimSuffix(strings.TrimPrefix(path, "swarms/"), "/volumes"))
		res, answered := scripted("volume", "ls", "--filter", "name="+name)
		if answered && res.ExitCode != 0 {
			refuse(http.StatusServiceUnavailable, "")
			return
		}
		out := []map[string]string{}
		if slices.Contains(strings.Fields(res.Stdout), name) {
			out = append(out, map[string]string{"id": "n1", "hostname": "n1"})
		}
		_ = json.NewEncoder(w).Encode(out)
		return
	}
	rest := strings.TrimPrefix(path, "services/")
	if rest == "comparison" {
		n.compare(w, r, raw, refuse)
		return
	}
	id, sub, _ := strings.Cut(rest, "/")
	s := n.Services[id]
	if n.Lost {
		s = nil
	}
	var of struct{ Swarm string } // a definition and a takeover name it
	_ = json.Unmarshal(raw, &of)
	if in = n.of(s); s == nil {
		in = n.swarm(of.Swarm)
	}
	if r.Method != http.MethodGet {
		n.Calls = append(n.Calls, strings.TrimSpace(r.Method+" "+sub))
	}
	answer := func(status int, body func() any) {
		if n.Lose && r.Method != http.MethodGet {
			n.Lose = false
			refuse(http.StatusBadGateway, "")
			return
		}
		w.WriteHeader(status)
		if body != nil {
			_ = json.NewEncoder(w).Encode(body())
		}
	}
	show := func() any {
		in.Mu.Lock()
		defer in.Mu.Unlock()
		return n.show(id, s, true)
	}
	begin := func(operation, deployment string) { n.begin(s, operation, deployment) }
	var lever struct {
		Deployment, Application string
		Replicas                int
	}
	_ = json.Unmarshal(raw, &lever)
	repeated := s != nil && len(s.Results) > 0 && *s.Results[0].Deployment == lever.Deployment
	busy := s != nil && len(s.Results) > 0 && s.Results[0].Outcome == nodescontrol.OutcomePending
	switch {
	case s != nil && s.Ending && r.Method != http.MethodGet && r.Method != http.MethodDelete:
		refuse(http.StatusConflict, nodescontrol.CodeEnded)
	case sub == "replicas" && n.NoScale, r.Method == http.MethodPut && sub == "" && n.Full:
		refuse(http.StatusConflict, nodescontrol.CodeNoSpace)
	case sub == "takeover":
		n.Keys = append(n.Keys, lever.Application)
		if s == nil {
			s = &NodeService{Application: lever.Application, in: in}
			in.Mu.Lock()
			for name, svc := range in.Services {
				if svc.Labels[domain.LabelApplication] == lever.Application {
					if s.Name != "" {
						s.Name = ""
						break
					}
					s.Name = name
				}
			}
			in.Mu.Unlock()
			if s.Name == "" {
				refuse(http.StatusNotFound, "unknown-service")
				return
			}
			n.Services[id] = s
			begin(nodescontrol.OperationTakeover, "")
			if n.Outcome == nodescontrol.OutcomeHealthy {
				n.label(in, s.Name, id)
			}
		}
		answer(http.StatusCreated, show)
	case r.Method == http.MethodPut && sub == "":
		n.put(in, raw, id, s, busy, refuse, change, func(now *NodeService) { s = now; answer(http.StatusOK, show) })
	case s == nil:
		refuse(http.StatusNotFound, "unknown-service")
	case r.Method == http.MethodGet && sub == "":
		if res, answered := scripted("service", "inspect", s.Name); answered && res.ExitCode != 0 {
			refuse(http.StatusServiceUnavailable, "")
			return
		}
		answer(http.StatusOK, show)
	case sub == "results":
		scripted("service", "ps", s.Name)
		out := []nodescontrol.Result{}
		for _, res := range s.Results {
			if want := r.URL.Query().Get("deployment"); want == "" || n.AllOf || want == *res.Deployment {
				out = append(out, res)
			}
		}
		answer(http.StatusOK, func() any { return out })
	case busy && !repeated && (sub == "restart" || sub == "replicas" || sub == "rollback"):
		refuse(http.StatusConflict, nodescontrol.CodeUpdateRunning)
	case sub == "restart":
		if !repeated {
			if !change("service", "update", "--force", s.Name) {
				return
			}
			begin("restart", lever.Deployment)
		}
		answer(http.StatusOK, show)
	case sub == "replicas":
		if !repeated {
			if !change("service", "scale", s.Name+"="+strconv.Itoa(lever.Replicas)) {
				return
			}
			begin("scale", lever.Deployment)
		}
		in.Mu.Lock()
		if svc := in.Services[s.Name]; svc != nil {
			if svc.Replicas, svc.Tasks = lever.Replicas, "Running"; lever.Replicas == 0 {
				svc.Tasks = ""
			}
		}
		in.Mu.Unlock()
		answer(http.StatusOK, show)
	case sub == "rollback":
		if !repeated {
			if s.versionBefore() == nil {
				refuse(http.StatusConflict, nodescontrol.CodeNoVersionBefore)
				return
			}
			if !change("service", "rollback", s.Name) {
				return
			}
			in.Mu.Lock()
			if svc := in.Services[s.Name]; svc != nil && (svc.Previous != nil || svc.DeploymentID == *s.versionBefore().Deployment) {
				in.Revert(svc) // which Swarm may have done by itself before
				svc.UpdateState, svc.Tasks = "completed", "Running 1 second ago"
			}
			in.Mu.Unlock()
			begin(nodescontrol.OperationDeploy, lever.Deployment)
			if s.returns == nil {
				s.returns = map[int64]bool{}
			}
			s.returns[s.Results[0].Generation] = true
		}
		answer(http.StatusOK, show)
	case sub == "handback":
		n.label(in, s.Name, "")
		delete(n.Services, id)
		answer(http.StatusAccepted, nil)
	case r.Method == http.MethodDelete && n.Stuck:
		s.Ending = true
		answer(http.StatusAccepted, nil)
	case r.Method == http.MethodDelete && in.silent():
		s.Ending, s.givenUp = true, true // it is ending at once, and the manager hears of it later
		answer(http.StatusAccepted, nil)
	case r.Method == http.MethodDelete:
		if !change("service", "rm", s.Name) {
			return
		}
		in.Mu.Lock()
		delete(in.Services, s.Name)
		in.Mu.Unlock()
		delete(n.Services, id)
		answer(http.StatusAccepted, nil)
	default:
		refuse(http.StatusNotFound, "unknown-route")
	}
}

// begin adds a generation.
func (n *Nodes) begin(s *NodeService, operation, deployment string) *nodescontrol.Result {
	res := nodescontrol.Result{Generation: int64(len(s.Results) + 1), Operation: operation, Deployment: &deployment, Outcome: n.Outcome, Kept: n.Keeps}
	if n.Outcome == nodescontrol.OutcomeRolledBack || n.Outcome == nodescontrol.OutcomeFailed {
		res.FailedTasks, res.Problem, res.Reason = n.Failed, ptr("the health check said no"), ptr("unhealthy")
	}
	s.Results = append([]nodescontrol.Result{res}, s.Results...)
	n.begun++
	s.requested = n.begun
	return &s.Results[0]
}

// decided reports whether a definition is not taken, as its deployment has a result: only the last healthy one is taken
// again, over one that failed (nodes-134). The one that a rollback put back counts there too, which is not told here.
func (s *NodeService) decided(deployment string) bool {
	var own, newest, healthy *nodescontrol.Result // of the definitions that were requested
	for i := range s.Results {
		r := &s.Results[i]
		if r.Operation != nodescontrol.OperationDeploy {
			continue
		}
		if newest == nil {
			newest = r
		}
		if s.returns[r.Generation] || r.Deployment == nil || r.Outcome == nodescontrol.OutcomeSuperseded {
			continue
		}
		if own == nil && *r.Deployment == deployment {
			own = r
		}
		if healthy == nil && r.Outcome == nodescontrol.OutcomeHealthy {
			healthy = r
		}
	}
	if own == nil || own.Outcome == nodescontrol.OutcomePending {
		return false
	}
	return own != healthy || newest.Outcome != nodescontrol.OutcomeFailed
}

func (n *Nodes) put(in *Docker, raw []byte, id string, s *NodeService, busy bool, refuse func(int, string), change func(...string) bool, done func(*NodeService)) {
	var req nodescontrol.Request
	_ = json.Unmarshal(raw, &req)
	if s != nil && string(raw) == s.last {
		done(s)
		return
	}
	if s != nil && s.decided(req.Deployment) {
		done(s)
		return
	}
	if busy {
		refuse(http.StatusConflict, nodescontrol.CodeUpdateRunning)
		return
	}
	for other, svc := range n.Services {
		if other != id && svc.Name == req.Name && n.of(svc) == in && !n.Lost {
			refuse(http.StatusConflict, "name-taken")
			return
		}
	}
	verb := "update"
	if there := in.Service(req.Name); there == nil {
		verb = "create"
	} else if there.ByHand {
		refuse(http.StatusConflict, "name-taken")
		return
	}
	if in.Service("qits_"+req.Name) != nil {
		n.Beside = append(n.Beside, req.Name)
	}
	kept := s != nil && len(s.Results) > 0 && s.Results[0].Outcome == nodescontrol.OutcomeHealthy && n.same(s.last, string(raw)) && n.sameDNS(in, req)
	if !change(command(verb, req.Name, req, kept || n.Keeps)...) {
		return
	}
	if s == nil {
		s = &NodeService{Name: req.Name, in: in}
		n.Services[id], n.Lost = s, false
	}
	n.Bodies = append(n.Bodies, req)
	s.last, s.defined = string(raw), true
	res := n.begin(s, nodescontrol.OperationDeploy, req.Deployment)
	res.Kept = n.Keeps || kept
	defer func() { done(s) }()
	if n.Outcome != nodescontrol.OutcomeHealthy {
		return
	}
	in.Mu.Lock()
	state, message := "completed", ""
	if res.Kept {
		svc := in.Services[s.Name]
		task, template, image := svc.TaskDep, cmp.Or(svc.TemplateDep, svc.TaskDep), svc.Image
		n.apply(id, s, req, false)
		svc.TaskDep, svc.TemplateDep, svc.Image = task, template, image
	} else {
		state, message = n.apply(id, s, req, true)
		if in.Healthy != nil && in.Healthy(req.Image) && state == "updating" {
			since := time.Now().UTC()
			res.HealthySince = &since
		}
	}
	in.Mu.Unlock()
	n.outcome(res, state, message)
}

func (n *Nodes) swarms(w http.ResponseWriter, silent bool) {
	out := []any{n.oneSwarm(n.docker, n.Stale || silent)}
	for _, other := range n.others {
		out = append(out, n.oneSwarm(other, false))
	}
	_ = json.NewEncoder(w).Encode(out)
}

func (n *Nodes) oneSwarm(in *Docker, silent bool) map[string]any {
	in.Mu.Lock()
	defer in.Mu.Unlock()
	now := time.Now().UTC()
	live := &now
	if silent {
		long := now.Add(-time.Hour)
		live = &long
	} else if !in.SaidAt.IsZero() {
		live = &in.SaidAt
	}
	out := map[string]any{"id": in.ID, "liveAt": live, "upstreamDns": in.Upstream, "abilities": []string{nodescontrol.AbilityLive}}
	if n.OldAgent {
		out["liveAt"], out["abilities"] = nil, []string{}
	}
	if n.NotYet {
		out["liveAt"] = nil
	}
	nodes := []map[string]any{}
	for id, node := range in.Nodes {
		one := map[string]any{"id": id, "hostname": id, "state": node.State, "availability": node.Availability, "changedAt": node.UpdatedAt, "node": map[string]string{"id": id}}
		if node.NoAgent {
			one["node"] = nil
		}
		nodes = append(nodes, one)
	}
	if in.Nodes == nil {
		nodes = append(nodes, map[string]any{"id": "n1", "hostname": "n1", "state": "ready", "availability": "active", "changedAt": now.Add(-24 * time.Hour), "node": map[string]string{"id": "n1"}})
	}
	unmanaged := []map[string]any{}
	for name, svc := range in.Services {
		if svc.Labels[nodescontrol.LabelID] == "" {
			unmanaged = append(unmanaged, map[string]any{"name": name, "application": svc.Labels[domain.LabelApplication], "image": svc.Image, "live": svc.live()})
		}
	}
	out["nodes"], out["unmanaged"] = nodes, unmanaged
	return out
}

// versionBefore is the definition that can be put back, nil for none, as nodes-control keeps it (its
// internal/nodes/serviceversion.go): the last healthy one before the present one, until that is healthy again itself.
func (s *NodeService) versionBefore() *nodescontrol.Result {
	var present *nodescontrol.Result // the present definition, nil when it is not a healthy one
	var kept []*nodescontrol.Result  // the newest first
	for _, r := range slices.Backward(s.Results) {
		healthy := r.Outcome == nodescontrol.OutcomeHealthy
		switch {
		case r.Operation != nodescontrol.OperationDeploy:
		case s.returns[r.Generation]:
			if present = nil; healthy && len(kept) > 0 {
				present, kept = kept[0], kept[1:]
			}
		default:
			if present != nil {
				kept = append([]*nodescontrol.Result{present}, kept...)
			}
			if present = nil; healthy {
				if present = &r; r.Kept && len(kept) > 0 { // the same version in other words
					kept = kept[1:]
				} else {
					kept = kept[:min(1, len(kept))]
				}
			}
		}
	}
	if len(kept) == 0 {
		return nil
	}
	return kept[0]
}

// show is a service. The caller holds the locks of n and of the swarm.
func (n *Nodes) show(id string, s *NodeService, whole bool) map[string]any {
	out := map[string]any{"id": id, "consumer": nodescontrol.Consumer, "swarm": n.of(s).ID, "name": s.Name, "state": "running", "wanted": "running",
		"generation": len(s.Results), "environment": map[string]string{}, "secretNames": []string{}, "running": 0, "live": nil, "image": nil}
	svc := n.of(s).Services[s.Name]
	if svc != nil {
		if s.defined {
			out["environment"], out["secretNames"] = svc.environment()
			out["image"] = svc.Image
			if s.last != "" {
				var req nodescontrol.Request
				if json.Unmarshal([]byte(s.last), &req) == nil && len(req.Directories) > 0 && req.Project != "" && req.Component != "" {
					dirs := make([]nodescontrol.DefinedDirectory, 0, len(req.Directories))
					for _, d := range req.Directories {
						dirs = append(dirs, nodescontrol.DefinedDirectory{
							Name:     d.Name,
							Source:   "/srv/" + req.Project + "/" + req.Component + "/" + d.Name,
							Path:     d.Path,
							ReadOnly: d.ReadOnly,
							Shared:   d.Shared,
							Cache:    d.Cache,
						})
					}
					out["directories"] = dirs
				}
			}
		}
		out["live"] = svc.live()
		if svc.runs() {
			out["running"] = svc.Replicas
		}
	}
	switch {
	case s.Ending:
		out["state"], out["wanted"] = nodescontrol.StateEnding, "ended"
	case n.SwarmAway, !n.of(s).SaidAt.IsZero():
		out["state"] = nodescontrol.StateSwarmAway
	case svc == nil || svc.ByHand:
		out["state"], out["running"], out["live"] = nodescontrol.StateGone, 0, nil
	case svc.UpdateState == "updating", len(s.Results) > 0 && s.Results[0].Outcome == nodescontrol.OutcomePending:
		out["state"] = "updating"
	case svc.Replicas == 0:
		out["state"] = "stopped"
	case !svc.runs():
		out["state"] = "degraded"
	}
	if len(s.Results) > 0 {
		out["result"] = s.Results[0]
	}
	if before := s.versionBefore(); before != nil {
		out["versionBefore"] = map[string]any{"generation": before.Generation, "deployment": before.Deployment}
	}
	if !whole || svc == nil {
		return out
	}
	tasks := []map[string]any{}
	node := cmp.Or(svc.Node, "n1")
	wanted := svc.Wanted
	if state, _, _ := strings.Cut(strings.ToLower(svc.Tasks), " "); !svc.runs() && state != "" && wanted == nil {
		wanted = []Task{{Node: node, State: state}}
	}
	nilIfEmpty := func(v string) any {
		if v == "" {
			return nil
		}
		return v
	}
	for i, t := range wanted {
		var dep any
		if !t.NoDeployment {
			dep = nilIfEmpty(cmp.Or(t.Deployment, svc.TaskDep))
		}
		tasks = append(tasks, map[string]any{"id": "wanted-" + strconv.Itoa(i), "node": map[string]string{"id": t.Node, "hostname": t.Node}, "wanted": "running", "state": t.State, "image": cmp.Or(t.Image, svc.Image), "deployment": dep})
	}
	if svc.runs() && wanted == nil {
		image := svc.Image
		if svc.TaskDep != svc.DeploymentID && svc.DeploymentID != "" {
			if image = "x/before:1"; svc.Previous != nil {
				image = svc.Previous.Image
			}
		}
		for range svc.Replicas {
			tasks = append(tasks, map[string]any{"id": "task-" + s.Name, "node": map[string]string{"id": node, "hostname": node}, "wanted": "running", "state": "running", "image": image, "deployment": nilIfEmpty(svc.TaskDep)})
		}
	}
	for i, t := range svc.Ended {
		var dep any
		switch {
		case t.NoDeployment:
		case t.Deployment != "":
			dep = t.Deployment
		case t.Image != "" && t.Image != svc.Image:
		default:
			dep = nilIfEmpty(svc.TaskDep)
		}
		tasks = append(tasks, map[string]any{"id": "ended-" + strconv.Itoa(i), "node": map[string]string{"id": t.Node, "hostname": t.Node}, "wanted": "shutdown",
			"state": t.State, "since": t.At, "error": t.Err, "image": cmp.Or(t.Image, svc.Image), "deployment": dep, "exitCode": t.ExitCode})
	}
	out["tasks"], out["inspect"] = tasks, svc.inspect()
	return out
}

func (n *Nodes) compare(w http.ResponseWriter, r *http.Request, raw []byte, refuse func(int, string)) {
	n.Compared++
	if slow := n.Slow; slow > 0 {
		n.mu.Unlock()
		select {
		case <-r.Context().Done():
		case <-time.After(slow):
		}
		n.mu.Lock()
	}
	var req nodescontrol.Request
	_ = json.Unmarshal(raw, &req)
	yes, no := true, false
	c := nodescontrol.Comparison{Swarm: req.Swarm, Name: req.Name, Found: &yes, ReplacesTasks: &no, Changes: []nodescontrol.Change{}}
	svc := n.swarm(req.Swarm).Service(req.Name)
	switch {
	case n.Comparison != nil:
		c = *n.Comparison
		c.Name = req.Name
	case svc == nil:
		c.Found = &no
	default:
		in := n.swarm(req.Swarm)
		in.Mu.Lock()
		live := map[string]string{}
		for _, kv := range svc.Env {
			k, v, _ := strings.Cut(kv, "=")
			live[k] = v
		}
		in.Mu.Unlock()
		for _, k := range slices.Sorted(maps.Keys(req.Secrets)) {
			if had, there := live[k]; !there {
				c.Changes = append(c.Changes, nodescontrol.Change{Field: "secrets", Name: ptr(k), Change: "added"})
			} else if had != string(req.Secrets[k]) {
				c.Changes = append(c.Changes, nodescontrol.Change{Field: "secrets", Name: ptr(k), Change: "changed"})
			}
		}
		if len(live) > 0 { // a test that puts a service there may leave out its environment
			replaces := len(c.Changes) > 0
			for k, v := range req.Environment {
				had, there := live[k]
				replaces = replaces || (!there || had != v) && !slices.Contains(req.Volatile.Environment, k)
			}
			c.ReplacesTasks = &replaces
		}
	}
	for id, s := range n.Services {
		if s.Name == req.Name && n.of(s) == n.swarm(req.Swarm) {
			c.Service = &id
		}
	}
	c.Room = n.Room
	n.Replaces = append(n.Replaces, r.URL.Query().Get("replaces"))
	if status := map[string]int{"too-large": 409, "invalid-request": 400, "unknown-swarm": 404, "agent-too-old": 409, "no-answer": 504, "node-away": 503}[n.NoCompare]; status != 0 {
		refuse(status, n.NoCompare)
		return
	}
	_ = json.NewEncoder(w).Encode(c)
}

// registry answers for the image <name>/manifests/<tag or digest>. A script of `pull <image>` that fails says why.
func (f *Docker) registry(w http.ResponseWriter, path string) {
	name, reference, _ := strings.Cut(path, "/manifests/")
	sep := ":"
	if strings.HasPrefix(reference, "sha256:") {
		sep = "@"
	}
	suffix := "/" + name + sep + reference
	f.Mu.Lock()
	image, digest := "registry"+suffix, ""
	for ref, d := range f.Digests {
		if strings.HasSuffix(ref, suffix) {
			image = ref
			_, digest, _ = strings.Cut(d, "@")
		}
	}
	f.Mu.Unlock()
	res, answered := f.run("pull", image)
	switch {
	case !answered || res.ExitCode == 0:
		if digest != "" {
			w.Header().Set("Docker-Content-Digest", digest)
		}
		_, _ = io.WriteString(w, "{}")
	case strings.Contains(res.Stderr, "unauthorized"), strings.Contains(res.Stderr, "denied"):
		w.WriteHeader(http.StatusUnauthorized)
	case strings.Contains(res.Stderr, "manifest unknown"), strings.Contains(res.Stderr, "not found"), strings.Contains(res.Stderr, "no such image"):
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"errors":[{"code":"MANIFEST_UNKNOWN"}]}`)
	default:
		w.WriteHeader(http.StatusBadGateway)
	}
}

// Deploy is a definition that a process before has requested: another image, for a deployment.
func (f *Docker) Deploy(name, image, deployment string) {
	n := f.Control
	n.mu.Lock()
	defer n.mu.Unlock()
	f.Mu.Lock()
	defer f.Mu.Unlock()
	svc := f.Services[name]
	before := *svc
	before.Labels, before.Previous = maps.Clone(svc.Labels), nil
	svc.Previous, svc.Image, svc.DeploymentID, svc.TemplateDep = &before, image, deployment, deployment
	f.settle(svc)
	for _, s := range n.Services {
		if s.Name == name {
			s.last = ""
			n.outcome(n.begin(s, nodescontrol.OperationDeploy, deployment), svc.UpdateState, svc.UpdateMsg)
		}
	}
}
