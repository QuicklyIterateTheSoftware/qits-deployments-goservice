// Package swarmtest is a swarm with nodes-control and a registry before it, for tests that run the deployer: the
// scenarios of internal/deploy, and the golden masters of the events that a deployment publishes.
package swarmtest

import (
	"cmp"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
)

// Result is what a command answers. The deployer runs none: see Docker.Calls.
type Result struct {
	ExitCode       int
	Stdout, Stderr string
}

// Service is a service of the swarm.
type Service struct {
	Image        string
	DeploymentID string
	// UpdateState is Swarm's: "", "updating", "completed", "rollback_completed" or "paused".
	UpdateState string
	UpdateMsg   string
	StartedAt   string // of the last update; a test may set it to anything
	Tasks       string // begins with "Running" while the wanted tasks run, or with the state of the one that is to
	TaskDep     string // the deployment of the tasks that run
	TemplateDep string // the deployment in ContainerSpec.Labels; defaults to DeploymentID when empty
	Previous    *Service
	Replicas    int
	Labels      map[string]string
	Env         []string
	Networks    []string
	Aliases     []string
	Addresses   map[string]string // by network
	DNS         []string
	Mounts      []string // <source>|<target>
	ReadOnly    []string // the targets of the Mounts that are read-only
	Ports       []string // <published>:<target>/<protocol>/<mode>, sorted
	Secrets     map[string]string
	Order       string // of an update, stop-first as Swarm has it when it is empty
	Node        string // the hostname, for its only task
	UpdatedAt   time.Time
	Ended       []Task // tasks that run no more
	Wanted      []Task // the tasks that are to run, in place of those that Tasks says
	// ByHand says that nodes-control does not have it. It is so for a qits_<name> that no deployment made.
	ByHand bool
	// Unknown says that the swarm does not say what it has.
	Unknown bool
}

// Task is a task. At, Err and ExitCode are of one that ended.
type Task struct {
	Node, State, Err, Image, Deployment string // Image is the service's when it is empty
	NoDeployment                        bool   // emit deployment: null
	At                                  time.Time
	ExitCode                            int
}

// Node is a node of the swarm.
type Node struct {
	State, Availability string
	UpdatedAt           time.Time
	NoAgent             bool
}

// Docker is the swarm. What nodes-control changes in it is kept in memory, and in Calls.
type Docker struct {
	ID string // how nodes-control knows the swarm
	// SaidAt is when its manager last said what runs, now while it is zero. It is not reached since.
	SaidAt time.Time
	Mu     sync.Mutex // hold it to touch the fields while a deployer may run
	// Calls are the changes and the questions for an image, told as commands of the Docker command line, which is how
	// people read them: service create, update, scale and rm with the flags for what is asked for, and pull.
	Calls    [][]string
	Services map[string]*Service
	Digests  map[string]string // image ref -> RepoDigest line
	Nodes    map[string]Node   // by id; one that is ready while it is empty
	Upstream []string
	Share    *nodescontrol.Share // the network that its node shares, nil for none; the node is filled in
	Self     string              // the service that the deployer runs as
	// Outcome is the UpdateState an update to image ends in; nil completes every update.
	// "updating" and "" never reach a verdict.
	Outcome func(image string) (state, message string)
	// Healthy says of an image whose update ends as "updating" that its new tasks are healthy: Swarm
	// watches them. Nil is no.
	Healthy func(image string) bool
	// Script, when it returns true, answers a command instead: an answer that failed is refused, or not known. Beside
	// those of Calls it is asked for `service ls` when it is asked what runs, `service inspect <name>` for one service,
	// `service ps <name>` for the results of one, and `volume ls --filter name=<name>`.
	Script func(args []string) (Result, bool)

	Control *Nodes // nodes-control
}

// New is a swarm without services.
func New() *Docker {
	f := &Docker{ID: SwarmID, Services: map[string]*Service{}, Digests: map[string]string{}, Self: "dev-qits-deployments-goservice", Upstream: []string{"185.12.64.1"}, Share: shared("qits-private", "10.231.0.0/20", "dev-qits-dns:5300")}
	f.Control = &Nodes{docker: f, Services: map[string]*NodeService{}, Outcome: "healthy"}
	return f
}

func shared(network, subnet, dns string) *nodescontrol.Share {
	s := &nodescontrol.Share{Network: network, Subnet: subnet, Ports: []int{443}}
	if dns != "" {
		s.DNS = &dns
	}
	return s
}

// Elsewhere is another swarm of the same nodes-control, on the node of that name, which shares the network apps. What is put there has a home that names
// the swarm.
func (f *Docker) Elsewhere(id, node string) *Docker {
	other := &Docker{ID: id, Services: map[string]*Service{}, Digests: f.Digests, Nodes: map[string]Node{node: {State: "ready", Availability: "active"}}, Control: f.Control,
		Upstream: []string{"192.0.2.53"}, Share: shared("apps", "10.231.16.0/20", "")}
	f.Control.Set(func() { f.Control.others = append(f.Control.others, other) })
	return other
}

// Silent has the manager of the swarm say nothing since that time. The zero time ends it: then the manager removes what
// was given up meanwhile.
func (f *Docker) Silent(since time.Time) {
	f.Mu.Lock()
	f.SaidAt = since
	f.Mu.Unlock()
	if since.IsZero() && f.Control != nil {
		f.Control.catchUp(f)
	}
}

// Fail is a command that was refused with msg.
func Fail(msg string) Result { return Result{ExitCode: 1, Stderr: msg} }

// Out is a command that printed s.
func Out(s string) Result { return Result{Stdout: s} }

// scripted asks the script. The caller holds no lock.
func (f *Docker) scripted(args ...string) (Result, bool) {
	f.Mu.Lock()
	script := f.Script
	f.Mu.Unlock()
	if script == nil {
		return Result{}, false
	}
	return script(args)
}

// run notes a command and asks the script. The caller holds no lock.
func (f *Docker) run(args ...string) (Result, bool) {
	f.Mu.Lock()
	f.Calls = append(f.Calls, args)
	f.Mu.Unlock()
	return f.scripted(args...)
}

// settle writes the status that Swarm gives the update just made, and lets the tasks follow it.
func (f *Docker) settle(svc *Service) {
	state, msg := "completed", ""
	if f.Outcome != nil {
		state, msg = f.Outcome(svc.Image)
	}
	svc.UpdateState, svc.UpdateMsg = state, msg
	switch state {
	case "updating":
		if f.Healthy != nil && f.Healthy(svc.Image) {
			svc.TaskDep = svc.DeploymentID
		}
	case "completed":
		svc.TaskDep = svc.DeploymentID
	case "rollback_completed":
		f.Revert(svc)
	}
}

// End gives the verdict on the update of a service that is still "updating": "completed" or
// "rollback_completed".
func (f *Docker) End(service, state, message string) {
	f.Mu.Lock()
	svc := f.Services[service]
	if state == "rollback_completed" {
		f.Revert(svc)
	}
	svc.UpdateState, svc.UpdateMsg, svc.TaskDep = state, message, svc.DeploymentID
	f.Mu.Unlock()
	f.Control.ended(f, service, state, message)
}

// Revert is Swarm putting the version before back.
func (f *Docker) Revert(svc *Service) {
	p := svc.Previous
	if p == nil {
		return
	}
	svc.Image, svc.DeploymentID, svc.Labels, svc.Env, svc.Ports, svc.DNS, svc.TaskDep, svc.TemplateDep, svc.Previous = p.Image, p.DeploymentID, p.Labels, p.Env, p.Ports, p.DNS, p.DeploymentID, p.DeploymentID, nil
}

// Put adds a service that runs already. nodes-control has it, and a deployment made it, unless it is ByHand.
func (f *Docker) Put(name string, svc *Service) {
	f.Mu.Lock()
	if svc.Labels == nil {
		svc.Labels = map[string]string{}
	}
	if svc.Networks == nil {
		svc.Networks = []string{"qits-net"}
	}
	if svc.Replicas == 0 && strings.HasPrefix(svc.Tasks, "Running") {
		svc.Replicas = 1
	}
	if strings.HasPrefix(name, "qits_") && svc.DeploymentID == "" && svc.Labels[domain.LabelDeployment] == "" {
		svc.ByHand = true
	}
	if !svc.ByHand && svc.DeploymentID == "" && svc.Labels[domain.LabelDeployment] == "" {
		svc.DeploymentID = "a-deployment"
	}
	if svc.TaskDep == "" {
		svc.TaskDep = svc.DeploymentID
	}
	f.Services[name] = svc
	f.Mu.Unlock()
	if !svc.ByHand {
		f.Control.adopt(f, name, svc)
	}
}

// Service is the service of that name, or nil.
func (f *Docker) Service(name string) *Service {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	return f.Services[name]
}

// SetScript puts fn before the default answers; nil takes it away.
func (f *Docker) SetScript(fn func(args []string) (Result, bool)) {
	f.Mu.Lock()
	f.Script = fn
	f.Mu.Unlock()
}

// CallsLike returns the recorded calls whose argv starts with prefix.
func (f *Docker) CallsLike(prefix ...string) [][]string {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	var out [][]string
	for _, c := range f.Calls {
		if len(c) >= len(prefix) && slices.Equal(c[:len(prefix)], prefix) {
			out = append(out, c)
		}
	}
	return out
}

// ResetCalls forgets the recorded calls.
func (f *Docker) ResetCalls() {
	f.Mu.Lock()
	f.Calls = nil
	f.Mu.Unlock()
}

// ArgAfter is the argument after the first flag of argv, or "".
func ArgAfter(argv []string, flag string) string {
	for i := 0; i < len(argv)-1; i++ {
		if argv[i] == flag {
			return argv[i+1]
		}
	}
	return ""
}

// live is the live of a service as nodes-control shows it. The caller holds Mu.
func (s *Service) live() map[string]any {
	if s.Unknown {
		return nil
	}
	labels := map[string]string{}
	for k, v := range s.Labels {
		if strings.HasPrefix(k, "qits.platform.deployments.") {
			labels[k] = v
		}
	}
	if s.DeploymentID != "" {
		labels[domain.LabelDeployment] = s.DeploymentID // it is in one place there
	}
	ports := []map[string]any{}
	for _, p := range s.Ports {
		published, rest, _ := strings.Cut(p, ":")
		f := strings.Split(rest, "/")
		target, _ := strconv.Atoi(f[0])
		port := map[string]any{"target": target, "protocol": f[1], "mode": f[2], "published": nil}
		if n, err := strconv.Atoi(published); err == nil {
			port["published"] = n
		}
		ports = append(ports, port)
	}
	networks := []map[string]any{}
	for _, n := range s.Networks {
		networks = append(networks, map[string]any{"name": n, "address": cmp.Or(s.Addresses[n], "10.0.0.9")})
	}
	mounts := []map[string]any{}
	for _, m := range s.Mounts {
		source, target, _ := strings.Cut(m, "|")
		kind := "volume"
		if strings.HasPrefix(source, "/") {
			kind = "bind"
		}
		mounts = append(mounts, map[string]any{"type": kind, "source": source, "target": target, "readOnly": slices.Contains(s.ReadOnly, target)})
	}
	return map[string]any{"labels": labels, "image": s.Image, "replicas": s.Replicas, "ports": ports, "networks": networks,
		"dns": append([]string{}, s.DNS...), "mounts": mounts, "updatedAt": s.UpdatedAt}
}

func (s *Service) runs() bool { return strings.HasPrefix(s.Tasks, "Running") && s.Replicas > 0 }

// environment is what of Env is not secret, and the names of what is.
func (s *Service) environment() (env map[string]string, secrets []string) {
	env, secrets = map[string]string{}, []string{}
	for _, kv := range s.Env {
		k, v, _ := strings.Cut(kv, "=")
		if domain.LooksSecret(k) {
			secrets = append(secrets, k)
		} else {
			env[k] = v
		}
	}
	slices.Sort(secrets)
	return env, secrets
}

func (s *Service) inspect() map[string]any {
	mounts, secrets := []map[string]any{}, []map[string]any{}
	for _, m := range s.Mounts {
		source, target, _ := strings.Cut(m, "|")
		kind := "volume"
		if strings.HasPrefix(source, "/") {
			kind = "bind"
		}
		mounts = append(mounts, map[string]any{"Type": kind, "Source": source, "Target": target, "ReadOnly": slices.Contains(s.ReadOnly, target)})
	}
	for _, name := range slices.Sorted(maps.Keys(s.Secrets)) {
		secrets = append(secrets, map[string]any{"SecretName": name, "File": map[string]any{"Name": s.Secrets[name]}})
	}
	containerLabels := map[string]string{}
	if dep := cmp.Or(s.TemplateDep, s.DeploymentID); dep != "" {
		containerLabels[domain.LabelDeployment] = dep
	}
	return map[string]any{"Spec": map[string]any{
		"TaskTemplate": map[string]any{
			"ContainerSpec": map[string]any{"Labels": containerLabels, "Mounts": mounts, "Secrets": secrets, "StopGracePeriod": 10 * time.Second},
			"Networks":      []map[string]any{{"Aliases": s.Aliases}},
		},
		"UpdateConfig": map[string]any{"Order": cmp.Or(s.Order, "stop-first")},
	}}
}
