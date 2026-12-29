// Package swarmtest is a scripted docker CLI for tests that run the deployer: the scenarios of
// internal/deploy, and the golden masters of the events that a deployment publishes.
package swarmtest

import (
	"cmp"
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

// Service is a swarm service as Docker keeps it.
type Service struct {
	Image        string
	DeploymentID string
	UpdateState  string
	UpdateMsg    string
	StartedAt    string // UpdateStatus.StartedAt, as docker prints it
	Tasks        string // `docker service ps` output; "" means no task lines
	// TaskDep is the deployment label on the running tasks. It follows DeploymentID only once an
	// update completed: until then a start-first predecessor's task is the one that runs.
	TaskDep   string
	Previous  *Service // the spec before the last update
	OnFailure string   // --update-failure-action of the last update
	Replicas  int
	Labels    map[string]string
	Env       []string
	Networks  []string
	Aliases   []string // network aliases the create declared
	Mounts    []string // <source>|<target>, as set by a test: a create does not fill it
	ReadOnly  []string // the targets of the Mounts that are read-only
	Ports     []string // published ports, <published>:<target>/<protocol>/<mode>, sorted
	UpdatedAt time.Time
	// CompletedAt is UpdateStatus.CompletedAt. It is told, with StartedAt, only when it is set.
	CompletedAt time.Time
	Ended       []Task // tasks that run no more
}

// Task is a task that ended.
type Task struct {
	Deployment, Node, State, Err string
	At                           time.Time
	ExitCode                     int
}

// Node is a node of the swarm.
type Node struct {
	State, Availability string
	UpdatedAt           time.Time
}

// port is a --publish, --publish-add or --publish-rm as docker's CLI reads it: ingress unless
// host is stated, also in the short form <target>/<protocol>.
func port(arg string) (published, rest string) {
	if !strings.Contains(arg, "=") {
		target, proto, _ := strings.Cut(arg, "/")
		return "", target + "/" + cmp.Or(proto, "tcp") + "/ingress"
	}
	f := map[string]string{"protocol": "tcp", "mode": "ingress"}
	for _, part := range strings.Split(arg, ",") {
		k, v, _ := strings.Cut(part, "=")
		f[k] = v
	}
	return f["published"], f["target"] + "/" + f["protocol"] + "/" + f["mode"]
}

// updatePorts is updatePorts of docker/cli: a removal takes every published port with its target,
// protocol and mode, and an added port is skipped when the service had it, also if it is removed.
func updatePorts(had, add, rm []string) []string {
	var out []string
	for _, p := range had {
		_, rest, _ := strings.Cut(p, ":")
		if !slices.ContainsFunc(rm, func(r string) bool { _, gone := port(r); return gone == rest }) {
			out = append(out, p)
		}
	}
	for _, a := range add {
		published, rest := port(a)
		if p := published + ":" + rest; !slices.Contains(had, p) {
			out = append(out, p)
		}
	}
	slices.Sort(out)
	return out
}

// Docker is a scripted docker CLI. Services created or updated through it
// are kept in memory, so later inspections see what the deployer wrote.
type Docker struct {
	Mu       sync.Mutex // hold it to touch the fields while a deployer may run
	Calls    [][]string
	Services map[string]*Service
	Digests  map[string]string // image ref -> RepoDigest line
	Nodes    map[string]Node   // by id
	Self     string            // this deployer's own service name; "" is a docker that does not say
	// Outcome is the UpdateStatus an update to image ends in; nil completes every update.
	// "updating" and "" never reach a verdict.
	Outcome func(image string) (state, message string)
	// Healthy says of an image whose update ends as "updating" that its new tasks are healthy: docker
	// watches them. Nil is no.
	Healthy func(image string) bool
	updates int // stamps StartedAt, one second apart
	// Script, when it returns true, answers a call before the defaults do.
	Script func(args []string) (swarm.CmdResult, bool)
}

// New is a docker without services, which knows this deployer's own container.
func New() *Docker {
	return &Docker{Services: map[string]*Service{}, Digests: map[string]string{}, Self: "dev-qits-deployments-goservice"}
}

// Run answers one call of the docker CLI, as swarm.Runner.
func (f *Docker) Run(_ context.Context, _ []string, _ string, _ string, args ...string) (swarm.CmdResult, error) {
	f.Mu.Lock()
	f.Calls = append(f.Calls, append([]string(nil), args...))
	script := f.Script
	f.Mu.Unlock()
	if script != nil {
		if res, ok := script(args); ok {
			return res, nil
		}
	}
	f.Mu.Lock()
	defer f.Mu.Unlock()
	return f.Answer(args), nil
}

var okRes = swarm.CmdResult{}

// Fail is a call that docker refused with msg.
func Fail(msg string) swarm.CmdResult { return swarm.CmdResult{ExitCode: 1, Stderr: msg} }

// Out is a call that printed s.
func Out(s string) swarm.CmdResult { return swarm.CmdResult{Stdout: s} }

// Answer is what docker says to a call that no script answers. The caller holds Mu.
func (f *Docker) Answer(args []string) swarm.CmdResult {
	if len(args) == 0 {
		return okRes
	}
	last := args[len(args)-1]
	switch args[0] {
	case "pull":
		return okRes
	case "info":
		return Out("swarm-1\n")
	case "inspect":
		if ArgAfter(args, "--type") == "task" {
			if strings.Contains(ArgAfter(args, "--format"), "json .Status") {
				return Out(f.endedTasks(args))
			}
			svc, ok := f.Services[strings.TrimPrefix(last, "task-")]
			if !ok {
				return Fail("no such task: " + last)
			}
			state := strings.ToLower(strings.Split(svc.Tasks+" ", " ")[0])
			return Out(state + "|" + svc.TaskDep)
		}
		// SelfServiceName
		if f.Self != "" {
			return Out(f.Self + "\n")
		}
		return Fail("no such object")
	case "image":
		if len(args) > 3 && strings.Contains(args[3], ".RootFS.Layers") {
			// The content key reads layers and config, not the manifest digest: a ref is known by
			// the digest its tag resolves to, or by being that digest itself.
			for ref, d := range f.Digests {
				if ref == last || d == last {
					return Out(`["sha256:` + d + `"]|{"Cmd":["run"]}|linux|amd64|` + "\n")
				}
			}
			return Fail("no such image")
		}
		if d, ok := f.Digests[last]; ok {
			return Out(d + "\n")
		}
		return Fail("no such image")
	case "node":
		n, ok := f.Nodes[last]
		if !ok {
			return Fail("Error: No such node: " + last)
		}
		return Out(n.State + "|" + n.Availability + "|" + asJSON(n.UpdatedAt))
	case "network":
		return Out(last + "\n")
	case "ps":
		return okRes
	case "service":
	default:
		return okRes
	}
	if len(args) < 2 {
		return okRes
	}
	switch args[1] {
	case "create":
		svc := &Service{Image: last, Tasks: "Running 2 seconds ago", Replicas: 1, Labels: map[string]string{}, Networks: []string{"qits-net"}}
		name := ""
		for i := 0; i < len(args)-1; i++ {
			switch args[i] {
			case "--name":
				name = args[i+1]
			case "--label":
				k, v, _ := strings.Cut(args[i+1], "=")
				svc.Labels[k] = v
			case "--publish":
				svc.Ports = updatePorts(svc.Ports, []string{args[i+1]}, nil)
			case "--env":
				svc.Env = append(svc.Env, args[i+1])
			case "--network":
				for _, part := range strings.Split(args[i+1], ",") {
					if a, ok := strings.CutPrefix(part, "alias="); ok {
						svc.Aliases = append(svc.Aliases, a)
					}
				}
			}
		}
		svc.DeploymentID = svc.Labels[domain.LabelDeployment]
		svc.TaskDep = svc.DeploymentID
		if f.Outcome != nil {
			if state, _ := f.Outcome(last); state == "updating" || state == "" {
				svc.Tasks = "Starting 1 second ago"
			}
		}
		f.Services[name] = svc
		return okRes
	case "update":
		svc, ok := f.Services[last]
		if !ok {
			return Fail("service " + last + " not found")
		}
		before := *svc
		before.Labels = maps.Clone(svc.Labels)
		svc.Previous = &before
		labelsOnly := true // an update of service labels only replaces no task
		var portsAdded, portsRemoved []string
		for i := 2; i < len(args)-1; i++ {
			switch args[i] {
			case "--detach", "--no-resolve-image":
				continue
			case "--image":
				svc.Image = args[i+1]
			case "--replicas":
				svc.Replicas, _ = strconv.Atoi(args[i+1])
			case "--publish-add":
				portsAdded = append(portsAdded, args[i+1])
			case "--publish-rm":
				portsRemoved = append(portsRemoved, args[i+1])
			case "--update-failure-action":
				svc.OnFailure = args[i+1]
			case "--env-add":
				k, _, _ := strings.Cut(args[i+1], "=")
				svc.Env = append(withoutEnv(svc.Env, k), args[i+1])
			case "--env-rm":
				svc.Env = withoutEnv(svc.Env, args[i+1])
			case "--label-add":
				k, v, _ := strings.Cut(args[i+1], "=")
				svc.Labels[k] = v
				i++
				continue
			case "--label-rm":
				delete(svc.Labels, args[i+1])
				i++
				continue
			}
			labelsOnly = false
		}
		svc.Ports = updatePorts(svc.Ports, portsAdded, portsRemoved)
		if dep := svc.Labels[domain.LabelDeployment]; dep != "" {
			svc.DeploymentID = dep
		}
		if !labelsOnly {
			f.settle(svc, "completed")
		}
		return okRes
	case "rollback":
		svc, ok := f.Services[last]
		if !ok || svc.Previous == nil {
			return Fail("does not have a previous spec")
		}
		f.Revert(svc)
		svc.UpdateState, svc.UpdateMsg, svc.StartedAt = "rollback_completed", "rollback completed", f.Stamp()
		return okRes
	case "rm":
		delete(f.Services, last)
		return okRes
	case "ls":
		names := make([]string, 0, len(f.Services))
		label, value, filtered := strings.Cut(strings.TrimPrefix(ArgAfter(args, "--filter"), "label="), "=")
		for n, svc := range f.Services {
			if !filtered || svc.Labels[label] == value {
				names = append(names, n)
			}
		}
		return Out(strings.Join(names, "\n"))
	case "ps":
		svc, ok := f.Services[args[2]]
		if !ok {
			return Fail("no such service: " + args[2])
		}
		if ArgAfter(args, "--format") == "{{.ID}}" && ArgAfter(args, "--filter") == "" {
			var ids []string
			for i := range svc.Ended {
				ids = append(ids, "ended-"+strconv.Itoa(i)+"-"+args[2])
			}
			return Out(strings.Join(ids, "\n"))
		}
		if ArgAfter(args, "--format") == "{{.ID}}" {
			if svc.Tasks == "" {
				return okRes
			}
			return Out("task-" + args[2])
		}
		return Out(svc.Tasks)
	case "inspect":
		if len(args) < 4 {
			return okRes
		}
		format := args[3]
		if strings.Contains(format, "EndpointSpec") { // PublishedPorts
			var b strings.Builder
			for _, n := range args[4:] {
				svc, ok := f.Services[n]
				if !ok {
					return Fail("no such service: " + n)
				}
				var ports []string
				for _, p := range svc.Ports {
					published, rest, _ := strings.Cut(p, ":")
					f := strings.Split(rest, "/")
					ports = append(ports, `{"Protocol":"`+f[1]+`","TargetPort":`+f[0]+`,"PublishedPort":`+published+`,"PublishMode":"`+f[2]+`"}`)
				}
				if !strings.Contains(format, "{{.Spec.Name}}") {
					return Out(`{"Ports":[` + strings.Join(ports, ",") + "]}\n") // livePorts
				}
				b.WriteString(`{"Ports":[` + strings.Join(ports, ",") + "]}\t" + n + "\t" + svc.Labels[domain.LabelEnvironment] + "\t" + svc.Labels[domain.LabelAppName] + "\n")
			}
			return Out(b.String())
		}
		if strings.Contains(format, "{{.Spec.Name}}") { // LabelledServices
			var b, gone strings.Builder
			for _, n := range args[4:] {
				svc, ok := f.Services[n]
				if !ok {
					gone.WriteString("no such service: " + n + "\n")
					continue
				}
				labels := map[string]string{}
				maps.Copy(labels, svc.Labels)
				if svc.DeploymentID != "" {
					labels[domain.LabelDeployment] = svc.DeploymentID // docker has it in one place
				}
				raw, _ := json.Marshal(labels)
				b.WriteString(n + "\t" + string(raw) + "\n")
			}
			if gone.Len() > 0 {
				return swarm.CmdResult{ExitCode: 1, Stdout: b.String(), Stderr: gone.String()}
			}
			return Out(b.String())
		}
		svc, ok := f.Services[last]
		if !ok {
			return Fail("Error: no such service: " + last)
		}
		switch {
		case strings.HasPrefix(format, "{{json .UpdatedAt}}"): // Crashes
			status := "null"
			if started, err := time.Parse(time.RFC3339Nano, svc.StartedAt); err == nil && !svc.CompletedAt.IsZero() {
				status = asJSON(map[string]any{"State": svc.UpdateState, "StartedAt": started, "CompletedAt": svc.CompletedAt})
			}
			return Out(asJSON(svc.UpdatedAt) + "|" + status)
		case format == "{{.ID}}":
			return Out("id-" + last)
		case strings.Contains(format, domain.LabelSpecHash): // KeepRunning
			return Out(svc.Image + "|" + svc.UpdateState + "|" + svc.DeploymentID + "|" +
				svc.Labels[domain.LabelTaskDeployment] + "|" + svc.Labels[domain.LabelSpecHash])
		case strings.Contains(format, "index .Spec.TaskTemplate.ContainerSpec.Labels"): // what nodes-control kept the tasks of
			return Out(svc.DeploymentID + "|" + svc.TaskDep)
		case strings.HasPrefix(format, "{{index .Spec.Labels"): // the deployment its tasks were kept for
			return Out(svc.DeploymentID + "|" + svc.Labels[domain.LabelTaskDeployment])
		case strings.Contains(format, "ContainerSpec.Image"):
			return Out(svc.Image + "|" + svc.UpdateState + "|" + svc.UpdateMsg + "|" + svc.DeploymentID)
		case strings.HasPrefix(format, "{{if .UpdateStatus}}"):
			return Out(svc.UpdateState + "|" + svc.StartedAt + "|" + svc.UpdateMsg)
		case strings.HasPrefix(format, "{{if .PreviousSpec}}"):
			if svc.Previous == nil {
				return okRes
			}
			return Out(svc.Previous.DeploymentID)
		case strings.Contains(format, "Replicated"):
			return Out(strconv.Itoa(svc.Replicas))
		case strings.Contains(format, "ContainerSpec.Env"):
			return Out(strings.Join(svc.Env, "\n"))
		case strings.Contains(format, "not .ReadOnly"):
			var written []string
			for _, m := range svc.Mounts {
				if _, target, _ := strings.Cut(m, "|"); !slices.Contains(svc.ReadOnly, target) {
					written = append(written, target)
				}
			}
			return Out(strings.Join(written, "\n"))
		case strings.Contains(format, "ContainerSpec.Mounts"):
			return Out(strings.Join(svc.Mounts, "\n"))
		case strings.Contains(format, "{{range .Aliases}}"):
			return Out(strings.Join(svc.Aliases, "\n"))
		case strings.Contains(format, "TaskTemplate.Networks"):
			return Out(strings.Join(svc.Networks, "\n"))
		}
		return okRes
	}
	return okRes
}

func asJSON(v any) string {
	raw, _ := json.Marshal(v)
	return string(raw)
}

// endedTasks is <node>|<deployment>|<status> of the tasks that args name.
func (f *Docker) endedTasks(args []string) string {
	var out strings.Builder
	for _, arg := range args {
		rest, ok := strings.CutPrefix(arg, "ended-")
		if !ok {
			continue
		}
		index, service, _ := strings.Cut(rest, "-")
		i, _ := strconv.Atoi(index)
		t := f.Services[service].Ended[i]
		out.WriteString(t.Node + "|" + t.Deployment + "|" + asJSON(map[string]any{
			"Timestamp": t.At, "State": t.State, "Err": t.Err, "ContainerStatus": map[string]int{"ExitCode": t.ExitCode},
		}) + "\n")
	}
	return out.String()
}

// Stamp is the next StartedAt, as docker prints it. The caller holds Mu.
func (f *Docker) Stamp() string {
	f.updates++
	return time.Now().UTC().Add(time.Duration(f.updates) * time.Second).Format("2006-01-02 15:04:05.999999999 -0700 MST")
}

// settle writes the status swarm gives the update just made, and lets the tasks follow it.
func (f *Docker) settle(svc *Service, state string) {
	msg := ""
	if f.Outcome != nil {
		state, msg = f.Outcome(svc.Image)
	}
	svc.UpdateState, svc.UpdateMsg, svc.StartedAt = state, msg, f.Stamp()
	switch state {
	case "":
		svc.StartedAt = ""
	case "updating":
		if f.Healthy != nil && f.Healthy(svc.Image) {
			svc.TaskDep = svc.DeploymentID
		}
	case "completed":
		svc.TaskDep = svc.DeploymentID
	case "rollback_completed":
		if svc.OnFailure == "continue" {
			svc.UpdateState = "completed" // swarm goes on with the new spec
			return
		}
		f.Revert(svc)
		svc.UpdateState = state
	}
}

// End gives the verdict on the update of a service that is still "updating": "completed" or
// "rollback_completed".
func (f *Docker) End(service, state, message string) {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	svc := f.Services[service]
	if state == "rollback_completed" {
		f.Revert(svc)
	}
	svc.UpdateState, svc.UpdateMsg, svc.TaskDep = state, message, svc.DeploymentID
}

// Revert is swarm putting the previous spec back.
func (f *Docker) Revert(svc *Service) {
	p := svc.Previous
	svc.Image, svc.DeploymentID, svc.Labels, svc.Env, svc.Ports, svc.TaskDep, svc.Previous = p.Image, p.DeploymentID, p.Labels, p.Env, p.Ports, p.DeploymentID, nil
}

// withoutEnv is a copy of env without key.
func withoutEnv(env []string, key string) []string {
	return slices.DeleteFunc(slices.Clone(env), func(kv string) bool { return strings.HasPrefix(kv, key+"=") })
}

// Put adds a service that runs already, with the defaults a create gives it.
func (f *Docker) Put(name string, svc *Service) {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	if svc.Labels == nil {
		svc.Labels = map[string]string{}
	}
	if svc.Networks == nil {
		svc.Networks = []string{"qits-net"}
	}
	if svc.TaskDep == "" {
		svc.TaskDep = svc.DeploymentID
	}
	f.Services[name] = svc
}

// Service is the service of that name, or nil.
func (f *Docker) Service(name string) *Service {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	return f.Services[name]
}

// SetScript puts fn before the default answers; nil takes it away.
func (f *Docker) SetScript(fn func(args []string) (swarm.CmdResult, bool)) {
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
		if len(c) < len(prefix) {
			continue
		}
		match := true
		for i, p := range prefix {
			if c[i] != p {
				match = false
				break
			}
		}
		if match {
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
