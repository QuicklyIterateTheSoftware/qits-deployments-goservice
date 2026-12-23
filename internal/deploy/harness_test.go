package deploy

// The scenario harness: one migrated database per package (pgtest), a scripted
// docker CLI behind swarm.Runner, httptest servers behind every peer client, and
// a recording qits-events endpoint behind a real eventstream bus. Each test gets
// truncated tables, so tests are independent but must not run in parallel.

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/bus"
	"qits.wohlben.eu/qits-deployments-goservice/internal/certs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/dbdrops"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/egress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/hostclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/settings"
	"qits.wohlben.eu/qits-deployments-goservice/internal/splitcheck"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/internal/topology"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-eventstream-golib"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/httpx"
	"qits.wohlben.eu/qits-integrations-golib/ids"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

const specPath = ".config/qits/deployments.yml"

var discardLog = slog.New(slog.NewTextHandler(io.Discard, nil))

// ---------------------------------------------------------------- database

func openPool(t *testing.T) *db.Pool {
	t.Helper()
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := db.Migrate(ctx, pool, migrations.FS, db.MigrateOptions{}); err != nil {
		t.Fatal(err)
	}
	truncateAll(t, pool)
	return pool
}

// truncateAll empties every application table, so a test sees only what it seeds.
func truncateAll(t *testing.T, pool *db.Pool) {
	t.Helper()
	ctx := context.Background()
	rows, err := pool.Query(ctx, `SELECT tablename FROM pg_tables WHERE schemaname = current_schema() AND tablename LIKE 'pd\_%'`)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		names = append(names, `"`+n+`"`)
	}
	rows.Close()
	if len(names) == 0 {
		return
	}
	if _, err := pool.Exec(ctx, "TRUNCATE "+strings.Join(names, ", ")+" CASCADE"); err != nil {
		t.Fatal(err)
	}
}

// ---------------------------------------------------------------- docker

type fakeSvc struct {
	Image        string
	DeploymentID string
	UpdateState  string
	UpdateMsg    string
	StartedAt    string // UpdateStatus.StartedAt, as docker prints it
	Tasks        string // `docker service ps` output; "" means no task lines
	// TaskDep is the deployment label on the running tasks. It follows DeploymentID only once an
	// update completed: until then a start-first predecessor's task is the one that runs.
	TaskDep   string
	Previous  *fakeSvc // the spec before the last update
	OnFailure string   // --update-failure-action of the last update
	Replicas  int
	Labels    map[string]string
	Env       []string
	Networks  []string
	Aliases   []string // network aliases the create declared
	Mounts    []string // <source>|<target>, as set by a test: a create does not fill it
	Ports     []string // published ports, <published>:<target>/<protocol>/<mode>, sorted
}

// fakePort is a --publish, --publish-add or --publish-rm as docker's CLI reads it: ingress unless
// host is stated, also in the short form <target>/<protocol>.
func fakePort(arg string) (published, rest string) {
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
		if !slices.ContainsFunc(rm, func(r string) bool { _, gone := fakePort(r); return gone == rest }) {
			out = append(out, p)
		}
	}
	for _, a := range add {
		published, rest := fakePort(a)
		if p := published + ":" + rest; !slices.Contains(had, p) {
			out = append(out, p)
		}
	}
	slices.Sort(out)
	return out
}

// fakeDocker is a scripted docker CLI. Services created or updated through it
// are kept in memory, so later inspections see what the deployer wrote.
type fakeDocker struct {
	mu       sync.Mutex
	calls    [][]string
	services map[string]*fakeSvc
	digests  map[string]string // image ref -> RepoDigest line
	self     string            // this deployer's own service name; "" is a docker that does not say
	// outcome is the UpdateStatus an update to image ends in; nil completes every update.
	// "updating" and "" never reach a verdict.
	outcome func(image string) (state, message string)
	updates int // stamps StartedAt, one second apart
	// script, when it returns true, answers a call before the defaults do.
	script func(args []string) (swarm.CmdResult, bool)
}

func newFakeDocker() *fakeDocker {
	return &fakeDocker{services: map[string]*fakeSvc{}, digests: map[string]string{}, self: "dev-qits-deployments-goservice"}
}

func (f *fakeDocker) Run(_ context.Context, _ []string, _ string, _ string, args ...string) (swarm.CmdResult, error) {
	f.mu.Lock()
	f.calls = append(f.calls, append([]string(nil), args...))
	script := f.script
	f.mu.Unlock()
	if script != nil {
		if res, ok := script(args); ok {
			return res, nil
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.answer(args), nil
}

type swarmRes = swarm.CmdResult

var okRes = swarm.CmdResult{}

func failRes(msg string) swarm.CmdResult { return swarm.CmdResult{ExitCode: 1, Stderr: msg} }

func outRes(s string) swarm.CmdResult { return swarm.CmdResult{Stdout: s} }

func (f *fakeDocker) answer(args []string) swarm.CmdResult {
	if len(args) == 0 {
		return okRes
	}
	last := args[len(args)-1]
	switch args[0] {
	case "pull":
		return okRes
	case "inspect":
		if argAfter(args, "--type") == "task" {
			svc, ok := f.services[strings.TrimPrefix(last, "task-")]
			if !ok {
				return failRes("no such task: " + last)
			}
			state := strings.ToLower(strings.Split(svc.Tasks+" ", " ")[0])
			return outRes(state + "|" + svc.TaskDep)
		}
		// SelfServiceName
		if f.self != "" {
			return outRes(f.self + "\n")
		}
		return failRes("no such object")
	case "image":
		if len(args) > 3 && strings.Contains(args[3], ".RootFS.Layers") {
			// The content key reads layers and config, not the manifest digest: a ref is known by
			// the digest its tag resolves to, or by being that digest itself.
			for ref, d := range f.digests {
				if ref == last || d == last {
					return outRes(`["sha256:` + d + `"]|{"Cmd":["run"]}|linux|amd64|` + "\n")
				}
			}
			return failRes("no such image")
		}
		if d, ok := f.digests[last]; ok {
			return outRes(d + "\n")
		}
		return failRes("no such image")
	case "network":
		return outRes(last + "\n")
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
		svc := &fakeSvc{Image: last, Tasks: "Running 2 seconds ago", Replicas: 1, Labels: map[string]string{}, Networks: []string{"qits-net"}}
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
		if f.outcome != nil {
			if state, _ := f.outcome(last); state == "updating" || state == "" {
				svc.Tasks = "Starting 1 second ago"
			}
		}
		f.services[name] = svc
		return okRes
	case "update":
		svc, ok := f.services[last]
		if !ok {
			return failRes("service " + last + " not found")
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
		svc, ok := f.services[last]
		if !ok || svc.Previous == nil {
			return failRes("does not have a previous spec")
		}
		f.revert(svc)
		svc.UpdateState, svc.UpdateMsg, svc.StartedAt = "rollback_completed", "rollback completed", f.stamp()
		return okRes
	case "rm":
		delete(f.services, last)
		return okRes
	case "ls":
		names := make([]string, 0, len(f.services))
		label, value, filtered := strings.Cut(strings.TrimPrefix(argAfter(args, "--filter"), "label="), "=")
		for n, svc := range f.services {
			if !filtered || svc.Labels[label] == value {
				names = append(names, n)
			}
		}
		return outRes(strings.Join(names, "\n"))
	case "ps":
		svc, ok := f.services[args[2]]
		if !ok {
			return failRes("no such service: " + args[2])
		}
		if argAfter(args, "--format") == "{{.ID}}" {
			if svc.Tasks == "" {
				return okRes
			}
			return outRes("task-" + args[2])
		}
		return outRes(svc.Tasks)
	case "inspect":
		if len(args) < 4 {
			return okRes
		}
		format := args[3]
		if strings.Contains(format, "EndpointSpec") { // PublishedPorts
			var b strings.Builder
			for _, n := range args[4:] {
				svc, ok := f.services[n]
				if !ok {
					return failRes("no such service: " + n)
				}
				var ports []string
				for _, p := range svc.Ports {
					published, rest, _ := strings.Cut(p, ":")
					f := strings.Split(rest, "/")
					ports = append(ports, `{"Protocol":"`+f[1]+`","TargetPort":`+f[0]+`,"PublishedPort":`+published+`,"PublishMode":"`+f[2]+`"}`)
				}
				if !strings.Contains(format, "{{.Spec.Name}}") {
					return outRes(`{"Ports":[` + strings.Join(ports, ",") + "]}\n") // livePorts
				}
				b.WriteString(`{"Ports":[` + strings.Join(ports, ",") + "]}\t" + n + "\t" + svc.Labels[domain.LabelEnvironment] + "\t" + svc.Labels[domain.LabelAppName] + "\n")
			}
			return outRes(b.String())
		}
		if strings.Contains(format, "{{.Spec.Name}}") { // LabelledServices
			var b, gone strings.Builder
			for _, n := range args[4:] {
				svc, ok := f.services[n]
				if !ok {
					gone.WriteString("no such service: " + n + "\n")
					continue
				}
				raw, _ := json.Marshal(svc.Labels)
				b.WriteString(n + "\t" + string(raw) + "\n")
			}
			if gone.Len() > 0 {
				return swarm.CmdResult{ExitCode: 1, Stdout: b.String(), Stderr: gone.String()}
			}
			return outRes(b.String())
		}
		svc, ok := f.services[last]
		if !ok {
			return failRes("Error: no such service: " + last)
		}
		switch {
		case format == "{{.ID}}":
			return outRes("id-" + last)
		case strings.Contains(format, domain.LabelSpecHash): // KeepRunning
			return outRes(svc.Image + "|" + svc.UpdateState + "|" + svc.DeploymentID + "|" +
				svc.Labels[domain.LabelTaskDeployment] + "|" + svc.Labels[domain.LabelSpecHash])
		case strings.HasPrefix(format, "{{index .Spec.Labels"): // the deployment its tasks were kept for
			return outRes(svc.DeploymentID + "|" + svc.Labels[domain.LabelTaskDeployment])
		case strings.Contains(format, "ContainerSpec.Image"):
			return outRes(svc.Image + "|" + svc.UpdateState + "|" + svc.UpdateMsg + "|" + svc.DeploymentID)
		case strings.HasPrefix(format, "{{if .UpdateStatus}}"):
			return outRes(svc.UpdateState + "|" + svc.StartedAt + "|" + svc.UpdateMsg)
		case strings.HasPrefix(format, "{{if .PreviousSpec}}"):
			if svc.Previous == nil {
				return okRes
			}
			return outRes(svc.Previous.DeploymentID)
		case strings.Contains(format, "Replicated"):
			return outRes(strconv.Itoa(svc.Replicas))
		case strings.Contains(format, "ContainerSpec.Env"):
			return outRes(strings.Join(svc.Env, "\n"))
		case strings.Contains(format, "ContainerSpec.Mounts"):
			return outRes(strings.Join(svc.Mounts, "\n"))
		case strings.Contains(format, "{{range .Aliases}}"):
			return outRes(strings.Join(svc.Aliases, "\n"))
		case strings.Contains(format, "TaskTemplate.Networks"):
			return outRes(strings.Join(svc.Networks, "\n"))
		}
		return okRes
	}
	return okRes
}

func (f *fakeDocker) stamp() string {
	f.updates++
	return time.Now().UTC().Add(time.Duration(f.updates) * time.Second).Format("2006-01-02 15:04:05.999999999 -0700 MST")
}

// settle writes the status swarm gives the update just made, and lets the tasks follow it.
func (f *fakeDocker) settle(svc *fakeSvc, state string) {
	msg := ""
	if f.outcome != nil {
		state, msg = f.outcome(svc.Image)
	}
	svc.UpdateState, svc.UpdateMsg, svc.StartedAt = state, msg, f.stamp()
	switch state {
	case "":
		svc.StartedAt = ""
	case "completed":
		svc.TaskDep = svc.DeploymentID
	case "rollback_completed":
		if svc.OnFailure == "continue" {
			svc.UpdateState = "completed" // swarm goes on with the new spec
			return
		}
		f.revert(svc)
		svc.UpdateState = state
	}
}

// revert is swarm putting the previous spec back.
func (f *fakeDocker) revert(svc *fakeSvc) {
	p := svc.Previous
	svc.Image, svc.DeploymentID, svc.Labels, svc.Env, svc.Ports, svc.TaskDep, svc.Previous = p.Image, p.DeploymentID, p.Labels, p.Env, p.Ports, p.DeploymentID, nil
}

// withoutEnv is a copy of env without key.
func withoutEnv(env []string, key string) []string {
	return slices.DeleteFunc(slices.Clone(env), func(kv string) bool { return strings.HasPrefix(kv, key+"=") })
}

func (f *fakeDocker) put(name string, svc *fakeSvc) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if svc.Labels == nil {
		svc.Labels = map[string]string{}
	}
	if svc.Networks == nil {
		svc.Networks = []string{"qits-net"}
	}
	if svc.TaskDep == "" {
		svc.TaskDep = svc.DeploymentID
	}
	f.services[name] = svc
}

func (f *fakeDocker) svc(name string) *fakeSvc {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.services[name]
}

func (f *fakeDocker) setScript(fn func(args []string) (swarm.CmdResult, bool)) {
	f.mu.Lock()
	f.script = fn
	f.mu.Unlock()
}

// callsLike returns the recorded calls whose argv starts with prefix.
func (f *fakeDocker) callsLike(prefix ...string) [][]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out [][]string
	for _, c := range f.calls {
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

func (f *fakeDocker) resetCalls() {
	f.mu.Lock()
	f.calls = nil
	f.mu.Unlock()
}

func argAfter(argv []string, flag string) string {
	for i := 0; i < len(argv)-1; i++ {
		if argv[i] == flag {
			return argv[i+1]
		}
	}
	return ""
}

func argsAfter(argv []string, flag string) []string {
	var out []string
	for i := 0; i < len(argv)-1; i++ {
		if argv[i] == flag {
			out = append(out, argv[i+1])
		}
	}
	return out
}

// ---------------------------------------------------------------- peers

type staticTokens struct{}

func (staticTokens) Token(context.Context) (string, error) { return "test-token", nil }

type blobAnswer struct {
	status int
	body   string
	sha    string
}

// fakeGitHost serves /git/<address>/blob/<rev>/<path> from a table keyed by rev|path.
type fakeGitHost struct {
	*httptest.Server
	mu        sync.Mutex
	blobs     map[string]blobAnswer
	addresses []string
	hits      map[string]int
}

func newFakeGitHost(t *testing.T) *fakeGitHost {
	g := &fakeGitHost{blobs: map[string]blobAnswer{}, hits: map[string]int{}}
	g.Server = httptest.NewServer(http.HandlerFunc(g.serve))
	t.Cleanup(g.Close)
	return g
}

func (g *fakeGitHost) serve(w http.ResponseWriter, r *http.Request) {
	esc := r.URL.EscapedPath()
	rest, ok := strings.CutPrefix(esc, "/git/")
	if !ok {
		http.NotFound(w, r)
		return
	}
	addr, tail, ok := strings.Cut(rest, "/blob/")
	if !ok {
		http.NotFound(w, r)
		return
	}
	encRev, path, _ := strings.Cut(tail, "/")
	rev, _ := url.PathUnescape(encRev)
	addrDec, _ := url.PathUnescape(addr)
	key := rev + "|" + path
	g.mu.Lock()
	g.addresses = append(g.addresses, addrDec)
	g.hits[key]++
	ans, found := g.blobs[key]
	g.mu.Unlock()
	if !found {
		http.NotFound(w, r)
		return
	}
	if ans.sha != "" {
		w.Header().Set("Git-Commit-Sha", ans.sha)
	}
	w.WriteHeader(ans.status)
	_, _ = io.WriteString(w, ans.body)
}

// spec serves content as path at refs/tags/<version>.
func (g *fakeGitHost) file(version, path, content, sha string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.blobs["refs/tags/"+version+"|"+path] = blobAnswer{status: 200, body: content, sha: sha}
}

func (g *fakeGitHost) answer(version, path string, status int, body string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.blobs["refs/tags/"+version+"|"+path] = blobAnswer{status: status, body: body}
}

func (g *fakeGitHost) forget(version, path string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.blobs, "refs/tags/"+version+"|"+path)
}

func (g *fakeGitHost) hitCount(version, path string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.hits["refs/tags/"+version+"|"+path]
}

func (g *fakeGitHost) seenAddresses() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.addresses...)
}

type peerCall struct {
	Method string
	Path   string
	Body   string
}

// peerServer is an httptest server whose handler a test swaps in; it records every call.
type peerServer struct {
	*httptest.Server
	mu      sync.Mutex
	handler http.HandlerFunc
	calls   []peerCall
}

func newPeerServer(t *testing.T) *peerServer {
	p := &peerServer{}
	p.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		p.mu.Lock()
		p.calls = append(p.calls, peerCall{Method: r.Method, Path: r.URL.Path, Body: string(body)})
		h := p.handler
		p.mu.Unlock()
		if h == nil {
			http.NotFound(w, r)
			return
		}
		r.Body = io.NopCloser(strings.NewReader(string(body)))
		h(w, r)
	}))
	t.Cleanup(p.Close)
	return p
}

func (p *peerServer) handle(h http.HandlerFunc) {
	p.mu.Lock()
	p.handler = h
	p.mu.Unlock()
}

func (p *peerServer) recorded() []peerCall {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]peerCall(nil), p.calls...)
}

func jsonReply(status int, v any) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(v)
	}
}

// ---------------------------------------------------------------- events

type sentEvent struct {
	Name    string
	Payload map[string]any
	Parent  string
	ID      string
}

// eventsRecorder stands in for qits-events: it accepts every PUT and keeps the envelope.
type eventsRecorder struct {
	*httptest.Server
	mu     sync.Mutex
	events []sentEvent
	heard  func(sentEvent) // called with each event before it is answered
}

func newEventsRecorder(t *testing.T) *eventsRecorder {
	rec := &eventsRecorder{}
	rec.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var env struct {
			Name     string  `json:"name"`
			Payload  *string `json:"payload"`
			ParentID *string `json:"parentId"`
		}
		_ = json.NewDecoder(r.Body).Decode(&env)
		ev := sentEvent{Name: env.Name, Payload: map[string]any{}, ID: path.Base(r.URL.Path)}
		if env.Payload != nil {
			_ = json.Unmarshal([]byte(*env.Payload), &ev.Payload)
		}
		if env.ParentID != nil {
			ev.Parent = *env.ParentID
		}
		rec.mu.Lock()
		rec.events = append(rec.events, ev)
		heard := rec.heard
		rec.mu.Unlock()
		if heard != nil {
			heard(ev)
		}
		w.WriteHeader(http.StatusCreated)
	}))
	t.Cleanup(rec.Close)
	return rec
}

func (r *eventsRecorder) all() []sentEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]sentEvent(nil), r.events...)
}

func (r *eventsRecorder) named(name string) []sentEvent {
	var out []sentEvent
	for _, e := range r.all() {
		if e.Name == name {
			out = append(out, e)
		}
	}
	return out
}

func (r *eventsRecorder) names() []string {
	var out []string
	for _, e := range r.all() {
		out = append(out, e.Name)
	}
	return out
}

func (r *eventsRecorder) reset() {
	r.mu.Lock()
	r.events = nil
	r.mu.Unlock()
}

// ---------------------------------------------------------------- postgres admin

type fakePg struct {
	mu    sync.Mutex
	err   error
	calls []string
}

func (p *fakePg) EnsureDatabase(_ context.Context, envName, dbName, roleName, password string, stored *string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, "db:"+dbName+"/"+roleName)
	if p.err != nil {
		return "", p.err
	}
	if stored != nil {
		return *stored, nil
	}
	return password, nil
}

func (p *fakePg) EnsureMonitorRole(_ context.Context, envName, roleName, password string, stored *string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, "monitor:"+roleName)
	if p.err != nil {
		return "", p.err
	}
	return password, nil
}

// ---------------------------------------------------------------- harness

type harness struct {
	t        *testing.T
	ctx      context.Context
	pool     *db.Pool
	q        *store.Queries
	docker   *fakeDocker
	driver   *swarm.Driver
	git      *fakeGitHost
	events   *eventsRecorder
	projects *peerServer
	release  *peerServer
	artifact *peerServer
	certSrv  *peerServer
	pg       *fakePg
	e        *Engine
	env      store.PdEnvironment
}

// newHarness seeds one designated tier "dev" and wires an Engine with every
// collaborator real except the docker CLI and the peer services.
func newHarness(t *testing.T) *harness {
	t.Helper()
	t.Setenv("QITS_EVENTSTREAM_ENABLED", "true")
	t.Setenv(domain.EnvTrustAnchors, "")
	h := &harness{t: t, ctx: context.Background()}
	h.pool = openPool(t)
	h.q = store.New(h.pool)
	shorten(t, &answerPatience, 5*time.Millisecond)
	shorten(t, &answerPause, time.Millisecond)
	shorten(t, &replacementPatience, 5*time.Millisecond)
	h.docker = newFakeDocker()
	cfg := swarm.DefaultConfig()
	cfg.HealthTimeout = time.Millisecond
	cfg.Log = discardLog
	h.driver = swarm.NewDriver(cfg, h.docker)
	h.git = newFakeGitHost(t)
	h.events = newEventsRecorder(t)
	h.projects = newPeerServer(t)
	h.release = newPeerServer(t)
	h.artifact = newPeerServer(t)
	h.certSrv = newPeerServer(t)
	h.pg = &fakePg{}

	evBus, err := eventstream.New(eventstream.Options{
		EventsURL:      h.events.URL,
		Tokens:         staticTokens{},
		DB:             h.pool,
		Publisher:      "qits-deployments-test",
		Logger:         discardLog,
		PublishTimeout: 2 * time.Second,
		Causation:      func(ctx context.Context) string { return httpx.From(ctx).CausationID }, // as main.go
	})
	if err != nil {
		t.Fatal(err)
	}
	gitClient := &peers.GitHostClient{BaseURL: h.git.URL, Tokens: staticTokens{}, Log: discardLog}

	h.e = NewEngine(&Engine{
		Pool:           h.pool,
		Driver:         h.driver,
		Topology:       &topology.Service{Pool: h.pool, Driver: h.driver, Log: discardLog},
		Settings:       &settings.Service{Pool: h.pool},
		HostClaims:     &hostclaims.Checker{Pool: h.pool, Reader: h.driver, Log: discardLog},
		SplitCheck:     &splitcheck.Checker{Driver: h.driver, FlatNetwork: "qits-net", PrivateNetwork: "qits-private", Log: discardLog},
		Resources:      &resources.Provisioner{Pool: h.pool, Pg: h.pg, PlatformDomain: "wohlben.eu", AdminPassword: "admin", Log: discardLog},
		DBDrops:        &dbdrops.Service{Pool: h.pool, Driver: h.driver, Log: discardLog},
		Egress:         &egress.Service{Pool: h.pool, GitHost: gitClient, Log: discardLog},
		PublicClaims:   &publicclaims.Service{Pool: h.pool, GitHost: gitClient, Driver: h.driver, Log: discardLog},
		Endpoints:      &endpoints.Service{Pool: h.pool, GitHost: gitClient, Published: func(ctx context.Context) ([]swarm.PublishedPort, bool) { return h.driver.PublishedPorts(ctx) }, Log: discardLog},
		Certs:          &certs.Manager{Pool: h.pool, Client: &peers.CertificatesClient{PublicCertURL: h.certSrv.URL + "/certificates/api/public-certificate", Tokens: staticTokens{}}, Driver: h.driver, PlatformDomain: "wohlben.eu", Log: discardLog},
		Announcer:      bus.NewAnnouncer(evBus),
		GitHost:        gitClient,
		Artifacts:      &peers.ArtifactsClient{BaseURL: h.artifact.URL, Tokens: staticTokens{}},
		Projects:       &peers.ProjectsClient{BaseURL: h.projects.URL + "/projects/api", Tokens: staticTokens{}},
		Release:        &peers.ReleaseClient{BaseURL: h.release.URL + "/release/api", Tokens: staticTokens{}},
		PlatformDomain: "wohlben.eu",
		Log:            discardLog,
	})
	h.env = h.seedEnv("dev", true)
	h.seedProject("proj-1", "proj-1", false)
	return h
}

// runsAs goes on as a process of the service self, with a driver that has not asked docker yet.
func (h *harness) runsAs(self string) {
	h.docker.self = self
	h.driver = swarm.NewDriver(h.driver.Cfg, h.docker)
	h.e.Driver = h.driver
}

// seedProject records a project as its lifecycle events do.
func (h *harness) seedProject(id, slug string, environments bool) {
	h.t.Helper()
	if _, err := h.q.UpsertProject(h.ctx, store.UpsertProjectParams{
		Slug: slug, ProjectID: id, Present: true, SupportsEnvironments: environments,
		EventID: ids.New().String(), OccurredAt: time.Now().UTC(),
	}); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) seedEnv(name string, designated bool) store.PdEnvironment {
	h.t.Helper()
	env, err := h.q.InsertEnvironment(h.ctx, store.InsertEnvironmentParams{
		ID: ids.New().String(), Name: name, Network: "qits-env-" + name, Designated: designated, CreatedAt: time.Now().UTC(),
	})
	if err != nil {
		h.t.Fatal(err)
	}
	return env
}

// drain runs every queued worker operation, including those queued meanwhile.
func (h *harness) drain() {
	for {
		select {
		case fn := <-h.e.workCh:
			fn(h.ctx)
		default:
			return
		}
	}
}

// spec serves a main deployments.yml at the tag of version.
func (h *harness) spec(version, content string) {
	h.git.file(version, specPath, content, "sha-"+version)
}

type rel struct {
	app, version, repo, project, repoName string // project defaults to the platform's own
	noProject                             bool
	runID, priority, qid                  *string
	hold                                  bool
	causation                             *string
}

func (h *harness) input(r rel) ReleaseInput {
	repo := r.repo
	if repo == "" {
		repo = "repo-" + r.app
	}
	project := r.project
	if project == "" && !r.noProject {
		project = domain.PlatformProject
	}
	return ReleaseInput{
		RunID:                     r.runID,
		Repo:                      peers.RepositoryRef{RepoID: repo, ProjectID: project, RepoName: r.repoName},
		ApplicationName:           r.app,
		Version:                   r.version,
		Priority:                  r.priority,
		DeployHold:                r.hold,
		ReleaseRequestQualifiedID: r.qid,
		CausationID:               r.causation,
		Door:                      DoorManual,
	}
}

// announce sends a release through the manual (HTTP) door and runs the worker.
func (h *harness) announce(r rel) {
	h.t.Helper()
	h.e.Announce(h.ctx, h.input(r))
	h.drain()
}

// busRelease sends a release through the durable bus door and runs the worker.
func (h *harness) busRelease(eventID string, p bus.SoftwareReleasePayload) {
	h.t.Helper()
	if err := h.e.HandleSoftwareRelease(h.ctx, eventID, p); err != nil {
		h.t.Fatalf("HandleSoftwareRelease: %v", err)
	}
	h.drain()
}

func (h *harness) deployments(app string) []store.PdDeployment {
	h.t.Helper()
	rows, err := h.q.ListDeploymentsForPlaceDesc(h.ctx, store.ListDeploymentsForPlaceDescParams{ApplicationName: app, EnvironmentID: &h.env.ID})
	if err != nil {
		h.t.Fatal(err)
	}
	return rows
}

func (h *harness) deployment(id string) store.PdDeployment {
	h.t.Helper()
	d, err := h.q.GetDeploymentByID(h.ctx, id)
	if err != nil {
		h.t.Fatalf("deployment %s: %v", id, err)
	}
	return d
}

func (h *harness) requests(app string) []DeploymentRequestDTO {
	h.t.Helper()
	all, err := h.e.ListRequests(h.ctx, h.env.ID, app, "", "", "", false)
	if err != nil {
		h.t.Fatal(err)
	}
	return all
}

type depSeed struct {
	app, status, version, container, detail string
	env                                     *string
	routes, nav, browserHost, apiDocs       string
	port                                    int32
	noPort                                  bool
	commit, runID                           string
	interrupted                             bool
	noEnv                                   bool
	created                                 time.Time // zero means now
	causation                               string
}

// seedDeployment writes a pd_deployment row directly; rows get increasing seq.
func (h *harness) seedDeployment(s depSeed) store.PdDeployment {
	h.t.Helper()
	env := s.env
	if env == nil && !s.noEnv {
		env = &h.env.ID
	}
	var port *int32
	if !s.noPort {
		p := s.port
		if p == 0 {
			p = 8080
		}
		port = &p
	}
	created := s.created
	if created.IsZero() {
		created = time.Now().UTC()
	}
	row, err := h.q.InsertDeployment(h.ctx, store.InsertDeploymentParams{
		ID: ids.New().String(), ApplicationName: s.app, EnvironmentID: env, Status: s.status,
		Version: strPtrOrNil(s.version), ContainerName: strPtrOrNil(s.container), Detail: strPtrOrNil(s.detail),
		CreatedAt: created, Routes: strPtrOrNil(s.routes), NavigationEntries: strPtrOrNil(s.nav),
		BrowserHost: strPtrOrNil(s.browserHost), ApiDocs: strPtrOrNil(s.apiDocs), UpstreamPort: port,
		CommitSha: strPtrOrNil(s.commit), RunID: strPtrOrNil(s.runID), Interrupted: s.interrupted,
		CausationID: strPtrOrNil(s.causation),
	})
	if err != nil {
		h.t.Fatal(err)
	}
	return row
}

type reqSeed struct {
	app, version, repo, project, repoName, gate, variant, qid string
	env                                                       *string
	hold                                                      bool
	settled                                                   bool
	depID                                                     string
	noProject                                                 bool
	pkg                                                       string
}

func (h *harness) seedRequest(s reqSeed) store.PdDeploymentRequest {
	h.t.Helper()
	env := s.env
	if env == nil {
		env = &h.env.ID
	}
	gate := s.gate
	if gate == "" {
		gate = "MET"
	}
	var settled *time.Time
	if s.settled {
		now := time.Now().UTC()
		settled = &now
	}
	project := s.project
	if project == "" && !s.noProject {
		project = domain.PlatformProject
	}
	row, err := h.q.InsertDeploymentRequest(h.ctx, store.InsertDeploymentRequestParams{
		ID: ids.New().String(), ApplicationName: s.app, Version: s.version, EnvironmentID: env,
		RepoID: strPtrOrNil(s.repo), ProjectID: strPtrOrNil(project), RepoName: strPtrOrNil(s.repoName),
		QualityGate: gate, CreatedAt: time.Now().UTC(), GateSettledAt: settled, DeployHold: s.hold,
		ReleaseRequestQualifiedID: strPtrOrNil(s.qid), Variant: strPtrOrNil(s.variant),
		DeploymentID: strPtrOrNil(s.depID), PackageName: strPtrOrNil(s.pkg),
	})
	if err != nil {
		h.t.Fatal(err)
	}
	return row
}

// ---------------------------------------------------------------- small helpers

func sp(s string) *string { return &s }

func bp(b bool) *bool { return &b }

func ip(i int) *int { return &i }

func mustContain(t *testing.T, got, want string) {
	t.Helper()
	if !strings.Contains(got, want) {
		t.Fatalf("expected %q to contain %q", got, want)
	}
}

func statusOf(t *testing.T, err error) int {
	t.Helper()
	if err == nil {
		t.Fatal("expected an error, got none")
	}
	var he *domain.HTTPError
	if !errors.As(err, &he) {
		t.Fatalf("expected a domain HTTP error, got %T: %v", err, err)
	}
	return he.Status
}

func busPayload(app, version string) bus.SoftwareReleasePayload {
	return bus.SoftwareReleasePayload{RepoID: "repo-" + app, ProjectID: sp(domain.PlatformProject), Version: version, PackageName: "qits/" + app}
}

func shorten(t *testing.T, v *time.Duration, to time.Duration) {
	old := *v
	*v = to
	t.Cleanup(func() { *v = old })
}

func contextWithCancel(h *harness) (context.Context, context.CancelFunc) {
	return context.WithCancel(h.ctx)
}

// waitFor polls cond every couple of milliseconds for up to five seconds.
func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached in time")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// closedPool is a pool whose every call fails at once, for the error arms.
func closedPool(t *testing.T) *db.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.Open(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	pool.Patience, pool.Pause = time.Millisecond, time.Millisecond
	pool.Close()
	return pool
}

func repoRef(id string) peers.RepositoryRef { return peers.RepositoryRef{RepoID: id} }
