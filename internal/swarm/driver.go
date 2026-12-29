package swarm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/topology"
)

// ExecRunner executes real OS processes.
type ExecRunner struct{}

// Run executes name with args, optional env override, and optional stdin.
func (ExecRunner) Run(ctx context.Context, env []string, stdin string, name string, args ...string) (CmdResult, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	if len(env) > 0 {
		cmd.Env = env
	}
	if stdin != "" {
		cmd.Stdin = strings.NewReader(stdin)
	}
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	err := cmd.Run()
	exitCode := 0
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			exitCode = exitErr.ExitCode()
			err = nil
		}
	}
	return CmdResult{
		ExitCode: exitCode,
		Stdout:   outBuf.String(),
		Stderr:   errBuf.String(),
	}, err
}

// Config configures the Swarm Driver.
type Config struct {
	Binary               string
	RegistryAuth         bool
	PlatformDomain       string
	FlatNetwork          string
	PrivateNetwork       string
	PrivateNetworkSubnet string
	ResolverApplications []string
	ResolvConfPath       string
	HealthInterval       time.Duration
	HealthRetries        int
	HealthStartPeriod    time.Duration
	UpdateMonitor        time.Duration
	HealthTimeout        time.Duration
	PostgresAdminPass    string
	Credentials          CredentialFile
	Log                  *slog.Logger
}

// DefaultConfig fills standard Swarm driver defaults matching microprofile-config.properties.
func DefaultConfig() Config {
	return Config{
		Binary:               "docker",
		FlatNetwork:          "qits-net",
		PrivateNetwork:       "qits-private",
		PrivateNetworkSubnet: "10.231.0.0/20",
		ResolverApplications: []string{"qits-dns"},
		ResolvConfPath:       "/etc/resolv.conf",
		HealthInterval:       3 * time.Second,
		HealthRetries:        3,
		HealthStartPeriod:    60 * time.Second,
		// Docker counts it from when the new task is healthy; one that never gets
		// there is rolled back by its health check, whatever is set here. The next
		// deployment waits for it, so it is short (qits-5570).
		UpdateMonitor: 30 * time.Second,
		HealthTimeout: 180 * time.Second,
		Credentials:   CredentialFile{Dir: DefaultCredentialDir},
	}
}

// Driver implements Docker Swarm orchestration matching SwarmDeploymentDriver.
type Driver struct {
	Cfg    Config
	Runner Runner
	// Nodes is the second home that services may have (home.go), nil for none. UseNodes sets it.
	Nodes *NodesHome

	mu                sync.Mutex
	cachedUpstreams   []string
	cachedForVIP      string
	cachedUpstreamsAt time.Time

	issuedMu sync.Mutex
	issued   map[string]issuedUpdate

	selfMu    sync.Mutex
	selfKnown bool
	self      string
}

// NewDriver constructs a Driver with defaults applied.
func NewDriver(cfg Config, runner Runner) *Driver {
	def := DefaultConfig()
	if cfg.Binary == "" {
		cfg.Binary = def.Binary
	}
	if cfg.FlatNetwork == "" {
		cfg.FlatNetwork = def.FlatNetwork
	}
	if cfg.PrivateNetwork == "" {
		cfg.PrivateNetwork = def.PrivateNetwork
	}
	if cfg.PrivateNetworkSubnet == "" {
		cfg.PrivateNetworkSubnet = def.PrivateNetworkSubnet
	}
	if len(cfg.ResolverApplications) == 0 {
		cfg.ResolverApplications = def.ResolverApplications
	}
	if cfg.ResolvConfPath == "" {
		cfg.ResolvConfPath = def.ResolvConfPath
	}
	if cfg.HealthInterval <= 0 {
		cfg.HealthInterval = def.HealthInterval
	}
	if cfg.HealthRetries <= 0 {
		cfg.HealthRetries = def.HealthRetries
	}
	if cfg.HealthStartPeriod <= 0 {
		cfg.HealthStartPeriod = def.HealthStartPeriod
	}
	if cfg.UpdateMonitor <= 0 {
		cfg.UpdateMonitor = def.UpdateMonitor
	}
	if cfg.HealthTimeout <= 0 {
		cfg.HealthTimeout = def.HealthTimeout
	}
	if runner == nil {
		runner = ExecRunner{}
	}
	return &Driver{Cfg: cfg, Runner: runner}
}

func (d *Driver) log() *slog.Logger {
	if d.Cfg.Log != nil {
		return d.Cfg.Log
	}
	return slog.Default()
}

func (d *Driver) docker(ctx context.Context, args ...string) (CmdResult, error) {
	return d.Runner.Run(ctx, d.Cfg.Credentials.ChildEnv(), "", d.Cfg.Binary, args...)
}

func (d *Driver) dockerStdin(ctx context.Context, stdin string, args ...string) (CmdResult, error) {
	return d.Runner.Run(ctx, d.Cfg.Credentials.ChildEnv(), stdin, d.Cfg.Binary, args...)
}

// Pull pulls imageRef and classifies auth refusal, local store error, or image missing.
func (d *Driver) Pull(ctx context.Context, imageRef string) PullResult {
	res, err := d.docker(ctx, "pull", imageRef)
	if err != nil {
		return PullResult{Status: PullError, Detail: err.Error(), Unreached: true}
	}
	if res.ExitCode == 0 {
		return PullResult{Status: PullOK}
	}
	return ClassifyPullFailure(res.Combined())
}

// noAnswer is what docker prints when it, or the registry, could not be asked.
var noAnswer = []string{
	"cannot connect to the docker daemon", "connection refused", "connection reset", "no route to host",
	"no such host", "server misbehaving", "name resolution", "timeout", "timed out", "deadline exceeded",
	"eof", "bad gateway", "service unavailable",
}

// ClassifyPullFailure maps docker pull error output to PullStatus matching SwarmDeploymentDriver.
func ClassifyPullFailure(output string) PullResult {
	lower := strings.ToLower(output)
	detail := pullError(output)
	authMarkers := []string{
		"pull access denied",
		"docker login",
		"authorization failed",
		"no basic auth credentials",
		"unauthorized",
		"authentication required",
	}
	for _, m := range authMarkers {
		if strings.Contains(lower, m) {
			return PullResult{Status: PullAuthRefused, Detail: detail}
		}
	}
	localStoreMarkers := []string{
		"failed to register layer",
		"failed to extract layer",
		"failed to cleanup",
		"snapshot",
	}
	for _, m := range localStoreMarkers {
		if strings.Contains(lower, m) {
			return PullResult{Status: PullError, Detail: detail}
		}
	}
	missingMarkers := []string{
		"manifest unknown",
		"not found",
		"name unknown",
		"repository does not exist",
	}
	for _, m := range missingMarkers {
		if strings.Contains(lower, m) {
			return PullResult{Status: PullImageMissing, Detail: detail}
		}
	}
	return PullResult{Status: PullError, Detail: detail, Unreached: slices.ContainsFunc(noAnswer, func(m string) bool { return strings.Contains(lower, m) })}
}

// pullProgress is a line of docker pull's progress: a layer's state, or the summary at the end.
var pullProgress = regexp.MustCompile(`^(?:\S+: (?:Pulling from .*|Pulling fs layer|Waiting|Downloading.*|Verifying Checksum` +
	`|Download complete|Extracting.*|Pull complete|Already exists|Retrying in .*)|Digest: .*|Status: .*)$`)

// pullError is what a failed docker pull printed, error first: a row's detail is read by its first
// line, and "<tag>: Pulling from qits/<app>" says nothing (qits-3261). The lines that are not
// progress, else the last line, then the whole output for the record.
func pullError(output string) string {
	whole := strings.TrimSpace(output)
	if whole == "" {
		return "docker pull failed and printed nothing"
	}
	var failures []string
	last := ""
	for _, line := range strings.FieldsFunc(whole, func(r rune) bool { return r == '\n' || r == '\r' }) {
		if line = strings.TrimSpace(line); line == "" {
			continue
		}
		last = line
		if !pullProgress.MatchString(line) {
			failures = append(failures, line)
		}
	}
	if len(failures) == 0 {
		failures = []string{last}
	}
	first := strings.Join(failures, "\n")
	if first == whole {
		return first
	}
	return first + "\n--- docker pull output ---\n" + whole
}

// LocalDigest returns the local RepoDigest matching imageRef's repository, or "" if unavailable.
func (d *Driver) LocalDigest(ctx context.Context, imageRef string) string {
	res, err := d.docker(ctx, "image", "inspect", "--format", "{{range .RepoDigests}}{{println .}}{{end}}", imageRef)
	if err != nil || res.ExitCode != 0 {
		return ""
	}
	prefix := repositoryOf(imageRef) + "@sha256:"
	for _, line := range strings.Split(res.Stdout, "\n") {
		l := strings.TrimSpace(line)
		if strings.HasPrefix(l, prefix) {
			return l
		}
	}
	return ""
}

// Test seams: where the container's hostname is read, and the pause between network removals.
var (
	hostnamePath            = "/etc/hostname"
	networkRemoveRetryDelay = time.Second
)

// SelfServiceName returns this container's own Swarm service name via /etc/hostname + docker inspect,
// "" when docker says that it belongs to no service. An error means that it cannot be told. A
// container never changes its service, so docker's first answer is kept.
func (d *Driver) SelfServiceName(ctx context.Context) (string, error) {
	d.selfMu.Lock()
	known, own := d.selfKnown, d.self
	d.selfMu.Unlock()
	if known {
		return own, nil
	}
	const unknown = "docker did not say which service this deployer runs as"
	raw, err := os.ReadFile(hostnamePath)
	if err != nil {
		return "", fmt.Errorf("%s: %w", unknown, err)
	}
	host := strings.TrimSpace(string(raw))
	if host == "" {
		return "", errors.New(unknown + ": " + hostnamePath + " is empty")
	}
	res, err := d.docker(ctx, "inspect", "--format", `{{index .Config.Labels "com.docker.swarm.service.name"}}`, host)
	if err != nil {
		return "", fmt.Errorf("%s: %w", unknown, err)
	}
	if res.ExitCode != 0 {
		return "", errors.New(unknown + ": " + res.Combined())
	}
	if own = strings.TrimSpace(res.Stdout); own == "<no value>" {
		own = ""
	}
	d.selfMu.Lock()
	d.selfKnown, d.self = true, own
	d.selfMu.Unlock()
	return own, nil
}

// IsSelf reports whether name, or its seed twin, is the service this process runs as. An error
// means that it cannot be told, which is not a no: nothing may stop or remove the service then.
func (d *Driver) IsSelf(ctx context.Context, name string) (bool, error) {
	own, err := d.SelfServiceName(ctx)
	return err == nil && own != "" && (own == name || own == "qits_"+name), err
}

// OwnServiceIn names this process's own service when it belongs to the environment, else "". An
// error means that it cannot be told.
func (d *Driver) OwnServiceIn(ctx context.Context, environmentID string) (string, error) {
	own, err := d.SelfServiceName(ctx)
	if err != nil || own == "" {
		return "", err
	}
	res, err := d.docker(ctx, "service", "inspect", "--format", "{{index .Spec.Labels "+strconv.Quote(domain.LabelEnvironment)+"}}", own)
	if err != nil {
		return "", fmt.Errorf("docker did not say which environment %s belongs to: %w", own, err)
	}
	if res.ExitCode != 0 {
		return "", fmt.Errorf("docker did not say which environment %s belongs to: %s", own, res.Combined())
	}
	if strings.TrimSpace(res.Stdout) != environmentID {
		return "", nil
	}
	return own, nil
}

// Observe implements HealthGate observation for a service (checking <name>, then qits_<name>).
func (d *Driver) Observe(ctx context.Context, name string) Poll {
	res, err := d.docker(ctx, "service", "ps", name, "--filter", "desired-state=running", "--no-trunc", "--format", "{{.CurrentState}}")
	if err != nil || res.ExitCode != 0 {
		res2, err2 := d.docker(ctx, "service", "ps", "qits_"+name, "--filter", "desired-state=running", "--no-trunc", "--format", "{{.CurrentState}}")
		if err2 != nil || res2.ExitCode != 0 {
			detail := res.Combined()
			if err != nil {
				detail = err.Error()
			}
			return Poll{Gone: detail, Unanswered: !noSuchService(res, err) || !noSuchService(res2, err2)}
		}
		res = res2
	}
	terminal := map[string]bool{
		"failed": true, "rejected": true, "shutdown": true,
		"orphaned": true, "complete": true, "remove": true,
	}
	hasNonTerminal := false
	for _, line := range strings.Split(res.Stdout, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		word := strings.ToLower(fields[0])
		if word == "running" {
			return Poll{State: "running/healthy"}
		}
		if !terminal[word] {
			hasNonTerminal = true
		}
	}
	if hasNonTerminal {
		return Poll{State: "starting/unhealthy"}
	}
	return Poll{State: "exited/unhealthy"}
}

// TaskNode is the hostname of the node that runs the service's only task. False while it is not known,
// also with tasks on several nodes.
func (d *Driver) TaskNode(ctx context.Context, service string) (string, bool) {
	res, err := d.docker(ctx, "service", "ps", service, "--filter", "desired-state=running", "--no-trunc", "--format", "{{.Node}} {{.CurrentState}}")
	if err != nil || res.ExitCode != 0 {
		return "", false
	}
	node := ""
	for line := range strings.Lines(res.Stdout) {
		if f := strings.Fields(line); len(f) > 1 && f[1] == "Running" {
			if node != "" && node != f[0] {
				return "", false
			}
			node = f[0]
		}
	}
	return node, node != ""
}

// RunningImage reads the current image & update status of a service (checking <name>, then qits_<name>).
func (d *Driver) RunningImage(ctx context.Context, name string) (RunningImageInfo, bool) {
	format := `{{.Spec.TaskTemplate.ContainerSpec.Image}}|{{if .UpdateStatus}}{{.UpdateStatus.State}}|{{.UpdateStatus.Message}}{{else}}|{{end}}|{{index .Spec.Labels "qits.platform.deployments.deployment"}}`
	res, err := d.docker(ctx, "service", "inspect", "--format", format, name)
	if err != nil || res.ExitCode != 0 {
		res, err = d.docker(ctx, "service", "inspect", "--format", format, "qits_"+name)
		if err != nil || res.ExitCode != 0 {
			return RunningImageInfo{}, false
		}
	}
	parts := strings.SplitN(strings.TrimSpace(res.Stdout), "|", 4)
	info := RunningImageInfo{Image: parts[0]}
	if len(parts) > 1 {
		info.UpdateState = parts[1]
	}
	if len(parts) > 2 {
		info.Message = parts[2]
	}
	if len(parts) > 3 {
		info.DeploymentID = strings.TrimSpace(parts[3])
	}
	return info, true
}

// ServiceExists reports whether a Swarm service with exact name exists.
func (d *Driver) ServiceExists(ctx context.Context, name string) bool {
	res, err := d.docker(ctx, "service", "inspect", "--format", "{{.ID}}", name)
	return err == nil && res.ExitCode == 0 && strings.TrimSpace(res.Stdout) != ""
}

// ServiceGone reports whether swarm answered that it has no service name, nor its seed twin. An
// error of any other kind is not that answer.
func (d *Driver) ServiceGone(ctx context.Context, name string) bool {
	for _, n := range []string{name, "qits_" + name} {
		res, err := d.docker(ctx, "service", "inspect", "--format", "{{.ID}}", n)
		if !noSuchService(res, err) {
			return false
		}
	}
	return true
}

// noSuchService reports whether docker answered that it has no such service.
func noSuchService(res CmdResult, err error) bool {
	return err == nil && res.ExitCode != 0 && strings.Contains(strings.ToLower(res.Combined()), "no such service")
}

// RevertTo asks swarm to put back the spec a service had before its last update, when that spec is
// deployment id's. It is swarm's own copy, so it needs no other service. ResumeConverged waits for
// it. False when swarm holds no such spec or refuses.
func (d *Driver) RevertTo(ctx context.Context, name, id string) bool {
	if !d.CanRevertTo(ctx, name, id) {
		return false
	}
	if home, away := d.away(name); away {
		return d.leverNodes(ctx, home, "roll back", id, func(deployment string) error {
			_, err := d.Nodes.Client.Rollback(ctx, home.ID, deployment)
			return err
		}) == nil
	}
	res, err := d.docker(ctx, "service", "rollback", "--detach", name)
	return err == nil && res.ExitCode == 0
}

// CanRevertTo reports whether the spec swarm keeps from before the last update is deployment id's.
func (d *Driver) CanRevertTo(ctx context.Context, name, id string) bool {
	if home, away := d.away(name); away {
		var svc nodescontrol.Service
		err := d.ask(ctx, d.Nodes.Pace, func() (err error) { svc, _, err = d.Nodes.Client.Get(ctx, home.ID); return err })
		return err == nil && svc.VersionBefore != nil && svc.VersionBefore.Deployment != nil && *svc.VersionBefore.Deployment == id
	}
	res, err := d.docker(ctx, "service", "inspect", "--format",
		"{{if .PreviousSpec}}{{index .PreviousSpec.Labels "+strconv.Quote(domain.LabelDeployment)+"}}{{end}}", name)
	return err == nil && res.ExitCode == 0 && id != "" && strings.TrimSpace(res.Stdout) == id
}

// UpdateShape reads what decides how long an update of a live service may take. What cannot be
// read is left at its zero value.
func (d *Driver) UpdateShape(ctx context.Context, name string) (order spec.UpdateOrder, grace time.Duration, replicas int) {
	res, err := d.docker(ctx, "service", "inspect", "--format",
		"{{if .Spec.UpdateConfig}}{{.Spec.UpdateConfig.Order}}{{end}}|{{with .Spec.TaskTemplate.ContainerSpec.StopGracePeriod}}{{.}}{{end}}", name)
	if err == nil && res.ExitCode == 0 {
		o, g, _ := strings.Cut(strings.TrimSpace(res.Stdout), "|")
		order = spec.UpdateOrder(o)
		grace, _ = time.ParseDuration(g)
	}
	if n, ok := d.DesiredReplicas(ctx, name); ok {
		replicas = n
	}
	return order, grace, replicas
}

// LiveName is the name swarm holds a service under: name, or its seed twin's when only that exists.
func (d *Driver) LiveName(ctx context.Context, name string) string {
	if !d.ServiceExists(ctx, name) && d.ServiceExists(ctx, "qits_"+name) {
		return "qits_" + name
	}
	return name
}

// DesiredReplicas returns the replicated replica count of name, or (-1, false) if not found.
func (d *Driver) DesiredReplicas(ctx context.Context, name string) (int, bool) {
	res, err := d.docker(ctx, "service", "inspect", "--format", "{{if .Spec.Mode.Replicated}}{{.Spec.Mode.Replicated.Replicas}}{{end}}", name)
	if err != nil || res.ExitCode != 0 {
		return -1, false
	}
	n, err := strconv.Atoi(strings.TrimSpace(res.Stdout))
	if err != nil {
		return -1, false
	}
	return n, true
}

// refuseSelf refuses to do what stops a service to this process's own one, and to any while it
// cannot be told which that is.
func (d *Driver) refuseSelf(ctx context.Context, do, name string) error {
	switch self, err := d.IsSelf(ctx, name); {
	case err != nil:
		return fmt.Errorf("refusing to %s %s, which may be this deployer's own: %w", do, name, err)
	case self:
		return fmt.Errorf("refusing to %s own service %s", do, name)
	}
	return nil
}

// Scale updates a service's replica count (refusing 0 on self).
func (d *Driver) Scale(ctx context.Context, name string, replicas int) error {
	if replicas == 0 {
		if err := d.refuseSelf(ctx, "scale to 0", name); err != nil {
			return err
		}
	}
	if home, away := d.away(name); away {
		return d.leverNodes(ctx, home, "scale", "", func(deployment string) error {
			_, err := d.Nodes.Client.Scale(ctx, home.ID, replicas, deployment)
			return err
		})
	}
	res, err := d.docker(ctx, "service", "update", "--detach", "--replicas", strconv.Itoa(replicas), name)
	if err != nil {
		return err
	}
	if res.ExitCode != 0 {
		return fmt.Errorf("docker service update --replicas %d %s failed: %s", replicas, name, res.Combined())
	}
	return nil
}

// Restart forces a rolling restart of name without changing its spec (refusing self).
func (d *Driver) Restart(ctx context.Context, name string) error {
	if err := d.refuseSelf(ctx, "restart", name); err != nil {
		return err
	}
	if home, away := d.away(name); away {
		return d.leverNodes(ctx, home, "restart", "", func(deployment string) error {
			_, err := d.Nodes.Client.Restart(ctx, home.ID, deployment)
			return err
		})
	}
	res, err := d.docker(ctx, "service", "update", "--detach", "--force", name)
	if err != nil {
		return err
	}
	if res.ExitCode != 0 {
		return fmt.Errorf("docker service update --force %s failed: %s", name, res.Combined())
	}
	return nil
}

// RemoveService removes a Swarm service (refusing self).
func (d *Driver) RemoveService(ctx context.Context, name string) error {
	if err := d.refuseSelf(ctx, "remove", name); err != nil {
		return err
	}
	if home := d.HomeOf(name); home.Service == name && home.State != homes.Docker {
		return d.removeAtNodes(ctx, home)
	}
	res, err := d.docker(ctx, "service", "rm", name)
	if err != nil {
		return err
	}
	// Only docker's own word that the service is gone counts: "no such host" is a docker that does
	// not answer (qits-4782).
	gone := noSuchService(res, nil) || strings.Contains(res.Combined(), "service "+name+" not found")
	if res.ExitCode != 0 && !gone {
		return fmt.Errorf("docker service rm %s failed: %s", name, res.Combined())
	}
	return nil
}

// LabelledServices implements hostclaims.LabelReader and splitcheck.Driver. False when docker did
// not answer for every service it listed: one that is left out looks removed, and its certificate
// unused. A service docker says is gone since it was listed is left out.
func (d *Driver) LabelledServices(ctx context.Context) ([]domain.LabelledService, bool) {
	lsRes, err := d.docker(ctx, "service", "ls", "-q")
	if err != nil || lsRes.ExitCode != 0 {
		return nil, false
	}
	ids := strings.Fields(lsRes.Stdout)
	if len(ids) == 0 {
		return []domain.LabelledService{}, true
	}
	args := append([]string{"service", "inspect", "--format", "{{.Spec.Name}}\t{{json .Spec.Labels}}"}, ids...)
	insRes, err := d.docker(ctx, args...)
	if err != nil {
		return nil, false
	}
	gone := 0
	if insRes.ExitCode != 0 {
		// docker lists the others all the same.
		for _, line := range strings.Split(insRes.Stderr, "\n") {
			_, id, ok := strings.Cut(line, "no such service: ")
			if ok && slices.Contains(ids, strings.TrimSpace(id)) {
				gone++
			}
		}
		if gone == 0 {
			return nil, false
		}
	}
	out := make([]domain.LabelledService, 0, len(ids))
	for _, line := range strings.Split(insRes.Stdout, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		name, raw, _ := strings.Cut(line, "\t")
		labels := map[string]string{} // a service without labels has null or {}
		if err := json.Unmarshal([]byte(raw), &labels); err != nil || name == "" {
			d.log().Warn("docker's service listing could not be read: a line without a name or labels", "service", name)
			return nil, false
		}
		out = append(out, domain.LabelledService{Service: name, Labels: labels})
	}
	if len(out)+gone != len(ids) {
		d.log().Warn("docker's service listing is not whole", "listed", len(ids), "answered", len(out), "gone", gone)
		return nil, false
	}
	return out, true
}

// PublishedPort is a port that a service publishes on the host.
type PublishedPort struct {
	Service, EnvironmentID, Application string
	Port                                string // <published>/<protocol>, as spec.PublishSpec.PortKey
}

// PublishedPorts lists the published ports of every service. False when docker did not answer for
// all of them.
func (d *Driver) PublishedPorts(ctx context.Context) ([]PublishedPort, bool) {
	lsRes, err := d.docker(ctx, "service", "ls", "-q")
	if err != nil || lsRes.ExitCode != 0 {
		return nil, false
	}
	ids := strings.Fields(lsRes.Stdout)
	if len(ids) == 0 {
		return nil, true
	}
	format := portsFormat + "\t{{.Spec.Name}}\t{{index .Spec.Labels \"" + domain.LabelEnvironment + "\"}}\t{{index .Spec.Labels \"" + domain.LabelAppName + "\"}}"
	res, err := d.docker(ctx, append([]string{"service", "inspect", "--format", format}, ids...)...)
	if err != nil || res.ExitCode != 0 {
		return nil, false
	}
	var out []PublishedPort
	for _, line := range strings.Split(strings.Trim(res.Stdout, "\r\n"), "\n") {
		fields := strings.Split(line, "\t")
		if len(fields) != 4 {
			return nil, false
		}
		ports, err := parsePorts(fields[0])
		if err != nil {
			return nil, false
		}
		for _, p := range ports {
			out = append(out, PublishedPort{
				Service: fields[1], EnvironmentID: strings.TrimSpace(fields[2]), Application: strings.TrimSpace(fields[3]),
				Port: p.key(),
			})
		}
	}
	return out, true
}

// noSuchNetwork reports whether docker answered that it has no network id. Any other failure says
// nothing about it.
func noSuchNetwork(res CmdResult, err error, id string) bool {
	if err != nil || res.ExitCode == 0 {
		return false
	}
	said := strings.ToLower(res.Combined())
	return strings.Contains(said, "no such network") || strings.Contains(said, "network "+strings.ToLower(id)+" not found")
}

// AttachedNetworks implements splitcheck.Driver, resolving each service's non-ingress networks by
// name. A network that no longer exists stays under its id. A service is left out when its networks,
// or the name of one, cannot be read: under its id the network would look like another one.
func (d *Driver) AttachedNetworks(ctx context.Context, services []string) map[string]map[string]bool {
	out := make(map[string]map[string]bool, len(services))
	netNames := map[string]string{}
	for _, svc := range services {
		res, err := d.docker(ctx, "service", "inspect", "--format", "{{range .Spec.TaskTemplate.Networks}}{{.Target}}\n{{end}}", svc)
		if err != nil || res.ExitCode != 0 {
			continue
		}
		nets := map[string]bool{}
		read := true
		for _, target := range strings.Fields(res.Stdout) {
			name, ok := netNames[target]
			if !ok {
				nRes, nErr := d.docker(ctx, "network", "inspect", "--format", "{{.Name}}", target)
				if nErr == nil && nRes.ExitCode == 0 {
					name = strings.TrimSpace(nRes.Stdout)
				} else if noSuchNetwork(nRes, nErr, target) {
					name = target
				}
				if name == "" {
					d.log().Warn("a service's network could not be read", "service", svc, "network", target, "docker", nRes.Combined(), "error", nErr)
					read = false
					break
				}
				netNames[target] = name
			}
			if name != "ingress" {
				nets[name] = true
			}
		}
		if read {
			out[svc] = nets
		}
	}
	return out
}

// InspectEnv parses a service's live environment variables with PEM-multiline awareness.
func (d *Driver) InspectEnv(ctx context.Context, service string) (map[string]string, bool) {
	res, err := d.docker(ctx, "service", "inspect", "--format", "{{range .Spec.TaskTemplate.ContainerSpec.Env}}{{println .}}{{end}}", service)
	if err != nil || res.ExitCode != 0 {
		return nil, false
	}
	return ParseServiceEnv(res.Stdout), true
}

// ParseServiceEnv parses newline-delimited docker env output, keeping multiline PEM values intact.
func ParseServiceEnv(raw string) map[string]string {
	out := map[string]string{}
	var curKey string
	inPEM := false
	for _, line := range strings.Split(raw, "\n") {
		if inPEM {
			if curKey != "" {
				out[curKey] = out[curKey] + "\n" + line
			}
			if strings.Contains(line, "-----END ") {
				inPEM = false
			}
			continue
		}
		eq := strings.IndexByte(line, '=')
		if eq <= 0 {
			if curKey != "" && line != "" {
				out[curKey] = out[curKey] + "\n" + line
			}
			continue
		}
		key := line[:eq]
		val := line[eq+1:]
		curKey = key
		out[key] = val
		if strings.Contains(val, "-----BEGIN ") && !strings.Contains(val, "-----END ") {
			inPEM = true
		}
	}
	return out
}

// EnsureNetwork implements topology.Driver, creating an attachable overlay network if absent.
func (d *Driver) EnsureNetwork(ctx context.Context, net topology.NetworkInfo) error {
	res, err := d.docker(ctx, "network", "inspect", "--format", "{{.ID}}", net.Name)
	if err == nil && res.ExitCode == 0 && strings.TrimSpace(res.Stdout) != "" {
		return nil
	}
	args := []string{"network", "create", "-d", "overlay", "--attachable"}
	if net.Name == d.Cfg.PrivateNetwork {
		args = append(args, "--opt", "encrypted")
		if d.Cfg.PrivateNetworkSubnet != "" {
			args = append(args, "--subnet", d.Cfg.PrivateNetworkSubnet)
		}
		args = append(args, "--label", domain.LabelNetwork+"=private")
	} else {
		kind := net.Kind
		if kind == "" {
			kind = "bundle"
		}
		args = append(args, "--label", domain.LabelNetwork+"="+kind)
		if net.EnvironmentID != "" {
			args = append(args, "--label", domain.LabelEnvironment+"="+net.EnvironmentID)
		}
		if net.AppName != nil && *net.AppName != "" {
			args = append(args, "--label", domain.LabelAppName+"="+*net.AppName)
		}
	}
	args = append(args, net.Name)
	cRes, err := d.docker(ctx, args...)
	if err != nil {
		return err
	}
	if cRes.ExitCode != 0 && !strings.Contains(strings.ToLower(cRes.Combined()), "already exists") {
		return fmt.Errorf("docker network create %s failed: %s", net.Name, cRes.Combined())
	}
	return nil
}

// Networks implements topology.Driver.
func (d *Driver) Networks(ctx context.Context) ([]topology.NetworkInfo, error) {
	res, err := d.docker(ctx, "network", "ls", "--filter", "label="+domain.LabelNetwork, "--format", "{{.Name}}|{{.Labels}}")
	if err != nil {
		return nil, err
	}
	if res.ExitCode != 0 {
		return nil, fmt.Errorf("docker network ls failed: %s", res.Combined())
	}
	var out []topology.NetworkInfo
	for _, line := range strings.Split(res.Stdout, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, "|", 2)
		info := topology.NetworkInfo{Name: parts[0]}
		if len(parts) == 2 {
			for _, kv := range strings.Split(parts[1], ",") {
				k, v, ok := strings.Cut(kv, "=")
				if !ok {
					continue
				}
				switch strings.TrimSpace(k) {
				case domain.LabelEnvironment:
					info.EnvironmentID = v
				case domain.LabelNetwork:
					info.Kind = v
				case domain.LabelAppName:
					app := v
					info.AppName = &app
				}
			}
		}
		out = append(out, info)
	}
	return out, nil
}

// RemoveEnvironmentContainers implements topology.Driver (refusing an environment that holds self).
// It stops at the first service that could not be removed, and names it.
func (d *Driver) RemoveEnvironmentContainers(ctx context.Context, environmentID string) error {
	if own, err := d.OwnServiceIn(ctx, environmentID); err != nil {
		return err
	} else if own != "" {
		return fmt.Errorf("refusing to remove the services of environment %s: own service %s is one of them", environmentID, own)
	}
	res, err := d.docker(ctx, "service", "ls", "--filter", "label="+domain.LabelEnvironment+"="+environmentID, "--format", "{{.Name}}")
	if err != nil {
		return err
	}
	if res.ExitCode != 0 {
		return fmt.Errorf("docker service ls failed: %s", res.Combined())
	}
	// One by one: in a common answer, one service that is gone already would hide another's failure.
	for _, name := range strings.Fields(res.Stdout) {
		if err := d.RemoveService(ctx, name); err != nil {
			return fmt.Errorf("service %s was not removed: %w", name, err)
		}
	}
	return nil
}

// DetachPlatformPlane implements topology.Driver (no-op in single-plane Swarm era).
func (d *Driver) DetachPlatformPlane(context.Context, []string) error { return nil }

// RemoveNetwork implements topology.Driver with 5x retry matching SwarmDeploymentDriver.
func (d *Driver) RemoveNetwork(ctx context.Context, name string) error {
	var lastErr error
	for attempt := 0; attempt < 5; attempt++ {
		res, err := d.docker(ctx, "network", "rm", name)
		if err == nil && (res.ExitCode == 0 || noSuchNetwork(res, nil, name)) {
			return nil
		}
		if err != nil {
			lastErr = err
		} else {
			lastErr = fmt.Errorf("docker network rm %s: %s", name, res.Combined())
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(networkRemoveRetryDelay):
		}
	}
	return lastErr
}

// InspectDNS returns the live DNSConfig.Nameservers of a service.
func (d *Driver) InspectDNS(ctx context.Context, service string) ([]string, bool) {
	res, err := d.docker(ctx, "service", "inspect", "--format", "{{json .Spec.TaskTemplate.ContainerSpec.DNSConfig}}", service)
	if err != nil || res.ExitCode != 0 {
		return nil, false
	}
	raw := strings.TrimSpace(res.Stdout)
	if raw == "" || raw == "null" {
		return nil, true
	}
	var cfg struct {
		Nameservers []string `json:"Nameservers"`
	}
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		return nil, false
	}
	return cfg.Nameservers, true
}

// ResolverVIP resolves the private-network VIP of the first present resolver application.
func (d *Driver) ResolverVIP(ctx context.Context) (vip string, resolverApp string, ok bool) {
	netRes, err := d.docker(ctx, "network", "inspect", "--format", "{{.Id}}", d.Cfg.PrivateNetwork)
	if err != nil || netRes.ExitCode != 0 {
		return "", "", false
	}
	netID := strings.TrimSpace(netRes.Stdout)
	if netID == "" {
		return "", "", false
	}
	for _, app := range d.Cfg.ResolverApplications {
		lsRes, err := d.docker(ctx, "service", "ls", "-q", "--filter", "label="+domain.LabelAppName+"="+app)
		if err != nil || lsRes.ExitCode != 0 {
			return "", "", false
		}
		ids := strings.Fields(lsRes.Stdout)
		if len(ids) == 0 {
			continue
		}
		if len(ids) != 1 {
			return "", "", false
		}
		vipRes, err := d.docker(ctx, "service", "inspect", "--format", `{{range .Endpoint.VirtualIPs}}{{.NetworkID}} {{.Addr}}{{"\n"}}{{end}}`, ids[0])
		if err != nil || vipRes.ExitCode != 0 {
			return "", "", false
		}
		var found string
		for _, line := range strings.Split(vipRes.Stdout, "\n") {
			fields := strings.Fields(line)
			if len(fields) == 2 && fields[0] == netID {
				ip, _, _ := strings.Cut(fields[1], "/")
				if found != "" && found != ip {
					return "", "", false
				}
				found = ip
			}
		}
		if found != "" {
			return found, app, true
		}
	}
	return "", "", false
}

// WantedDNS computes [vip, ...upstreams] for a private non-resolver service.
// Returns (dnsList, upstreamMissing).
func (d *Driver) WantedDNS(ctx context.Context) ([]string, bool) {
	vip, app, ok := d.ResolverVIP(ctx)
	if !ok {
		return nil, false
	}
	var candidates []string
	if raw, err := os.ReadFile(d.Cfg.ResolvConfPath); err == nil {
		candidates = ParseResolvConf(string(raw))
	}
	upstreams := FilterUpstreams(candidates, vip, d.Cfg.PrivateNetworkSubnet)
	if len(upstreams) == 0 {
		upstreams = d.derivedUpstreams(ctx, vip, app)
	}
	if len(upstreams) == 0 {
		return nil, true
	}
	return append([]string{vip}, upstreams...), false
}

func (d *Driver) derivedUpstreams(ctx context.Context, vip, chosenApp string) []string {
	d.mu.Lock()
	if d.cachedForVIP == vip && time.Since(d.cachedUpstreamsAt) < 60*time.Second && len(d.cachedUpstreams) > 0 {
		cp := slices.Clone(d.cachedUpstreams)
		d.mu.Unlock()
		return cp
	}
	d.mu.Unlock()

	order := []string{chosenApp}
	for _, a := range d.Cfg.ResolverApplications {
		if a != chosenApp {
			order = append(order, a)
		}
	}
	for _, app := range order {
		if app == "" {
			continue
		}
		lsRes, err := d.docker(ctx, "service", "ls", "-q", "--filter", "label="+domain.LabelAppName+"="+app)
		if err != nil || lsRes.ExitCode != 0 {
			continue
		}
		ids := strings.Fields(lsRes.Stdout)
		if len(ids) != 1 {
			continue
		}
		nameRes, err := d.docker(ctx, "service", "inspect", "--format", "{{.Spec.Name}}", ids[0])
		if err != nil || nameRes.ExitCode != 0 {
			continue
		}
		svcName := strings.TrimSpace(nameRes.Stdout)
		psRes, err := d.docker(ctx, "ps", "--filter", "label=com.docker.swarm.service.name="+svcName, "--filter", "status=running", "--format", "{{.ID}}")
		if err != nil || psRes.ExitCode != 0 {
			continue
		}
		cids := strings.Fields(psRes.Stdout)
		if len(cids) == 0 {
			continue
		}
		tmp, err := os.CreateTemp("", "qits-resolv-*.conf")
		if err != nil {
			continue
		}
		tmpPath := tmp.Name()
		tmp.Close()
		cpRes, err := d.docker(ctx, "cp", cids[0]+":/etc/resolv.conf", tmpPath)
		raw, readErr := os.ReadFile(tmpPath)
		os.Remove(tmpPath)
		if err != nil || cpRes.ExitCode != 0 || readErr != nil {
			continue
		}
		ups := FilterUpstreams(ParseResolvConf(string(raw)), vip, d.Cfg.PrivateNetworkSubnet)
		if len(ups) > 0 {
			d.mu.Lock()
			d.cachedForVIP = vip
			d.cachedUpstreams = slices.Clone(ups)
			d.cachedUpstreamsAt = time.Now()
			d.mu.Unlock()
			return ups
		}
	}
	return nil
}

// socketGID reads the numeric GID of a host path (e.g. /var/run/docker.sock).
func socketGID(path string) (string, bool) {
	info, err := os.Stat(path)
	if err != nil {
		return "", false
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return "", false
	}
	return strconv.FormatUint(uint64(st.Gid), 10), true
}

// KeptByDeployer matches DeploymentDriver.keptByTheDeployer.
func KeptByDeployer(key string) bool {
	switch key {
	case domain.EnvEnvironment,
		domain.EnvApplication,
		domain.EnvVariant,
		domain.EnvDomain,
		domain.EnvTrustAnchors,
		domain.EnvPublicClaimTable,
		"OTEL_RESOURCE_ATTRIBUTES",
		"QUARKUS_OTEL_RESOURCE_ATTRIBUTES",
		"OTEL_SERVICE_NAME",
		"QUARKUS_OTEL_SERVICE_NAME":
		return true
	}
	return strings.HasPrefix(key, domain.EnvResourcePrefix) && !strings.HasSuffix(key, "_MOVE")
}

func formatNavigationLabel(entries []spec.NavigationEntry) string {
	parts := make([]string, 0, len(entries))
	for _, e := range entries {
		s := fmt.Sprintf("%s.%s:%d", e.Slot, e.Label, e.Position)
		if e.Subpath != "" {
			s += "=" + e.Subpath
		}
		parts = append(parts, s)
	}
	return strings.Join(parts, ",")
}

// IsResolver reports whether appName is one of the resolver applications (qits-dns).
func (d *Driver) IsResolver(appName string) bool {
	return slices.Contains(d.Cfg.ResolverApplications, appName)
}

func isResolverApp(appName string, dnsResolver bool, list []string) bool {
	if dnsResolver {
		return true
	}
	return slices.Contains(list, appName)
}
