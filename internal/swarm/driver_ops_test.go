package swarm

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/topology"
)

const image = "qits-platform-artifacts:8080/qits/qits-gateway:2026.1208.1"

// --- ExecRunner, DefaultConfig, NewDriver --------------------------------------------------------

func TestExecRunnerReportsExitCodeOutputAndStdin(t *testing.T) {
	res, err := ExecRunner{}.Run(context.Background(), []string{"GREETING=hi"}, "from-stdin",
		"sh", "-c", `read line; echo "$GREETING $line"; echo oops >&2; exit 3`)
	if err != nil {
		t.Fatalf("a non-zero exit is a result, not an error: %v", err)
	}
	if res.ExitCode != 3 || res.Stdout != "hi from-stdin\n" || res.Stderr != "oops\n" {
		t.Fatalf("unexpected result %+v", res)
	}
	if res.Combined() != "hi from-stdin\n\noops" {
		t.Fatalf("Combined: %q", res.Combined())
	}

	res, err = ExecRunner{}.Run(context.Background(), nil, "", "true")
	if err != nil || res.ExitCode != 0 {
		t.Fatalf("true: %+v %v", res, err)
	}
}

func TestExecRunnerSurfacesABinaryThatCannotStart(t *testing.T) {
	_, err := ExecRunner{}.Run(context.Background(), nil, "", filepath.Join(t.TempDir(), "no-such-binary"))
	if err == nil {
		t.Fatal("a missing binary must be an error")
	}
}

func TestNewDriverFillsEveryUnsetKnobWithTheShippedDefault(t *testing.T) {
	d := NewDriver(Config{}, nil)
	def := DefaultConfig()
	if _, isExec := d.Runner.(ExecRunner); !isExec {
		t.Fatalf("nil runner must default to ExecRunner, got %T", d.Runner)
	}
	c := d.Cfg
	if c.Binary != "docker" || c.FlatNetwork != "qits-net" || c.PrivateNetwork != "qits-private" ||
		c.PrivateNetworkSubnet != "10.231.0.0/20" || !slices.Equal(c.ResolverApplications, []string{"qits-dns"}) ||
		c.ResolvConfPath != "/etc/resolv.conf" || c.HealthInterval != def.HealthInterval ||
		c.HealthRetries != 3 || c.HealthStartPeriod != 60*time.Second || c.UpdateMonitor != 60*time.Second ||
		c.HealthTimeout != 180*time.Second {
		t.Fatalf("defaults not applied: %+v", c)
	}
	if def.Credentials.Dir != DefaultCredentialDir {
		t.Fatalf("default credential dir: %q", def.Credentials.Dir)
	}

	custom := Config{
		Binary: "podman", FlatNetwork: "f", PrivateNetwork: "p", PrivateNetworkSubnet: "10.0.0.0/8",
		ResolverApplications: []string{"x"}, ResolvConfPath: "/r", HealthInterval: time.Second,
		HealthRetries: 9, HealthStartPeriod: time.Second, UpdateMonitor: time.Second,
		HealthTimeout: time.Second,
	}
	r := newScript()
	d = NewDriver(custom, r)
	if d.Runner != r || d.Cfg.Binary != "podman" || d.Cfg.HealthRetries != 9 || d.Cfg.PrivateNetwork != "p" {
		t.Fatalf("explicit values must be kept: %+v", d.Cfg)
	}
}

func TestTheDriverLogsThroughItsConfiguredLogger(t *testing.T) {
	var buf bytes.Buffer
	d := NewDriver(Config{Log: slog.New(slog.NewTextHandler(&buf, nil))}, newScript())
	d.log().Info("hello")
	if !strings.Contains(buf.String(), "hello") {
		t.Fatalf("configured logger not used: %q", buf.String())
	}
	if NewDriver(Config{}, newScript()).log() != slog.Default() {
		t.Fatal("without a logger the default one answers")
	}
}

func TestDockerIsRunWithTheCredentialEnvironment(t *testing.T) {
	r := newScript()
	d := newTestDriver(t, r)
	if err := d.Cfg.Credentials.Write("dev-qits-deployments", "s3cret", "wohlben.eu"); err != nil {
		t.Fatal(err)
	}
	d.Pull(context.Background(), image)
	if !slices.Contains(r.env[0], "DOCKER_CONFIG="+d.Cfg.Credentials.Dir) {
		t.Fatal("docker child must see DOCKER_CONFIG once the file exists")
	}
}

// --- Pull / ClassifyPullFailure ------------------------------------------------------------------

func TestAPullThatSucceedsIsOK(t *testing.T) {
	r := newScript()
	d := newTestDriver(t, r)
	if got := d.Pull(context.Background(), image); got.Status != PullOK {
		t.Fatalf("got %+v", got)
	}
	if !slices.Equal(r.calls[0].args, []string{"pull", image}) {
		t.Fatalf("argv %v", r.calls[0].args)
	}
}

func TestAPullTheRunnerCannotStartIsAnError(t *testing.T) {
	d := newTestDriver(t, newScript().on("pull", runErr("exec: docker: not found")))
	got := d.Pull(context.Background(), image)
	if got.Status != PullError || got.Detail != "exec: docker: not found" {
		t.Fatalf("got %+v", got)
	}
}

func TestARefusedPullIsItsOwnOutcomeInEveryWordingDockerHasForIt(t *testing.T) {
	for _, refusal := range []string{
		"Error response from daemon: pull access denied for qits/qits-gateway, repository does not exist or may require 'docker login'",
		"denied: requested access to the resource is denied: authorization failed",
		"no basic auth credentials",
		"unauthorized: authentication required",
	} {
		d := newTestDriver(t, newScript().on("pull", fail(refusal)))
		got := d.Pull(context.Background(), image)
		if got.Status != PullAuthRefused || !strings.Contains(got.Detail, refusal) {
			t.Errorf("%q: got %+v", refusal, got)
		}
	}
}

func TestAnAbsentTagIsStillAMissingImage(t *testing.T) {
	for _, absence := range []string{"manifest unknown", "Error: image not found", "name unknown", "repository does not exist"} {
		d := newTestDriver(t, newScript().on("pull", fail(absence)))
		if got := d.Pull(context.Background(), image); got.Status != PullImageMissing {
			t.Errorf("%q: got %+v", absence, got)
		}
	}
}

func TestAFailureNeitherListRecognisesIsStillAnError(t *testing.T) {
	got := ClassifyPullFailure("Cannot connect to the Docker daemon at unix:///var/run/docker.sock")
	if got.Status != PullError {
		t.Fatalf("got %+v", got)
	}
}

func TestALocalStoreFailureIsAnErrorEvenWhenItSaysNotFound(t *testing.T) {
	for _, out := range []string{
		"failed to register layer: failed to cleanup \"extract-123\": snapshot extract-123 does not exist: not found",
		"failed to extract layer: not found",
		"failed to cleanup: not found",
		"snapshot sha256:x not found",
	} {
		if got := ClassifyPullFailure(out); got.Status != PullError || got.Detail != out {
			t.Errorf("%q: got %+v", out, got)
		}
	}
}

func TestAFailedPullReportsTheErrorLineNotTheFirstProgressLine(t *testing.T) {
	failure := "failed to register layer: failed to cleanup \"extract-123\": snapshot extract-123 does not exist: not found"
	d := newTestDriver(t, newScript().on("pull", fail("2026.1208.1: Pulling from qits/qits-ci\n"+
		"a1b2c3: Pulling fs layer\na1b2c3: Downloading  1.2MB/3.4MB\na1b2c3: Download complete\na1b2c3: Extracting  3.4MB/3.4MB\n"+failure+"\n")))
	got := d.Pull(context.Background(), image)
	first, _, _ := strings.Cut(got.Detail, "\n")
	if got.Status != PullError || first != failure || !strings.Contains(got.Detail, "Pulling from qits/qits-ci") {
		t.Fatalf("got %+v", got)
	}
}

func TestAPullThatPrintedOnlyProgressNamesItsLastLine(t *testing.T) {
	for out, want := range map[string]string{
		"v: Pulling from qits/x\nb: Waiting\n": "b: Waiting\n--- docker pull output ---\nv: Pulling from qits/x\nb: Waiting",
		"":                                     "docker pull failed and printed nothing",
		"Error response from daemon: boom\n":   "Error response from daemon: boom",
	} {
		if got := pullError(out); got != want {
			t.Errorf("%q: got %q, want %q", out, got, want)
		}
	}
}

// --- LocalDigest ----------------------------------------------------------------------------------

func TestTheLocalDigestOfTheImagesOwnRepositoryPinsIt(t *testing.T) {
	digest := "sha256:" + strings.Repeat("d", 64)
	r := newScript().on("image inspect", ok(
		"mirror.example/qits/qits-gateway@sha256:"+strings.Repeat("c", 64)+"\n"+
			"qits-platform-artifacts:8080/qits/qits-gateway@"+digest+"\n"))
	d := newTestDriver(t, r)
	got := d.LocalDigest(context.Background(), image)
	if got != "qits-platform-artifacts:8080/qits/qits-gateway@"+digest {
		t.Fatalf("got %q", got)
	}
	if r.count("pull") != 0 {
		t.Fatal("the digest is read from the local store without a pull")
	}
	mustContain(t, r.calls[0].args, "image", "inspect", "--format", "{{range .RepoDigests}}{{println .}}{{end}}", image)
}

func TestTheLocalDigestReadsBareAndDigestedReferences(t *testing.T) {
	digest := "sha256:" + strings.Repeat("e", 64)
	cases := []struct{ ref, stdout, want string }{
		{"qits-gateway:1.0", "qits-gateway@" + digest + "\n", "qits-gateway@" + digest},
		{"qits-gateway", "qits-gateway@" + digest, "qits-gateway@" + digest},
		{"reg/qits/app@" + digest, "reg/qits/app@" + digest, "reg/qits/app@" + digest},
		{"reg/qits/app:1", "reg/qits/other@" + digest, ""},
	}
	for _, c := range cases {
		d := newTestDriver(t, newScript().on("image inspect", ok(c.stdout)))
		if got := d.LocalDigest(context.Background(), c.ref); got != c.want {
			t.Errorf("%s: got %q want %q", c.ref, got, c.want)
		}
	}
	d := newTestDriver(t, newScript().on("image inspect", fail("No such image")))
	if got := d.LocalDigest(context.Background(), image); got != "" {
		t.Fatalf("an image absent locally has no digest, got %q", got)
	}
}

// --- SelfServiceName -------------------------------------------------------------------------------

func TestSelfServiceNameReadsTheContainersSwarmServiceLabel(t *testing.T) {
	r := newScript().on(selfInspect+"abc123", fail("Cannot connect to the Docker daemon"), ok("qits_dev-qits-deployments\n"), fail("down again"))
	d := newTestDriver(t, r)
	hostnamePath = filepath.Join(t.TempDir(), "no-hostname")
	if got, err := d.SelfServiceName(context.Background()); err == nil || len(r.calls) != 0 {
		t.Fatalf("no hostname file means that it cannot be told, got %q after %d calls", got, len(r.calls))
	}

	asSelf(t, "abc123")
	if got, err := d.SelfServiceName(context.Background()); err == nil {
		t.Fatalf("docker did not answer, got %q", got)
	}
	// Asked again after a failure, and never again after an answer.
	for range 3 {
		if got, err := d.SelfServiceName(context.Background()); err != nil || got != "qits_dev-qits-deployments" {
			t.Fatalf("got %q %v", got, err)
		}
	}
	if len(r.calls) != 2 {
		t.Fatalf("calls %v", r.joined())
	}
}

func TestTheSelfCheckTellsNotMineFromCannotTell(t *testing.T) {
	const svc = "dev-qits-deployments"
	for name, c := range map[string]struct {
		host      string
		res       scriptResult
		mine, err bool
	}{
		"mine":                        {"h1", ok(svc), true, false},
		"mine, under the seed's name": {"h1", ok("qits_" + svc), true, false},
		"another service":             {"h1", ok("dev-qits-ci"), false, false},
		"a container of no service":   {"h1", ok(""), false, false},
		"the same in other words":     {"h1", ok("<no value>\n"), false, false},
		"docker does not know it":     {"h1", fail("no such object"), false, true},
		"docker does not run":         {"h1", runErr("boom"), false, true},
		"no hostname":                 {"   ", ok(svc), false, true},
	} {
		d := newTestDriver(t, newScript().on(selfInspect, c.res))
		asSelf(t, c.host)
		if mine, err := d.IsSelf(context.Background(), svc); mine != c.mine || (err != nil) != c.err {
			t.Errorf("%s: mine %v, error %v", name, mine, err)
		}
	}
}

// qits-4769: each of these stops or removes a service.
func TestNothingIsStoppedWhileDockerDoesNotSayWhichServiceIsTheOwn(t *testing.T) {
	const svc, envQuery = "dev-qits-deployments", "service inspect --format {{index .Spec.Labels \"" + domain.LabelEnvironment + "\"}} "
	ctx := context.Background()
	for name, stop := range map[string]func(d *Driver) error{
		"remove":     func(d *Driver) error { return d.RemoveService(ctx, svc) },
		"scale to 0": func(d *Driver) error { return d.Scale(ctx, svc, 0) },
		"restart":    func(d *Driver) error { return d.Restart(ctx, svc) },
		"teardown":   func(d *Driver) error { return d.RemoveEnvironmentContainers(ctx, "env-1") },
		"apply": func(d *Driver) error {
			_, err := d.Apply(ctx, ServiceSpec{ServiceName: svc, ApplicationName: "qits-deployments", ImageRef: image, PlacementNetwork: "qits-net"})
			return err
		},
	} {
		for _, c := range []struct {
			name    string
			own     scriptResult
			stopped bool
		}{
			{"docker is silent", fail("Cannot connect to the Docker daemon"), false},
			{"it is the own service", ok(svc), name == "apply"}, // the deployer updates itself
			{"it is another service", ok("dev-qits-other"), true},
		} {
			t.Run(name+", "+c.name, func(t *testing.T) {
				env := "env-1"
				if c.name == "it is another service" {
					env = "env-2"
				}
				r := newScript().on(selfInspect+"me", c.own).on(envQuery, ok(env)).on("service ls", ok("s1")).
					on("service inspect --format {{.ID}} qits_", fail("no such service")).on("service inspect --format {{.ID}}", ok("s1"))
				d := newTestDriver(t, r)
				asSelf(t, "me")
				err := stop(d)
				if stopped := r.count("service rm")+r.count("service update") > 0; stopped != c.stopped || (err == nil) != c.stopped {
					t.Fatalf("stopped %v, error %v, calls %v", stopped, err, r.joined())
				}
			})
		}
	}
}

// Nothing of a service that does not exist can be the own one, and a resolver that is missing after
// a restart must come back.
func TestAMissingServiceIsCreatedWhileTheOwnIsUnknown(t *testing.T) {
	r := newScript().on(selfInspect+"me", fail("no such object")).on("service inspect --format {{.ID}}", fail("no such service"))
	d := newTestDriver(t, r)
	asSelf(t, "me")
	if _, err := d.Apply(context.Background(), ServiceSpec{ServiceName: "dev-qits-dns", ApplicationName: "qits-dns", ImageRef: image}); err != nil || r.count("service create") != 1 {
		t.Fatalf("%v, calls %v", err, r.joined())
	}
}

// --- Observe (HealthGate vocabulary) -------------------------------------------------------------

func TestObservationSpeaksTheGatesVocabulary(t *testing.T) {
	cases := []struct{ out, state string }{
		{"Running 4 minutes ago", "running/healthy"},
		{"Starting less than a second ago", "starting/unhealthy"},
		{"Shutdown 3 minutes ago\nFailed 2 minutes ago", "exited/unhealthy"},
		{"\nPreparing 1 second ago\nRejected 2 seconds ago\n", "starting/unhealthy"},
		{"", "exited/unhealthy"},
	}
	for _, c := range cases {
		r := newScript().on("service ps dev-qits-gateway", ok(c.out))
		d := newTestDriver(t, r)
		p := d.Observe(context.Background(), "dev-qits-gateway")
		if p.State != c.state || p.Gone != "" {
			t.Errorf("%q: got %+v", c.out, p)
		}
		if p.Healthy() != (c.state == "running/healthy") {
			t.Errorf("%q: Healthy()=%v", c.out, p.Healthy())
		}
	}
	argv := newScript()
	d := newTestDriver(t, argv)
	d.Observe(context.Background(), "svc")
	if !slices.Equal(argv.calls[0].args, []string{"service", "ps", "svc", "--filter", "desired-state=running", "--no-trunc", "--format", "{{.CurrentState}}"}) {
		t.Fatalf("argv %v", argv.calls[0].args)
	}
}

func TestObservationFallsBackToTheStackNamedService(t *testing.T) {
	r := newScript().
		on("service ps dev-qits-gateway", fail("Error: no such service: dev-qits-gateway")).
		on("service ps qits_dev-qits-gateway", ok("Running 4 minutes ago"))
	d := newTestDriver(t, r)
	if !d.Observe(context.Background(), "dev-qits-gateway").Healthy() {
		t.Fatal("the stack-named service answers for the bare alias")
	}
}

func TestAServiceSwarmDoesNotHaveIsGone(t *testing.T) {
	r := newScript().on("service ps", fail("Error: no such service: dev-qits-gateway"))
	d := newTestDriver(t, r)
	p := d.Observe(context.Background(), "dev-qits-gateway")
	if p.Gone != "Error: no such service: dev-qits-gateway" || p.Healthy() {
		t.Fatalf("got %+v", p)
	}
	d = newTestDriver(t, newScript().on("service ps", runErr("docker gone")))
	if p := d.Observe(context.Background(), "x"); p.Gone != "docker gone" || !p.Unanswered {
		t.Fatalf("a runner error names itself: %+v", p)
	}
	// Only swarm's own word on both names says that a service does not exist.
	missing, down := fail("no such service: x"), fail("Cannot connect to the Docker daemon")
	for _, c := range []struct {
		bare, stack scriptResult
		unanswered  bool
	}{{missing, missing, false}, {down, down, true}, {missing, down, true}, {down, missing, true}} {
		d := newTestDriver(t, newScript().on("service ps x", c.bare).on("service ps qits_x", c.stack))
		if p := d.Observe(context.Background(), "x"); p.Gone == "" || p.Unanswered != c.unanswered {
			t.Errorf("%+v: %+v", c, p)
		}
	}
}

// --- RunningImage ----------------------------------------------------------------------------------

func TestTheRunningImageIsReadWithSwarmsUpdateStatusBesideIt(t *testing.T) {
	r := newScript().on("service inspect", ok(image+"|rollback_completed|update rolled back due to failure|dep-7\n"))
	d := newTestDriver(t, r)
	info, found := d.RunningImage(context.Background(), "dev-qits-gateway")
	if !found || info.Image != image || info.UpdateState != "rollback_completed" ||
		info.Message != "update rolled back due to failure" || info.DeploymentID != "dep-7" {
		t.Fatalf("got %+v %v", info, found)
	}
}

func TestTheRunningImageFallsBackToTheStackNamedService(t *testing.T) {
	r := newScript().on("service inspect --format "+runningImageFormat()+" dev-qits-gateway", fail("no such service")).
		on("service inspect --format "+runningImageFormat()+" qits_dev-qits-gateway", ok(image+"|||"))
	d := newTestDriver(t, r)
	info, found := d.RunningImage(context.Background(), "dev-qits-gateway")
	if !found || info.Image != image || info.UpdateState != "" || info.Message != "" || info.DeploymentID != "" {
		t.Fatalf("a service nothing has updated yet carries its image and no words: %+v", info)
	}
}

func TestARunningImageOfAServiceSwarmDoesNotHaveIsNoEvidence(t *testing.T) {
	d := newTestDriver(t, newScript().on("service inspect", fail("no such service")))
	if _, found := d.RunningImage(context.Background(), "x"); found {
		t.Fatal("no evidence at all")
	}
	d = newTestDriver(t, newScript().on("service inspect", ok("only-an-image")))
	info, found := d.RunningImage(context.Background(), "x")
	if !found || info.Image != "only-an-image" || info.UpdateState != "" {
		t.Fatalf("got %+v", info)
	}
}

func runningImageFormat() string {
	return `{{.Spec.TaskTemplate.ContainerSpec.Image}}|{{if .UpdateStatus}}{{.UpdateStatus.State}}|{{.UpdateStatus.Message}}{{else}}|{{end}}|{{index .Spec.Labels "qits.platform.deployments.deployment"}}`
}

// --- ServiceExists / DesiredReplicas ---------------------------------------------------------------

func TestServiceExistsAsksForTheExactName(t *testing.T) {
	r := newScript().on("service inspect --format {{.ID}} a", ok("id1\n")).
		on("service inspect --format {{.ID}} b", ok("  \n")).
		on("service inspect --format {{.ID}} c", fail("no such service"))
	d := newTestDriver(t, r)
	if !d.ServiceExists(context.Background(), "a") || d.ServiceExists(context.Background(), "b") || d.ServiceExists(context.Background(), "c") {
		t.Fatal("exists only with an id")
	}
}

func TestTheDesiredCountIsReadOffTheServiceSpec(t *testing.T) {
	d := newTestDriver(t, newScript().on("service inspect", ok("3\n")))
	if n, found := d.DesiredReplicas(context.Background(), "x"); !found || n != 3 {
		t.Fatalf("got %d %v", n, found)
	}
	for _, res := range []scriptResult{fail("no such service"), ok(""), runErr("x")} {
		d := newTestDriver(t, newScript().on("service inspect", res))
		if n, found := d.DesiredReplicas(context.Background(), "x"); found || n != -1 {
			t.Errorf("a runtime that cannot answer declares nothing rather than zero: %d %v", n, found)
		}
	}
}

// --- Scale / Restart / RemoveService --------------------------------------------------------------

func TestAScaleIsAServiceUpdateThatStatesTheCountAndNothingElse(t *testing.T) {
	r := newScript()
	d := newTestDriver(t, r)
	if err := d.Scale(context.Background(), "dev-qits-gateway", 2); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(r.calls[0].args, []string{"service", "update", "--detach", "--replicas", "2", "dev-qits-gateway"}) {
		t.Fatalf("argv %v", r.calls[0].args)
	}
}

func TestTheDeployersOwnServiceCannotBeScaledToZeroAndNothingIsIssued(t *testing.T) {
	for _, own := range []string{"dev-qits-deployments", "qits_dev-qits-deployments"} {
		r := newScript().on(selfInspect+"me", ok(own))
		d := newTestDriver(t, r)
		asSelf(t, "me")
		err := d.Scale(context.Background(), "dev-qits-deployments", 0)
		if err == nil || !strings.Contains(err.Error(), "refusing to scale to 0 own service") {
			t.Fatalf("got %v", err)
		}
		if r.count("service update") != 0 {
			t.Fatal("nothing is issued")
		}
	}
}

func TestScalingTheDeployerUpIsAllowedAndScalingAnotherToZeroToo(t *testing.T) {
	r := newScript().on(selfInspect+"me", ok("dev-qits-deployments"))
	d := newTestDriver(t, r)
	asSelf(t, "me")
	if err := d.Scale(context.Background(), "dev-qits-deployments", 2); err != nil {
		t.Fatal(err)
	}
	if err := d.Scale(context.Background(), "dev-qits-ci", 0); err != nil {
		t.Fatal(err)
	}
	if r.count("service update") != 2 {
		t.Fatalf("calls %v", r.joined())
	}
}

func TestARefusedScaleIsAnErrorWithSwarmsWords(t *testing.T) {
	d := newTestDriver(t, newScript().on("service update", fail("service x not found")))
	err := d.Scale(context.Background(), "x", 1)
	if err == nil || !strings.Contains(err.Error(), "service x not found") {
		t.Fatalf("got %v", err)
	}
	d = newTestDriver(t, newScript().on("service update", runErr("exec failed")))
	if err := d.Scale(context.Background(), "x", 1); err == nil || err.Error() != "exec failed" {
		t.Fatalf("got %v", err)
	}
}

func TestARestartIsAForcedUpdateThatSaysNothingAboutWhatTheServiceRuns(t *testing.T) {
	r := newScript()
	d := newTestDriver(t, r)
	if err := d.Restart(context.Background(), "dev-qits-gateway"); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(r.calls[0].args, []string{"service", "update", "--detach", "--force", "dev-qits-gateway"}) {
		t.Fatalf("argv %v", r.calls[0].args)
	}
	d = newTestDriver(t, newScript().on("service update", fail("nope")))
	if err := d.Restart(context.Background(), "x"); err == nil || !strings.Contains(err.Error(), "nope") {
		t.Fatalf("got %v", err)
	}
	d = newTestDriver(t, newScript().on("service update", runErr("exec")))
	if err := d.Restart(context.Background(), "x"); err == nil {
		t.Fatal("runner error surfaces")
	}
}

func TestRetiringAServiceIsOneServiceRm(t *testing.T) {
	r := newScript()
	d := newTestDriver(t, r)
	if err := d.RemoveService(context.Background(), "dev-qits-gateway"); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(r.joined(), []string{"service rm dev-qits-gateway"}) {
		t.Fatalf("calls %v", r.joined())
	}
}

func TestRetiringAnAbsentServiceIsNotAFailure(t *testing.T) {
	for _, msg := range []string{"Error: No such service: x", "service x not found"} {
		d := newTestDriver(t, newScript().on("service rm", fail(msg)))
		if err := d.RemoveService(context.Background(), "x"); err != nil {
			t.Errorf("%q: %v", msg, err)
		}
	}
}

func TestAServiceRmTheDaemonRefusesIsAnError(t *testing.T) {
	// The last two are a docker that cannot be reached, which is no word that the service is gone.
	for _, msg := range []string{"rpc error: code = Unavailable", "dial tcp: lookup docker: no such host", "dial unix /var/run/docker.sock: connect: no such file or directory"} {
		d := newTestDriver(t, newScript().on("service rm", fail(msg)))
		if err := d.RemoveService(context.Background(), "x"); err == nil || !strings.Contains(err.Error(), msg) {
			t.Fatalf("%q: got %v", msg, err)
		}
	}
	d := newTestDriver(t, newScript().on("service rm", runErr("exec")))
	if err := d.RemoveService(context.Background(), "x"); err == nil {
		t.Fatal("runner error surfaces")
	}
}

func TestTheDeployerNeverRemovesItself(t *testing.T) {
	r := newScript().on(selfInspect+"me", ok("qits_dev-qits-deployments"))
	d := newTestDriver(t, r)
	asSelf(t, "me")
	err := d.RemoveService(context.Background(), "dev-qits-deployments")
	if err == nil || !strings.Contains(err.Error(), "refusing to remove own service") {
		t.Fatalf("got %v", err)
	}
	if r.count("service rm") != 0 {
		t.Fatal("nothing removed")
	}
}

// --- LabelledServices / AttachedNetworks ----------------------------------------------------------

func TestTheRouteTablesReadEveryLabelOfEveryDeployedServiceInOneInspect(t *testing.T) {
	r := newScript().
		on("service ls -q", ok("id1\nid2\nid3\n")).
		on("service inspect", ok("dev-a\t{\"qits.platform.deployments.app-name\":\"a\"}\n"+
			"dev-b\tnull\n\n"+
			"dev-c\t{}\n"))
	d := newTestDriver(t, r)
	got, found := d.LabelledServices(context.Background())
	if !found || len(got) != 3 {
		t.Fatalf("got %+v %v", got, found)
	}
	if got[0].Service != "dev-a" || got[0].Label(domain.LabelAppName) != "a" {
		t.Fatalf("dev-a: %+v", got[0])
	}
	if got[1].Service != "dev-b" || len(got[1].Labels) != 0 || got[2].Service != "dev-c" {
		t.Fatalf("unlabelled services: %+v", got[1:])
	}
	ins := r.only(t, "service inspect")
	if !slices.Equal(ins[len(ins)-3:], []string{"id1", "id2", "id3"}) {
		t.Fatalf("one inspect over every id: %v", ins)
	}
}

func TestARuntimeThatCannotAnswerBuildsNoRouteTableRatherThanAnEmptyOne(t *testing.T) {
	d := newTestDriver(t, newScript().on("service ls", fail("daemon down")))
	if _, found := d.LabelledServices(context.Background()); found {
		t.Fatal("ls failure")
	}
	d = newTestDriver(t, newScript().on("service ls", ok("id1")).on("service inspect", fail("x")))
	if _, found := d.LabelledServices(context.Background()); found {
		t.Fatal("inspect failure")
	}
	d = newTestDriver(t, newScript().on("service ls", ok("\n")))
	got, found := d.LabelledServices(context.Background())
	if !found || got == nil || len(got) != 0 {
		t.Fatalf("no services is an empty, answered table: %v %v", got, found)
	}
}

// A service left out of the listing would look removed to whoever cleans up after it (qits-4362).
func TestAListingThatCannotBeReadInFullIsNoListing(t *testing.T) {
	const a = "dev-a\t{\"k\":\"v\"}\n"
	for what, answer := range map[string]scriptResult{
		"a line without labels":     ok(a + "dev-b\n"),
		"a line without a name":     ok(a + "\t{}\n"),
		"cut labels":                ok(a + "dev-b\t{\"k\":\"v"),
		"empty labels":              ok(a + "dev-b\t\n"),
		"labels that are no labels": ok(a + "dev-b\t[\"k\"]\n"),
		"a service left out":        ok(a),
		"no output":                 ok(""),
		"a line too many":           ok(a + "dev-b\t{}\ndev-c\t{}\n"),
		"another error for one":     {res: CmdResult{ExitCode: 1, Stdout: a, Stderr: "Error response from daemon: rpc error: deadline\n"}},
		"an error beside them all":  {res: CmdResult{ExitCode: 1, Stdout: a + "dev-b\t{}\n", Stderr: "template: boom\n"}},
		"an unknown one missing":    {res: CmdResult{ExitCode: 1, Stdout: a, Stderr: "no such service: id9\n"}},
		"one gone and one garbled":  {res: CmdResult{ExitCode: 1, Stdout: "dev-a\n", Stderr: "no such service: id2\n"}},
	} {
		d := newTestDriver(t, newScript().on("service ls", ok("id1\nid2\n")).on("service inspect", answer))
		if got, found := d.LabelledServices(context.Background()); found {
			t.Errorf("%s was read as %+v", what, got)
		}
	}
}

// docker lists the others, names the one that is gone and exits 1. The CLI words it
// either way; 29.10.2 leaves the "Error: " out.
func TestAServiceRemovedWhileTheListingIsReadIsLeftOut(t *testing.T) {
	for _, stderr := range []string{"Error: no such service: id2\n", "no such service: id2\n"} {
		gone := scriptResult{res: CmdResult{ExitCode: 1, Stdout: "dev-a\tnull\ndev-c\t{\"k\":\"v\"}\n", Stderr: stderr}}
		d := newTestDriver(t, newScript().on("service ls", ok("id1\nid2\nid3\n")).on("service inspect", gone))
		got, found := d.LabelledServices(context.Background())
		if !found || len(got) != 2 || got[0].Service != "dev-a" || got[1].Service != "dev-c" || got[1].Label("k") != "v" {
			t.Errorf("%q: %+v %v", stderr, got, found)
		}
	}
}

func TestTheNetworkCheckReadsEveryAttachedNetworkByName(t *testing.T) {
	r := newScript().
		on("service inspect --format {{range .Spec.TaskTemplate.Networks}}{{.Target}}\n{{end}} dev-a", ok("n1\nn2\nn3\n")).
		on("service inspect --format {{range .Spec.TaskTemplate.Networks}}{{.Target}}\n{{end}} dev-b", ok("n1\n")).
		on(netsQuery+"dev-c", ok("n1\nn4\n")).
		on("service inspect", fail("no such service")).
		on("network inspect --format {{.Name}} n1", ok("qits-net\n")).
		on("network inspect --format {{.Name}} n2", ok("ingress\n")).
		on("network inspect --format {{.Name}} n3", fail("Error response from daemon: network n3 not found\n")).
		on("network inspect --format {{.Name}} n4", fail("Error response from daemon: rpc error: context deadline exceeded\n"))
	d := newTestDriver(t, r)
	got := d.AttachedNetworks(context.Background(), []string{"dev-a", "dev-b", "dev-c", "dev-gone"})
	if len(got) != 2 { // neither dev-c nor dev-gone
		t.Fatalf("a service whose networks cannot be read is left out: %v", got)
	}
	// n3 no longer exists: it has no name, so it stays under its id.
	if !got["dev-a"]["qits-net"] || got["dev-a"]["ingress"] || !got["dev-a"]["n3"] || len(got["dev-a"]) != 2 {
		t.Fatalf("dev-a: %v", got["dev-a"])
	}
	if !got["dev-b"]["qits-net"] || len(got["dev-b"]) != 1 {
		t.Fatalf("dev-b: %v", got["dev-b"])
	}
	if r.count("network inspect --format {{.Name}} n1") != 1 {
		t.Fatal("a network id is resolved once")
	}
}

// --- InspectEnv / ParseServiceEnv / InspectDNS ----------------------------------------------------

func TestTheLiveEnvironmentReadsAPemBundleAsOneVariable(t *testing.T) {
	pem := "-----BEGIN CERTIFICATE-----\nAAA\n-----END CERTIFICATE-----\n-----BEGIN CERTIFICATE-----\nBBB\n-----END CERTIFICATE-----"
	r := newScript().on("service inspect", ok("QITS_DOMAIN=wohlben.eu\nQITS_TRUST_ANCHORS="+pem+"\nFOO=bar\n\n"))
	d := newTestDriver(t, r)
	env, found := d.InspectEnv(context.Background(), "dev-a")
	if !found || env["QITS_DOMAIN"] != "wohlben.eu" || env["FOO"] != "bar" {
		t.Fatalf("got %v %v", env, found)
	}
	if !strings.HasPrefix(env["QITS_TRUST_ANCHORS"], "-----BEGIN CERTIFICATE-----\nAAA\n-----END CERTIFICATE-----") {
		t.Fatalf("PEM: %q", env["QITS_TRUST_ANCHORS"])
	}
	if !strings.Contains(env["QITS_TRUST_ANCHORS"], "BBB") {
		t.Fatalf("the whole bundle is one variable: %q", env["QITS_TRUST_ANCHORS"])
	}
	mustContain(t, r.calls[0].args, "--format", "{{range .Spec.TaskTemplate.ContainerSpec.Env}}{{println .}}{{end}}", "dev-a")

	d = newTestDriver(t, newScript().on("service inspect", fail("no such service")))
	if _, found := d.InspectEnv(context.Background(), "x"); found {
		t.Fatal("an environment that cannot be read is not answered")
	}
}

func TestTheLiveEnvironmentJoinsAWrappedValue(t *testing.T) {
	env := ParseServiceEnv("A=first\nsecond line\n=orphan\nB=2")
	if env["A"] != "first\nsecond line\n=orphan" || env["B"] != "2" {
		t.Fatalf("got %q", env)
	}
	if got := ParseServiceEnv("\nno-key-line\n"); len(got) != 0 {
		t.Fatalf("a continuation with no variable before it is dropped: %v", got)
	}
}

func TestInspectDNSReadsTheLiveNameservers(t *testing.T) {
	cases := []struct {
		res   scriptResult
		want  []string
		found bool
	}{
		{ok(`{"Nameservers":["10.231.0.5","1.1.1.1"]}`), []string{"10.231.0.5", "1.1.1.1"}, true},
		{ok("null\n"), nil, true},
		{ok(""), nil, true},
		{ok("{not json"), nil, false},
		{fail("no such service"), nil, false},
	}
	for _, c := range cases {
		d := newTestDriver(t, newScript().on("service inspect", c.res))
		got, found := d.InspectDNS(context.Background(), "x")
		if found != c.found || !slices.Equal(got, c.want) {
			t.Errorf("%+v: got %v %v", c.res, got, found)
		}
	}
}

// --- Networks -------------------------------------------------------------------------------------

func TestAnOverlayIsAttachableSoPlainContainersKeepWorkingOnIt(t *testing.T) {
	r := newScript().on("network inspect", fail("no such network"))
	d := newTestDriver(t, r)
	if err := d.EnsureNetwork(context.Background(), topology.NetworkInfo{Name: "qits-net"}); err != nil {
		t.Fatal(err)
	}
	create := r.only(t, "network create")
	if !slices.Equal(create, []string{"network", "create", "-d", "overlay", "--attachable",
		"--label", domain.LabelNetwork + "=bundle", "qits-net"}) {
		t.Fatalf("the flat network's create argv is unchanged: %v", create)
	}
}

func TestAnApplicationNetworkCarriesItsEnvironmentAndApplication(t *testing.T) {
	r := newScript().on("network inspect", fail("no such network"))
	d := newTestDriver(t, r)
	app := "qits-ci"
	if err := d.EnsureNetwork(context.Background(), topology.NetworkInfo{Name: "dev-qits-ci", Kind: "application", EnvironmentID: "env-1", AppName: &app}); err != nil {
		t.Fatal(err)
	}
	create := r.only(t, "network create")
	if !slices.Equal(create, []string{"network", "create", "-d", "overlay", "--attachable",
		"--label", domain.LabelNetwork + "=application",
		"--label", domain.LabelEnvironment + "=env-1",
		"--label", domain.LabelAppName + "=qits-ci", "dev-qits-ci"}) {
		t.Fatalf("argv %v", create)
	}
}

func TestThePrivateOverlayIsCreatedEncryptedAttachableAndOnItsFixedSubnet(t *testing.T) {
	r := newScript().on("network inspect", fail("no such network"))
	d := newTestDriver(t, r)
	if err := d.EnsureNetwork(context.Background(), topology.NetworkInfo{Name: "qits-private", EnvironmentID: "ignored"}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(r.only(t, "network create"), []string{"network", "create", "-d", "overlay", "--attachable",
		"--opt", "encrypted", "--subnet", "10.231.0.0/20", "--label", domain.LabelNetwork + "=private", "qits-private"}) {
		t.Fatalf("argv %v", r.calls[1].args)
	}

	r = newScript().on("network inspect", fail("no such network"))
	d = newTestDriver(t, r)
	d.Cfg.PrivateNetworkSubnet = ""
	if err := d.EnsureNetwork(context.Background(), topology.NetworkInfo{Name: "qits-private"}); err != nil {
		t.Fatal(err)
	}
	mustNotContain(t, r.only(t, "network create"), "--subnet")
}

func TestANetworkThatExistsIsNotCreatedAgain(t *testing.T) {
	r := newScript().on("network inspect", ok("abc\n"))
	d := newTestDriver(t, r)
	if err := d.EnsureNetwork(context.Background(), topology.NetworkInfo{Name: "qits-net"}); err != nil {
		t.Fatal(err)
	}
	if r.count("network create") != 0 {
		t.Fatal("no create")
	}
}

func TestANetworkCreateRaceIsNotAFailureButARefusalIs(t *testing.T) {
	d := newTestDriver(t, newScript().on("network inspect", fail("")).on("network create", fail("network with name qits-net already exists")))
	if err := d.EnsureNetwork(context.Background(), topology.NetworkInfo{Name: "qits-net"}); err != nil {
		t.Fatal(err)
	}
	d = newTestDriver(t, newScript().on("network inspect", fail("")).on("network create", fail("pool overlaps")))
	if err := d.EnsureNetwork(context.Background(), topology.NetworkInfo{Name: "qits-net"}); err == nil || !strings.Contains(err.Error(), "pool overlaps") {
		t.Fatalf("got %v", err)
	}
	d = newTestDriver(t, newScript().on("network inspect", fail("")).on("network create", runErr("exec")))
	if err := d.EnsureNetwork(context.Background(), topology.NetworkInfo{Name: "qits-net"}); err == nil {
		t.Fatal("runner error surfaces")
	}
}

func TestOnlyTheManagedNetworksAreListed(t *testing.T) {
	r := newScript().on("network ls", ok(
		"qits-net|"+domain.LabelNetwork+"=bundle\n"+
			"dev-qits-ci|"+domain.LabelEnvironment+"=env-1,"+domain.LabelNetwork+"=application,"+domain.LabelAppName+"=qits-ci,junk\n"+
			"\nbare\n"))
	d := newTestDriver(t, r)
	nets, err := d.Networks(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(nets) != 3 || nets[0].Name != "qits-net" || nets[0].Kind != "bundle" || nets[0].AppName != nil {
		t.Fatalf("got %+v", nets)
	}
	if nets[1].EnvironmentID != "env-1" || nets[1].Kind != "application" || nets[1].AppName == nil || *nets[1].AppName != "qits-ci" {
		t.Fatalf("app network: %+v", nets[1])
	}
	if nets[2].Name != "bare" {
		t.Fatalf("bare: %+v", nets[2])
	}
	mustContain(t, r.calls[0].args, "--filter", "label="+domain.LabelNetwork)

	d = newTestDriver(t, newScript().on("network ls", fail("down")))
	if _, err := d.Networks(context.Background()); err == nil {
		t.Fatal("exit failure")
	}
	d = newTestDriver(t, newScript().on("network ls", runErr("exec")))
	if _, err := d.Networks(context.Background()); err == nil {
		t.Fatal("runner failure")
	}
}

func TestANetworkIsRemovableASecondAfterItsServicesGoSoTheRemovalRetries(t *testing.T) {
	r := newScript().on("network rm", fail("network qits-x has active endpoints"), fail("network qits-x has active endpoints"), ok(""))
	d := newTestDriver(t, r)
	if err := d.RemoveNetwork(context.Background(), "qits-x"); err != nil {
		t.Fatal(err)
	}
	if r.count("network rm") != 3 {
		t.Fatalf("calls %v", r.joined())
	}
}

func TestANetworkNobodyHasIsNotRetriedAtAll(t *testing.T) {
	r := newScript().on("network rm", fail("Error: No such network: qits-x"))
	d := newTestDriver(t, r)
	if err := d.RemoveNetwork(context.Background(), "qits-x"); err != nil {
		t.Fatal(err)
	}
	if r.count("network rm") != 1 {
		t.Fatalf("calls %v", r.joined())
	}
}

func TestANetworkThatNeverFreesFailsAfterFiveAttempts(t *testing.T) {
	r := newScript().on("network rm", fail("has active endpoints"))
	d := newTestDriver(t, r)
	err := d.RemoveNetwork(context.Background(), "qits-x")
	if err == nil || !strings.Contains(err.Error(), "has active endpoints") || r.count("network rm") != 5 {
		t.Fatalf("got %v after %d", err, r.count("network rm"))
	}
	d = newTestDriver(t, newScript().on("network rm", fail("dial tcp: lookup docker: no such host")))
	if err := d.RemoveNetwork(context.Background(), "qits-x"); err == nil {
		t.Fatal("a docker that cannot be reached does not say that the network is gone")
	}
	r = newScript().on("network rm", runErr("exec"))
	d = newTestDriver(t, r)
	if err := d.RemoveNetwork(context.Background(), "qits-x"); err == nil || err.Error() != "exec" {
		t.Fatalf("got %v", err)
	}
}

func TestANetworkRemovalStopsWhenTheContextEnds(t *testing.T) {
	d := newTestDriver(t, newScript().on("network rm", fail("has active endpoints")))
	networkRemoveRetryDelay = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := d.RemoveNetwork(ctx, "qits-x"); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
}

func TestAnEnvironmentTeardownReapsByTheEnvironmentLabelAndNothingElse(t *testing.T) {
	r := newScript().on("service ls", ok("s1\ns2\n"))
	d := newTestDriver(t, r)
	if err := d.RemoveEnvironmentContainers(context.Background(), "env-1"); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(r.joined(), []string{
		"service ls --filter label=" + domain.LabelEnvironment + "=env-1 --format {{.Name}}",
		"service rm s1",
		"service rm s2",
	}) {
		t.Fatalf("calls %v", r.joined())
	}
}

func TestAnEnvironmentTeardownToleratesNothingToReapAndReportsFailures(t *testing.T) {
	r := newScript().on("service ls", ok(""))
	d := newTestDriver(t, r)
	if err := d.RemoveEnvironmentContainers(context.Background(), "env-1"); err != nil || r.count("service rm") != 0 {
		t.Fatalf("nothing to reap: %v %v", err, r.joined())
	}
	cases := []struct {
		r       *scriptRunner
		wantErr bool
	}{
		{newScript().on("service ls", runErr("exec")), true},
		{newScript().on("service ls", fail("down")), true},
		{newScript().on("service ls", ok("s1")).on("service rm", runErr("exec")), true},
		{newScript().on("service ls", ok("s1")).on("service rm", fail("rpc error")), true},
		{newScript().on("service ls", ok("s1")).on("service rm", fail("no such service: s1")), false},
		// qits-4799: a docker that cannot be reached does not say that the service is gone, and one
		// service that is gone says nothing about the next.
		{newScript().on("service ls", ok("s1")).on("service rm", fail("dial tcp: lookup docker: no such host")), true},
		{newScript().on("service ls", ok("s1\ns2")).on("service rm", fail("no such service: s1"), fail("rpc error")), true},
	}
	for i, c := range cases {
		d := newTestDriver(t, c.r)
		if err := d.RemoveEnvironmentContainers(context.Background(), "env-1"); (err != nil) != c.wantErr {
			t.Errorf("case %d: err %v", i, err)
		}
	}
	if err := d.DetachPlatformPlane(context.Background(), []string{"x"}); err != nil {
		t.Fatal(err)
	}
}

// --- small helpers -------------------------------------------------------------------------------

func TestKeptWhenUnstatedIsTheUpdatesOwnExemption(t *testing.T) {
	for _, k := range []string{
		"QITS_ENVIRONMENT", "QITS_APPLICATION", "QITS_VARIANT", "QITS_DOMAIN", "QITS_TRUST_ANCHORS",
		"QITS_PUBLIC_CLAIM_TABLE", "OTEL_RESOURCE_ATTRIBUTES", "QUARKUS_OTEL_RESOURCE_ATTRIBUTES",
		"OTEL_SERVICE_NAME", "QUARKUS_OTEL_SERVICE_NAME", "QITS_RESOURCE_DB_URL", "QITS_RESOURCE_IDP_CLIENT_ID",
	} {
		if !KeptByDeployer(k) {
			t.Errorf("%s must be kept", k)
		}
	}
	for _, k := range []string{"QITS_RESOURCE_DB_MOVE", "CUSTOM", "QITS_TLS_CERT_FILE"} {
		if KeptByDeployer(k) {
			t.Errorf("%s must not be kept", k)
		}
	}
}

func TestTheNavigationLabelIsSlotLabelPositionAndSubpath(t *testing.T) {
	got := formatNavigationLabel([]spec.NavigationEntry{
		{Slot: "main", Label: "CI", Position: 10},
		{Slot: "admin", Label: "Builds", Position: 2, Subpath: "/builds"},
	})
	if got != "main.CI:10,admin.Builds:2=/builds" {
		t.Fatalf("got %q", got)
	}
	if formatNavigationLabel(nil) != "" {
		t.Fatal("empty")
	}
}

func TestAResolverIsDeclaredOrNamedInTheList(t *testing.T) {
	list := []string{"qits-dns"}
	if !isResolverApp("qits-dns", false, list) || !isResolverApp("custom", true, list) || isResolverApp("qits-ci", false, list) {
		t.Fatal("resolver classification")
	}
}

func TestSocketGIDReadsTheGroupOfThePath(t *testing.T) {
	p := filepath.Join(t.TempDir(), "sock")
	if err := os.WriteFile(p, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	gid, found := socketGID(p)
	if !found || gid != strconv.Itoa(os.Getgid()) {
		t.Fatalf("got %q %v", gid, found)
	}
	if _, found := socketGID(filepath.Join(t.TempDir(), "absent")); found {
		t.Fatal("a socket that cannot be read adds no group")
	}
}

func TestAGraceIsSpelledTheWayDockerReadsIt(t *testing.T) {
	cases := map[time.Duration]string{
		30 * time.Second:        "30s",
		570 * time.Second:       "570s",
		time.Hour:               "3600s",
		1500 * time.Millisecond: "1.5s",
		0:                       "0s",
	}
	for d, want := range cases {
		if got := formatDockerDuration(d); got != want {
			t.Errorf("%v: got %q want %q", d, got, want)
		}
	}
}

func TestPublishedPortsReadsEveryServiceOrSaysThatItCannot(t *testing.T) {
	const two = `{"Mode":"vip","Ports":[{"Protocol":"udp","TargetPort":1,"PublishedPort":47812,"PublishMode":"host"}]}` + "\tdev-gw\tenv-1\tgw\n" + `{"Mode":"vip"}` + "\tother\t\t\nnull\tthird\t\t\n"
	for _, c := range []struct {
		name string
		ls   scriptResult
		res  scriptResult
		want []PublishedPort
		ok   bool
	}{
		{"every service", ok("a\nb\nc\n"), ok(two), []PublishedPort{{Service: "dev-gw", EnvironmentID: "env-1", Application: "gw", Port: "47812/udp"}}, true},
		{"no service", ok(""), fail("unasked"), nil, true},
		{"no listing", fail("down"), ok(two), nil, false},
		{"one gone", ok("a\n"), fail("no such service: a"), nil, false},
		{"not understood", ok("a\n"), ok("what\n"), nil, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newScript().on("service ls -q", c.ls).on("service inspect", c.res)
			got, answered := NewDriver(DefaultConfig(), s).PublishedPorts(context.Background())
			if answered != c.ok || !slices.Equal(got, c.want) {
				t.Fatalf("%+v %v", got, answered)
			}
		})
	}
}
