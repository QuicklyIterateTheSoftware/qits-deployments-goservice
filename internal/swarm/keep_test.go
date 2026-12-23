package swarm

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

// --- the fingerprint ------------------------------------------------------------------------------

func TestTheFingerprintLeavesOutTheDeploymentTheCommitAndTheImage(t *testing.T) {
	d := newTestDriver(t, newScript())
	a := baseSpec()
	b := baseSpec()
	b.DeploymentID, b.CommitSha, b.ImageRef = "another-dep", "fedcba9", "registry.qits.test/qits/qits-gateway@sha256:"+strings.Repeat("b", 64)
	if d.SpecHash(a, nil) != d.SpecHash(b, nil) {
		t.Fatal("two releases that differ only by deployment, commit and image ref must fingerprint the same")
	}
	if len(d.SpecHash(a, nil)) != 64 {
		t.Fatalf("a sha256 in hex, got %q", d.SpecHash(a, nil))
	}
}

func TestEveryOtherChangeOfTheSpecChangesTheFingerprint(t *testing.T) {
	d := newTestDriver(t, newScript())
	base := d.SpecHash(baseSpec(), nil)
	changes := map[string]func(*ServiceSpec){
		"a setting": func(s *ServiceSpec) { s.ExtraEnv = map[string]string{"QITS_FEATURE": "on"} },
		"a secret value": func(s *ServiceSpec) {
			s.ExtraEnv = map[string]string{"API_TOKEN": "2"}
			s.SecretEnvKeys = []string{"API_TOKEN"}
		},
		"a resource": func(s *ServiceSpec) {
			s.Resources = []ResourceBinding{{Name: "db", Values: map[string]string{"PASSWORD": "x"}}}
		},
		"the memory":   func(s *ServiceSpec) { s.Memory = "512M" },
		"the replicas": func(s *ServiceSpec) { s.Replicas = 2 },
		"a volume": func(s *ServiceSpec) {
			s.Volumes = []spec.VolumeSpec{{Name: "data", Target: "/data", Scope: spec.VolumeShared}}
		},
		"a bind":          func(s *ServiceSpec) { s.Binds = []spec.BindSpec{{Source: "/srv", Target: "/srv"}} },
		"a port":          func(s *ServiceSpec) { s.Publishes = []spec.PublishSpec{{Published: "443", Target: 8443}} },
		"a capability":    func(s *ServiceSpec) { s.CapAdd = []string{"NET_ADMIN"} },
		"the health cmd":  func(s *ServiceSpec) { s.HealthCmd = "true" },
		"the order":       func(s *ServiceSpec) { s.UpdateOrder = spec.UpdateOrderStopFirst },
		"a route":         func(s *ServiceSpec) { s.Routing.Routes = []string{"/gw"} },
		"the certificate": func(s *ServiceSpec) { s.CertificateSerial = "01"; s.Access.TLS = spec.TLSWildcard },
		"the grace":       func(s *ServiceSpec) { s.StopGracePeriod = time.Minute },
	}
	for name, change := range changes {
		s := baseSpec()
		change(&s)
		if d.SpecHash(s, nil) == base {
			t.Errorf("%s must change the fingerprint", name)
		}
	}
	if d.SpecHash(baseSpec(), []string{"10.231.0.2"}) == base {
		t.Error("the DNS servers must change the fingerprint")
	}
}

func TestEveryApplyWritesTheFingerprintOnTheServiceAlone(t *testing.T) {
	r := absentService(newScript(), "dev-qits-gateway").on(idQuery+"qits_dev-qits-gateway", fail("Error: no such service"))
	d := newTestDriver(t, r)
	s := baseSpec()
	if _, err := d.Apply(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	argv := r.only(t, "service create")
	want := domain.LabelSpecHash + "=" + d.SpecHash(s, nil)
	mustContain(t, argv, "--label", want)
	mustNotContain(t, argv, "--container-label", want)

	r2 := liveService(newScript(), "dev-qits-gateway", "", "", "", "qits-net")
	d2 := newTestDriver(t, r2)
	if _, err := d2.Apply(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	up := r2.only(t, "service update")
	mustContain(t, up, "--label-add", want)
	mustContain(t, up, "--label-rm", domain.LabelTaskDeployment)
	mustNotContain(t, up, "--container-label-add", want)
}

// --- keeping the task ---------------------------------------------------------------------------

const (
	keepQuery   = "service inspect --format " // + keepStateFormat
	runningRepo = "registry.qits.test/qits/qits-gateway"
)

var runningDigest = runningRepo + "@sha256:" + strings.Repeat("a", 64)

const inspectKey = "image inspect --format {{json .RootFS.Layers}}|{{json .Config}}|{{.Os}}|{{.Architecture}}|{{.Variant}} "

// inspectOf is what docker prints for an image of the given layers and Env.
func inspectOf(layer, env string) string {
	return `["sha256:` + layer + `"]|{"Env":["` + env + `"],"Cmd":["run"]}|linux|amd64|` + "\n"
}

// keptService scripts a converged service of deployment old whose task runs, and the new tag's
// local image under digest.
func keptService(t *testing.T, liveImage, hash, updateState, newInspect, liveInspect string) (*scriptRunner, *Driver, ServiceSpec) {
	t.Helper()
	r := newScript()
	d := newTestDriver(t, r)
	s := baseSpec()
	s.DeploymentID = "new-dep"
	s.ImageRef = runningRepo + ":1.1.0"
	if hash == "current" {
		hash = d.SpecHash(s, nil)
	}
	r.on(keepQuery+keepStateFormat+" dev-qits-gateway", ok(liveImage+"|"+updateState+"|old-dep||"+hash+"\n")).
		on(inspectKey+s.ImageRef, inspectResult(newInspect)).
		on(inspectKey+liveImage, inspectResult(liveInspect)).
		on("service ps dev-qits-gateway", ok("task-1\n")).
		on("inspect --type task", ok("running|old-dep\n"))
	return r, d, s
}

func inspectResult(out string) scriptResult {
	if out == "" {
		return fail("No such image")
	}
	return ok(out)
}

var same = inspectOf(strings.Repeat("1", 64), "A=1")

func TestAReleaseOfTheSameImageAndSpecKeepsTheTaskAndMovesTheServiceLabelOnly(t *testing.T) {
	for name, live := range map[string]string{
		"stop-first, pinned by digest": runningRepo + "@sha256:" + strings.Repeat("a", 64),
		"start-first, by tag":          runningRepo + ":1.0.0",
		"tag and digest":               runningRepo + ":1.0.0@sha256:" + strings.Repeat("a", 64),
	} {
		t.Run(name, func(t *testing.T) {
			r, d, s := keptService(t, live, "current", "completed", same, same)
			prev, kept := d.KeepRunning(context.Background(), s)
			if !kept || prev != "old-dep" {
				t.Fatalf("kept=%v previous=%q, want the task of old-dep kept", kept, prev)
			}
			up := r.only(t, "service update")
			want := []string{"service", "update", "--detach", "--no-resolve-image",
				"--label-add", domain.LabelDeployment + "=new-dep",
				"--label-add", domain.LabelTaskDeployment + "=old-dep", "dev-qits-gateway"}
			if !slices.Equal(up, want) {
				t.Fatalf("relabel\n got %q\nwant %q", up, want)
			}
		})
	}
}

func TestAnyDifferenceAppliesTheRelease(t *testing.T) {
	cases := map[string]struct{ hash, state, newInspect, liveInspect string }{
		"another spec":         {"0000", "completed", same, same},
		"no fingerprint yet":   {"", "completed", same, same},
		"other layers":         {"current", "completed", inspectOf(strings.Repeat("2", 64), "A=1"), same},
		"another config":       {"current", "completed", inspectOf(strings.Repeat("1", 64), "A=2"), same},
		"an image not pulled":  {"current", "completed", "", same},
		"a running image gone": {"current", "completed", same, ""},
		"an update under way":  {"current", "updating", same, same},
		"a paused update":      {"current", "paused", same, same},
		"a rolled back update": {"current", "rollback_completed", same, same},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			r, d, s := keptService(t, runningRepo+":1.0.0", c.hash, c.state, c.newInspect, c.liveInspect)
			if _, kept := d.KeepRunning(context.Background(), s); kept {
				t.Fatal("kept a task the release changes")
			}
			if n := r.count("service update"); n != 0 {
				t.Fatalf("%d updates for a release that is applied instead", n)
			}
		})
	}
}

func TestAServiceCarryingAResourceTheReleaseNoLongerDeclaresIsAppliedToLoseIt(t *testing.T) {
	const envQuery = "service inspect --format {{range .Spec.TaskTemplate.ContainerSpec.Env}}{{println .}}{{end}} dev-qits-gateway"
	for name, c := range map[string]struct {
		env  scriptResult
		kept bool
	}{
		"a leftover idp client":            {ok("QITS_APPLICATION=qits-gateway\nQITS_RESOURCE_IDP_CLIENT_ID=c\n"), false},
		"an environment it cannot read":    {fail("No such service"), false},
		"only the certificate's serial":    {ok("QITS_APPLICATION=qits-gateway\nQITS_RESOURCE_CERTIFICATE_SERIAL=0a\n"), true},
		"nothing but what the spec states": {ok("QITS_APPLICATION=qits-gateway\n"), true},
	} {
		t.Run(name, func(t *testing.T) {
			r, d, s := keptService(t, runningDigest, "current", "completed", same, same)
			r.rules = append([]*scriptRule{{prefix: envQuery, results: []scriptResult{c.env}}}, r.rules...)
			s.ResourcesComplete = true
			if _, kept := d.KeepRunning(context.Background(), s); kept != c.kept {
				t.Fatalf("kept=%v, want %v", kept, c.kept)
			}
		})
	}
}

func TestARestoreDoesNotReadTheEnvironmentToKeepATask(t *testing.T) {
	r, d, s := keptService(t, runningDigest, "current", "completed", same, same)
	if _, kept := d.KeepRunning(context.Background(), s); !kept {
		t.Fatal("not kept")
	}
	if n := r.count("service inspect --format {{range .Spec.TaskTemplate.ContainerSpec.Env}}"); n != 0 {
		t.Fatalf("%d environment reads", n)
	}
}

func TestATaskThatIsNotRunningIsNotKept(t *testing.T) {
	r, d, s := keptService(t, runningDigest, "current", "", same, same)
	r.rules = append([]*scriptRule{{prefix: "inspect --type task", results: []scriptResult{ok("starting|old-dep\n")}}}, r.rules...)
	if _, kept := d.KeepRunning(context.Background(), s); kept {
		t.Fatal("a task that is not running cannot be kept")
	}
}

// --- whom a kept task serves --------------------------------------------------------------------

func TestAKeptTaskServesTheDeploymentTheServiceLabelNames(t *testing.T) {
	labels := "service inspect --format {{index .Spec.Labels \"" + domain.LabelDeployment + "\"}}|"
	r := newScript().
		on("service ps dev-qits-gateway", ok("task-1\n")).
		on("inspect --type task", ok("running|old-dep\n")).
		on(labels, ok("new-dep|old-dep\n"))
	d := newTestDriver(t, r)
	if !d.ServesDeployment(context.Background(), ServiceSpec{ServiceName: "dev-qits-gateway", DeploymentID: "new-dep"}) {
		t.Fatal("the task kept for new-dep serves it")
	}
	if d.ServesDeployment(context.Background(), ServiceSpec{ServiceName: "dev-qits-gateway", DeploymentID: "third-dep"}) {
		t.Fatal("a deployment the service label does not name is not served")
	}

	// A start-first update under way: the service names the new deployment, nothing kept its task.
	r2 := newScript().
		on("service ps dev-qits-gateway", ok("task-1\n")).
		on("inspect --type task", ok("running|old-dep\n")).
		on(labels, ok("new-dep|\n"))
	if newTestDriver(t, r2).ServesDeployment(context.Background(), ServiceSpec{ServiceName: "dev-qits-gateway", DeploymentID: "new-dep"}) {
		t.Fatal("a predecessor's task still running is not the new deployment's")
	}
}
