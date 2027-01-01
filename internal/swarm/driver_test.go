package swarm_test

import (
	"bytes"
	"context"
	"io/fs"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm/swarmtest"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

// newDriver is a driver before nodes-control, and what it logs.
func newDriver(t *testing.T) (*swarm.Driver, *swarmtest.Docker, *bytes.Buffer) {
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
	if _, err := pool.Exec(ctx, "TRUNCATE pd_service_home"); err != nil {
		t.Fatal(err)
	}
	h, err := homes.Load(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	f := swarmtest.New()
	return f.Driver(t, swarm.Config{Log: slog.New(slog.NewTextHandler(&logs, nil))}, h), f, &logs
}

func specOf(app string) swarm.ServiceSpec {
	return swarm.ServiceSpec{
		ServiceName: "dev-" + app, EnvironmentID: "env", EnvironmentName: "dev", ApplicationID: "env:" + app, ApplicationName: app,
		DeploymentID: "dep-2", ImageRef: "registry.qits.wohlben.eu/qits/" + app + ":2", Exposure: spec.ExposurePublic, PlacementNetwork: "qits-net",
		ResourcesComplete: true,
	}
}

func live(app string) *swarmtest.Service {
	return &swarmtest.Service{Image: "registry.qits.wohlben.eu/qits/" + app + ":1", DeploymentID: "dep-1", Tasks: "Running 1 hour ago", Order: "start-first",
		Labels: map[string]string{domain.LabelEnvironment: "env", domain.LabelApplication: "env:" + app, domain.LabelAppName: app}}
}

func TestTheRegistrySaysWhetherAnImageIsThere(t *testing.T) {
	for name, c := range map[string]struct {
		status    int
		body      string
		want      swarm.PullStatus
		unreached bool
	}{
		"it is there":           {200, "{}", swarm.PullOK, false},
		"there is none":         {404, `{"errors":[{"code":"MANIFEST_UNKNOWN"}]}`, swarm.PullImageMissing, false},
		"no such repository":    {404, `{"errors":[{"code":"NAME_UNKNOWN"}]}`, swarm.PullImageMissing, false},
		"a 404 of another":      {404, "no such page", swarm.PullError, true},
		"no login":              {401, "", swarm.PullAuthRefused, false},
		"no permission":         {403, "", swarm.PullAuthRefused, false},
		"the registry is sick":  {500, "", swarm.PullError, true},
		"nobody is behind it":   {502, "", swarm.PullError, true},
		"it has too many calls": {429, "", swarm.PullError, true},
	} {
		t.Run(name, func(t *testing.T) {
			var asked *http.Request
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				asked = r
				w.Header().Set("Docker-Content-Digest", "sha256:abc")
				w.WriteHeader(c.status)
				_, _ = w.Write([]byte(c.body))
			}))
			defer srv.Close()
			d := swarm.NewDriver(swarm.Config{})
			d.Registry = &swarm.Registry{BaseURL: srv.URL + "/", HTTP: srv.Client(), Username: "deployer", Password: "pull-secret"}
			got := d.Pull(context.Background(), "registry.qits.wohlben.eu/qits/a:1.0.0")
			if got.Status != c.want || got.Unreached != c.unreached || (got.Digest == "sha256:abc") != (c.want == swarm.PullOK) {
				t.Fatalf("%+v", got)
			}
			if user, password, _ := asked.BasicAuth(); asked.URL.Path != "/v2/qits/a/manifests/1.0.0" || user != "deployer" || password != "pull-secret" {
				t.Fatalf("asked for %s as %s", asked.URL, user)
			}
			if strings.Contains(got.Detail, "pull-secret") {
				t.Fatal(got.Detail)
			}
		})
	}
	d := swarm.NewDriver(swarm.Config{})
	d.Registry = &swarm.Registry{BaseURL: "http://127.0.0.1:1", HTTP: http.DefaultClient}
	if got := d.Pull(context.Background(), "r/a:1"); got.Status != swarm.PullError || !got.Unreached {
		t.Fatalf("%+v", got)
	}
}

// What is not known is not "none": nobody concludes from it that a service has gone, and nothing is changed.
func TestWhatIsNotKnownConcludesAndChangesNothing(t *testing.T) {
	for name, set := range map[string]func(*swarmtest.Docker){
		"nodes-control does not answer":     func(f *swarmtest.Docker) { f.Control.Down = true },
		"the manager last said it long ago": func(f *swarmtest.Docker) { f.Control.Stale = true },
		"the manager has not said it yet":   func(f *swarmtest.Docker) { f.Control.NotYet = true },
		"its agent is too old":              func(f *swarmtest.Docker) { f.Control.OldAgent = true },
	} {
		t.Run(name, func(t *testing.T) {
			d, f, logs := newDriver(t)
			ctx := context.Background()
			f.Put("dev-a", live("a"))
			f.Put("dev-byhand", &swarmtest.Service{Image: "x", Tasks: "Running", ByHand: true})
			f.Control.Set(func() { set(f) })

			for _, service := range []string{"dev-a", "dev-byhand", "dev-gone"} {
				if d.ServiceGone(ctx, service) {
					t.Errorf("%s is taken for gone", service)
				}
				if p := d.Observe(ctx, service); !p.Unanswered || p.Healthy() {
					t.Errorf("%s is observed as %+v", service, p)
				}
			}
			for what, known := range map[string]func() bool{
				"what runs":            func() bool { _, ok := d.LabelledServices(ctx); return ok },
				"what is unmanaged":    func() bool { _, ok := d.NotAtNodes(ctx); return ok },
				"the ports":            func() bool { _, _, ok := d.PublishedPorts(ctx); return ok },
				"the image":            func() bool { _, ok := d.RunningImage(ctx, "dev-a"); return ok },
				"the replicas":         func() bool { _, ok := d.DesiredReplicas(ctx, "dev-a"); return ok },
				"the crashes":          func() bool { _, ok := d.Crashes(ctx, "dev-a", "dep-1", time.Now(), time.Now()); return ok },
				"the resolver":         func() bool { _, ok := d.ResolverDrift(ctx); return ok },
				"that a volume is not": func() bool { s, _ := d.VolumeExists(ctx, "v"); return s != swarm.VolumeUnknown },
				"that it serves":       func() bool { return d.ServesDeployment(ctx, specOf("a")) },
			} {
				if known() {
					t.Errorf("%s is said to be known", what)
				}
			}

			if _, err := d.Apply(ctx, specOf("a")); err == nil {
				t.Error("a version was applied")
			}
			if _, err := d.Apply(ctx, specOf("gone")); err == nil {
				t.Error("a service was made")
			}
			if err := d.RemoveEnvironmentContainers(ctx, "env"); err == nil {
				t.Error("an environment was removed")
			}
			if err := d.RemoveService(ctx, "dev-byhand"); err == nil {
				t.Error("a service by hand was removed")
			}
			if calls := f.Control.Called(); len(calls) != 0 {
				t.Errorf("nodes-control was asked for %q", calls)
			}
			time.Sleep(2 * swarmtest.Pace().Away)
			for range 3 {
				d.LabelledServices(ctx)
			}
			if n := strings.Count(logs.String(), "level=WARN msg=\"it is not known what runs"); n != 1 {
				t.Errorf("%d warnings: %s", n, logs)
			}

			f.Control.Set(func() {
				f.Control.Down, f.Control.Stale, f.Control.OldAgent, f.Control.NotYet = false, false, false, false
			})
			if !d.ServiceGone(ctx, "dev-gone") || d.ServiceGone(ctx, "dev-a") || !d.Observe(ctx, "dev-a").Healthy() {
				t.Error("it is not known again")
			}
			if !strings.Contains(logs.String(), "it is known again what runs") {
				t.Error("nobody is told that it is known again")
			}
		})
	}
}

// The whole is known then, and one service is not.
func TestAServiceOfWhichTheSwarmSaysNothingIsNotGone(t *testing.T) {
	d, f, _ := newDriver(t)
	svc := live("a")
	svc.Unknown = true
	f.Put("dev-a", svc)
	if p := d.Observe(context.Background(), "dev-a"); !p.Unanswered || d.ServiceGone(context.Background(), "dev-a") {
		t.Fatalf("%+v", p)
	}
}

func TestAnObservationSaysHowTheTasksGo(t *testing.T) {
	for name, c := range map[string]struct {
		change func(*swarmtest.Service)
		want   string
	}{
		"it runs":        {func(*swarmtest.Service) {}, "running/healthy"},
		"it is stopped":  {func(s *swarmtest.Service) { s.Tasks, s.Replicas = "", 0 }, "exited/unhealthy"},
		"it is starting": {func(s *swarmtest.Service) { s.Tasks, s.Replicas = "Starting 1 second ago", 1 }, "starting/unhealthy"},
		"it has failed":  {func(s *swarmtest.Service) { s.Tasks, s.Replicas = "Failed 1 second ago", 1 }, "exited/unhealthy"},
		"one of two runs": {func(s *swarmtest.Service) {
			s.Tasks, s.Replicas, s.Wanted = "Starting", 2, []swarmtest.Task{{Node: "n1", State: "running"}, {Node: "n1", State: "starting"}}
		}, "running/healthy"},
	} {
		t.Run(name, func(t *testing.T) {
			d, f, _ := newDriver(t)
			svc := live("a")
			c.change(svc)
			f.Put("dev-a", svc)
			if got := d.Observe(context.Background(), "dev-a"); got.State != c.want {
				t.Fatalf("%+v", got)
			}
		})
	}
	d, _, _ := newDriver(t)
	if p := d.Observe(context.Background(), "dev-a"); p.Gone == "" || p.Unanswered {
		t.Fatalf("%+v", p)
	}
}

// A service that nodes-control does not have is written by nobody.
func TestAServiceThatNobodyTookOverIsNotChanged(t *testing.T) {
	d, f, _ := newDriver(t)
	ctx := context.Background()
	svc := live("a")
	svc.ByHand = true
	f.Put("dev-a", svc)
	_, applied := d.Apply(ctx, specOf("a"))
	for what, err := range map[string]error{"deployed": applied, "restarted": d.Restart(ctx, "dev-a"), "scaled": d.Scale(ctx, "dev-a", 2), "removed": d.RemoveService(ctx, "dev-a")} {
		if err == nil || !strings.Contains(err.Error(), "homes move") {
			t.Errorf("it is %s: %v", what, err)
		}
	}
	if calls := f.Control.Called(); len(calls) != 0 || f.Service("dev-a") != svc {
		t.Errorf("nodes-control was asked for %q", calls)
	}
	if out, ok := d.NotAtNodes(ctx); !ok || !slices.Equal(out, []string{"dev-a"}) {
		t.Errorf("unmanaged are %q", out)
	}
}

func TestTheDeployerDoesNotStopItself(t *testing.T) {
	for _, self := range []string{"dev-self", ""} {
		d, f, _ := newDriver(t)
		ctx := context.Background()
		d.Cfg.Self = self
		f.Put("dev-self", live("self"))
		f.Put("qits_dev-self", &swarmtest.Service{Image: "x", Tasks: "Running"})
		for _, name := range []string{"dev-self", "qits_dev-self"} {
			for what, err := range map[string]error{"scaled to 0": d.Scale(ctx, name, 0), "restarted": d.Restart(ctx, name), "removed": d.RemoveService(ctx, name)} {
				if err == nil || !strings.Contains(err.Error(), "refusing") {
					t.Errorf("%s of a deployer that is %q is %s: %v", name, self, what, err)
				}
			}
		}
		if err := d.RemoveEnvironmentContainers(ctx, "env"); err == nil {
			t.Error("its environment was removed")
		}
		if calls := f.Control.Called(); len(calls) != 0 {
			t.Errorf("nodes-control was asked for %q", calls)
		}
	}
}

func TestADefinitionStatesWhatHasToStay(t *testing.T) {
	d, f, _ := newDriver(t)
	svc := live("a")
	svc.Networks, svc.Aliases = []string{"qits-net"}, []string{"dev-a", "by-hand"}
	svc.DNS = []string{"10.1.1.1"}
	svc.Labels[domain.LabelCertificateSerial] = "0A:1B"
	svc.Secrets = map[string]string{"qits-tls-a1b-crt": "qits-tls.crt", "qits-tls-a1b-key": "qits-tls.key"}
	f.Put("dev-a", svc)
	s := specOf("a")
	s.Access = swarm.AccessShape{TLS: spec.TLSWildcard, ServedHosts: []string{"a.qits.wohlben.eu"}}
	if _, err := d.Apply(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	reqs := f.Control.Defined()
	req := reqs[len(reqs)-1]
	if n := req.Networks; len(n) != 1 || n[0].Name != "qits-net" || !slices.Contains(n[0].Aliases, "by-hand") || n[0].Create == nil {
		t.Errorf("networks %+v", n)
	}
	if req.DNS == nil || !slices.Equal(req.DNS.Servers, []string{"10.1.1.1"}) {
		t.Errorf("dns %+v", req.DNS)
	}
	files := map[string]string{}
	for _, file := range req.SecretFiles {
		files[file.Secret] = file.Path
		if file.Content != nil {
			t.Errorf("%s is stated with a content that nobody gave", file.Secret)
		}
	}
	if len(files) != 2 || !maps.Equal(files, map[string]string{"qits-tls-a1b-crt": "qits-tls.crt", "qits-tls-a1b-key": "qits-tls.key"}) || req.Labels[domain.LabelCertificateSerial] != "0A:1B" {
		t.Errorf("files %q, labels %q", files, req.Labels)
	}
}

func TestAMountThatAReleaseWouldLoseRefusesIt(t *testing.T) {
	for name, c := range map[string]struct {
		change func(*swarm.ServiceSpec)
		lost   string
	}{
		"it is not declared": {func(*swarm.ServiceSpec) {}, "/data"},
		"it is retired":      {func(s *swarm.ServiceSpec) { s.RetiredMounts = []string{"/data"} }, ""},
		"it is declared": {func(s *swarm.ServiceSpec) {
			s.Volumes = []spec.VolumeSpec{{Name: "data", Target: "/data", Scope: spec.VolumePrivate}}
		}, ""},
		"what was there is put back": {func(s *swarm.ServiceSpec) { s.PutsBack = true }, ""},
	} {
		t.Run(name, func(t *testing.T) {
			d, f, _ := newDriver(t)
			svc := live("a")
			svc.Mounts = []string{"a-data|/data"}
			f.Put("dev-a", svc)
			s := specOf("a")
			c.change(&s)
			_, err := d.Apply(context.Background(), s)
			if c.lost == "" {
				if err != nil || len(f.Control.Called()) != 1 {
					t.Fatalf("%v, %q", err, f.Control.Called())
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), c.lost) || !strings.Contains(err.Error(), "retired-mounts") || len(f.Control.Called()) != 0 {
				t.Fatalf("%v, %q", err, f.Control.Called())
			}
		})
	}
}

func TestARenamedServiceMountsTheVolumeThatIsThere(t *testing.T) {
	const own, before = "new-data", "old-data"
	for name, c := range map[string]struct {
		there  []string
		script func([]string) (swarmtest.Result, bool)
		away   bool
		want   string
	}{
		"its own is there":       {there: []string{own, before}, want: own},
		"only the one before is": {there: []string{before}, want: before},
		"none is":                {want: own},
		"it is not known":        {script: func(a []string) (swarmtest.Result, bool) { return swarmtest.Fail("no answer"), a[0] == "volume" }},
		"its own is not known": {script: func(a []string) (swarmtest.Result, bool) {
			return swarmtest.Fail("no answer"), a[0] == "volume" && strings.HasSuffix(a[len(a)-1], "="+own)
		}},
		"a machine does not say it":  {away: true},
		"one is there, another away": {there: []string{own}, away: true, want: own},
	} {
		t.Run(name, func(t *testing.T) {
			d, f, _ := newDriver(t)
			f.Nodes = map[string]swarmtest.Node{"n1": {State: "ready", Availability: "active"}, "n2": {State: "ready", Availability: "active", NoAgent: c.away}}
			f.SetScript(func(args []string) (swarmtest.Result, bool) {
				if c.script != nil {
					return c.script(args)
				}
				for _, v := range c.there {
					if args[0] == "volume" && strings.HasSuffix(args[len(args)-1], "="+v) {
						return swarmtest.Out(v), true
					}
				}
				return swarmtest.Result{}, false
			})
			s := specOf("new")
			s.RenamedFrom = "old"
			s.Volumes = []spec.VolumeSpec{{Name: "data", Target: "/data", Scope: spec.VolumePrivate}}
			sources, pinned, err := d.ResolvePrivateVolumes(context.Background(), s)
			if c.want == "" {
				if err == nil || !strings.Contains(err.Error(), "nothing was deployed") {
					t.Fatalf("%q, %v", sources, err)
				}
				return
			}
			if err != nil || sources["/data"] != c.want || (len(pinned) == 1) != (c.want == before) {
				t.Fatalf("%q, pinned %q, %v", sources, pinned, err)
			}
		})
	}
}

func TestTheEvidenceIsBoundedHasNoSecretAndSaysWhereTheRestIs(t *testing.T) {
	d, f, _ := newDriver(t)
	f.Put("dev-a", live("a"))
	text := func(s string) *string { return &s }
	f.Outcome = func(string) (string, string) { return "rollback_completed", "task failed its health check" }
	f.Control.Failed = []nodescontrol.FailedTask{
		{ID: "t3", State: "failed", Error: text("exit 1 for hunter22hunter22"), Log: text(strings.Repeat("words ", 4<<10) + "\x00the last line with hunter22hunter22")},
		{ID: "t2", State: "failed", Log: text("second")},
		{ID: "t1", State: "rejected"},
	}
	s := specOf("a")
	s.ExtraEnv = map[string]string{"API_PASSWORD": "hunter22hunter22"}
	if _, err := d.Apply(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	got := d.AwaitConverged(context.Background(), s, time.Second)
	if got.Status != swarm.ConvergeRolledBack || strings.Contains(got.Detail+got.Event, "hunter22") || strings.Contains(got.Detail, "\x00") {
		t.Fatalf("%s %.300s", got.Status, got.Detail)
	}
	for _, want := range []string{"task t3: failed", "the last line", "task t2: failed\nsecond", "task t1: rejected\n(no output)", "qits swarm services show --service dev-a", "qits swarm containers logs"} {
		if !strings.Contains(got.Detail, want) {
			t.Errorf("it does not say %q", want)
		}
	}
	if len(got.Detail) > 8<<10 || strings.Contains(got.Event, "last line") {
		t.Errorf("%d bytes, and the event is %.300s", len(got.Detail), got.Event)
	}
}

// The service has no access to Docker: no program is run, no socket is dialled, and the image uses
// the shared go-service archetype (no local Dockerfile installing a Docker command).
func TestNothingInTheServiceUsesDocker(t *testing.T) {
	root := "../../"
	if _, err := os.Stat(root + "docker/Dockerfile"); !os.IsNotExist(err) {
		t.Errorf("docker/Dockerfile should not exist (uses shared go-service archetype): %v", err)
	}
	paths := []string{root + "main.go", root + ".config/qits/release.yml"}
	err := filepath.WalkDir(root+"internal", func(path string, d fs.DirEntry, err error) error {
		if err == nil && strings.HasSuffix(path, ".go") && !strings.HasSuffix(path, "_test.go") && !strings.Contains(path, "test/") {
			paths = append(paths, path)
		}
		return err
	})
	if err != nil || len(paths) < 50 {
		t.Fatalf("%d files, %v", len(paths), err)
	}
	for _, path := range paths {
		text, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, no := range []string{`"os/exec"`, "docker.sock", `"unix"`, "docker-ce-cli", "github.com/docker/"} {
			if strings.Contains(string(text), no) {
				t.Errorf("%s has %s", path, no)
			}
		}
	}
}

// One service that nothing is known of is named, and hides none of the others.
func TestOneUnknownServiceIsNamedAndNotLeftOut(t *testing.T) {
	d, f, _ := newDriver(t)
	ctx := context.Background()
	a, dark := live("a"), live("dark")
	a.Ports, dark.Unknown = []string{"9000:9000/tcp/host"}, true
	f.Put("dev-a", a)
	f.Put("dev-dark", dark)
	want := []domain.UnknownService{{Service: "dev-dark", Application: "env:dark"}}

	known, unknown, ok := d.KnownServices(ctx)
	if !ok || len(known) != 1 || known[0].Service != "dev-a" || !slices.Equal(unknown, want) {
		t.Errorf("services %+v, %+v, %v", known, unknown, ok)
	}
	if _, ok := d.LabelledServices(ctx); ok {
		t.Error("the list is said to be whole")
	}
	ports, unknown, ok := d.PublishedPorts(ctx)
	if !ok || len(ports) != 1 || ports[0].Port != "9000/tcp" || !slices.Equal(unknown, want) {
		t.Errorf("ports %+v, %+v, %v", ports, unknown, ok)
	}
	drift, ok := d.ResolverDrift(ctx)
	if !ok || len(drift.Services) != 2 || drift.Services[1].Service != "dev-dark" || drift.Services[1].Verdict != "unreadable" {
		t.Errorf("drift %+v, %v", drift, ok)
	}
	if d.ServiceGone(ctx, "dev-dark") {
		t.Error("it is taken for gone")
	}
}

func TestAnUnknownResolverIsNotReplacedByTheNextOne(t *testing.T) {
	d, f, _ := newDriver(t)
	d.Cfg.ResolverApplications = []string{"dns", "edge"}
	dns, edge := live("dns"), live("edge")
	dns.Unknown, edge.Networks, edge.Addresses = true, []string{"qits-private"}, map[string]string{"qits-private": "10.231.0.7"}
	f.Put("dev-dns", dns)
	f.Put("dev-edge", edge)
	if vip, app, ok := d.ResolverVIP(context.Background()); ok {
		t.Fatalf("%s of %s", vip, app)
	}
}
