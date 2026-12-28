package deploy

// What would stop or remove the deployer's own service (qits-4769). self "" is a docker that
// answers everything but which service this process runs as.

import (
	"net/http"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
)

// startedAs is the environment a service of the tier dev is started with.
func (h *harness) startedAs(app string) {
	h.t.Setenv(domain.EnvEnvironment, "dev")
	h.t.Setenv(domain.EnvApplication, app)
}

// stops counts the calls that stop, remove or restart a service.
func (h *harness) stops() int {
	return len(h.docker.CallsLike("service", "rm")) + len(h.docker.CallsLike("service", "update"))
}

func TestALeverThatStopsTheDeployerIsRefusedWithItsReason(t *testing.T) {
	levers := map[string]func(h *harness, app string) error{
		"scale to 0": func(h *harness, app string) error {
			_, err := h.e.Scale(h.ctx, h.appID(app), ip(0), "a")
			return err
		},
		"restart": func(h *harness, app string) error { _, err := h.e.Restart(h.ctx, h.appID(app), "a"); return err },
		"retire":  func(h *harness, app string) error { _, err := h.e.Retire(h.ctx, h.appID(app), nil, "a"); return err },
	}
	for _, c := range []struct {
		name, app, self, started string
		status                   int // 0 is accepted
		msg                      string
	}{
		{"the deployer", selfApp, selfSvc, selfApp, http.StatusConflict, "is this deployer's own service"},
		{"the deployer, by the seed's name", selfApp, "qits_" + selfSvc, "", http.StatusConflict, "is this deployer's own service"},
		{"the deployer while docker is silent", selfApp, "", selfApp, http.StatusConflict, "is this deployer's own service"},
		{"the deployer under an unknown name while docker is silent", selfApp, "", "", http.StatusBadGateway, "may be this deployer's own service, so nothing was done"},
		{"another application while docker is silent", "qits-x", "", selfApp, http.StatusBadGateway, "may be this deployer's own service, so nothing was done"},
		{"another application", "qits-x", selfSvc, selfApp, 0, ""},
		{"a leftover of the old name", "qits-deployments", selfSvc, selfApp, 0, ""},
	} {
		for lever, pull := range levers {
			t.Run(lever+", "+c.name, func(t *testing.T) {
				h := newHarness(t)
				h.startedAs(c.started)
				h.docker.Self = c.self
				row := h.served(c.app, "1.0.0")
				h.docker.Put("dev-"+c.app, &fakeSvc{Tasks: "Running", Replicas: 1})
				err := pull(h, c.app)
				h.drain()
				if c.status == 0 {
					if err != nil || h.stops() != 1 {
						t.Fatalf("%v, %d calls", err, h.stops())
					}
					if lever == "retire" && (h.docker.Service("dev-"+c.app) != nil || h.deployment(row.ID).Status != "DECOMMISSIONED") {
						t.Fatal("not retired")
					}
					return
				}
				if h.stops() != 0 {
					t.Fatal("the service was stopped")
				}
				if got := statusOf(t, err); got != c.status {
					t.Fatalf("status %d: %v", got, err)
				}
				mustContain(t, err.Error(), c.msg)
				if got := h.deployment(row.ID); got.Status != "ACTIVE" || got.Detail != nil || len(h.events.all()) != 0 {
					t.Fatalf("row %+v", got)
				}
			})
		}
	}
	// Scaling up stops nothing, so it needs no answer.
	h := newHarness(t)
	h.docker.Self = ""
	h.served(selfApp, "1.0.0")
	if _, err := h.e.Scale(h.ctx, h.appID(selfApp), ip(1), "a"); err != nil {
		t.Fatal(err)
	}
}

func TestARenameOfTheRunningDeployerIsRefusedBeforeAnythingMoves(t *testing.T) {
	for _, order := range []string{"stop-first", "start-first"} {
		for _, c := range []struct{ name, self, started, detail string }{
			{"the deployer", oldSvc, oldApp, deployerRenamedRefusal(newApp, oldApp)},
			{"the deployer while docker is silent", "", oldApp, "may be this deployer's own service, which a rename would remove, so nothing was changed"},
			{"docker is silent", "", selfApp, "may be this deployer's own service, which a rename would remove, so nothing was changed"},
			{"another application", selfSvc, selfApp, ""},
		} {
			t.Run(order+", "+c.name, func(t *testing.T) {
				h := newRenameHarness(t)
				h.startedAs(c.started)
				h.docker.Self = c.self
				body := idpOnly + "update_order: " + order + "\n"
				old := h.served(oldApp, oldVer)
				h.docker.Put(oldSvc, &fakeSvc{Image: "old", DeploymentID: old.ID, Tasks: "Running", Replicas: 1})
				d := h.deploySuccessor(newVer, body)
				h.e.RetryRetirements(h.ctx)
				if c.detail == "" {
					if d.Status != "ACTIVE" || h.docker.Service(oldSvc) != nil || h.deployment(old.ID).Status != "DECOMMISSIONED" {
						t.Fatalf("not renamed: %+v", d)
					}
					return
				}
				if h.docker.Service(oldSvc) == nil || h.docker.Service(newSvc) != nil || h.stops() != 0 {
					t.Fatalf("something moved: %v", h.docker.Calls)
				}
				if d.Status != "FAILED" || h.deployment(old.ID).Status != "ACTIVE" {
					t.Fatalf("successor %+v", d)
				}
				mustContain(t, deref(d.Detail), c.detail)
			})
		}
	}
}

// A deployment that swarm cannot apply in place removes the service and creates it again. Taken for
// another application, the deployer would remove itself and nobody would create it.
func TestADeploymentChangesNothingWhileDockerDoesNotSayWhichServiceIsTheOwn(t *testing.T) {
	deploy := func(t *testing.T, app, self string) (*harness, string) {
		h := newHarness(t)
		h.startedAs(selfApp)
		h.docker.Self = self
		h.docker.Put("dev-"+app, &fakeSvc{Image: "old", Tasks: "Running", Replicas: 1, Networks: []string{"qits-elsewhere"}})
		h.served(app, "1.0.0")
		h.spec("1.0.1", "routes: /x\n")
		h.announce(rel{app: app, version: "1.0.1"})
		row := h.deployments(app)[0]
		return h, row.Status + " " + deref(row.Detail)
	}
	for _, app := range []string{selfApp, "qits-x"} {
		h, row := deploy(t, app, "")
		if h.stops() != 0 || h.docker.Service("dev-"+app).Image != "old" {
			t.Fatalf("%s was changed: %v", app, h.docker.Calls)
		}
		if !strings.HasPrefix(row, "FAILED ") {
			t.Fatal(row)
		}
		mustContain(t, row, "dev-"+app+" was not changed, since it may be this deployer's own service")
	}
	if h, row := deploy(t, selfApp, selfSvc); !strings.HasPrefix(row, "STARTING") || len(h.docker.CallsLike("service", "rm")) != 0 {
		t.Fatalf("the deployer updates itself in place: %s", row)
	}
	if h, row := deploy(t, "qits-x", selfSvc); !strings.HasPrefix(row, "ACTIVE") || len(h.docker.CallsLike("service", "rm")) != 1 {
		t.Fatalf("another application is created again: %s", row)
	}
}

func TestDeletingAnEnvironmentNeverRemovesTheDeployer(t *testing.T) {
	for _, c := range []struct {
		name, self string
		inTier     bool // the deployer runs in the tier to delete
		status     int
	}{
		{"it holds the deployer", "dev-self", true, http.StatusConflict},
		{"docker is silent", "", true, http.StatusBadGateway},
		{"it holds other applications only", "dev-self", false, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.docker.Self = c.self
			gone := h.seedEnv("gone", false)
			tier := h.env.ID
			if c.inTier {
				tier = gone.ID
			}
			h.docker.SetScript(func(args []string) (swarmRes, bool) {
				if len(args) > 4 && args[1] == "inspect" && strings.Contains(args[3], domain.LabelEnvironment) {
					return outRes(tier), true
				}
				return swarmRes{}, false
			})
			h.docker.Put("dev-self", &fakeSvc{Tasks: "Running"})
			h.docker.Put("gone-qits-x", &fakeSvc{Tasks: "Running", Labels: map[string]string{domain.LabelEnvironment: gone.ID}})
			row := h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: "1", container: "gone-qits-x", env: &gone.ID})
			err := h.e.Topology.DeleteEnvironment(h.ctx, gone.ID)
			if c.status == 0 {
				if err != nil || len(h.docker.CallsLike("service", "rm")) != 1 || h.docker.Service("gone-qits-x") != nil {
					t.Fatalf("%v, calls %v", err, h.docker.Calls)
				}
				return
			}
			if len(h.docker.CallsLike("service", "rm"))+len(h.docker.CallsLike("network", "rm")) != 0 {
				t.Fatalf("something was removed: %v", h.docker.Calls)
			}
			if got := statusOf(t, err); got != c.status {
				t.Fatalf("status %d: %v", got, err)
			}
			if h.deployment(row.ID).Status != "ACTIVE" {
				t.Fatal("its rows were touched")
			}
		})
	}
}

// qits-4799: while a service of it may run, everything of the environment stays, and the deletion can
// be asked for again.
func TestDeletingAnEnvironmentDeletesNothingWhileAServiceMayRun(t *testing.T) {
	isService := func(verb, name string) func([]string) bool {
		return func(args []string) bool {
			return len(args) > 1 && args[0] == "service" && args[1] == verb && (name == "" || args[len(args)-1] == name)
		}
	}
	for _, c := range []struct {
		name  string
		fails func([]string) bool
		says  string
		gone  bool // the other service was removed before
	}{
		{"docker does not remove one", isService("rm", "gone-qits-y"), "rpc error: code = Unavailable", true},
		{"docker cannot be reached for one", isService("rm", "gone-qits-y"), "dial tcp: lookup docker: no such host", true},
		{"docker does not list them", isService("ls", ""), "Cannot connect to the Docker daemon", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.docker.Self = "dev-self"
			gone := h.seedEnv("gone", false)
			labels := map[string]string{domain.LabelEnvironment: gone.ID}
			h.docker.Put("dev-self", &fakeSvc{Tasks: "Running"})
			h.docker.Put("gone-qits-x", &fakeSvc{Tasks: "Running", Labels: labels})
			h.docker.Put("gone-qits-y", &fakeSvc{Tasks: "Running", Labels: labels})
			var rows []string
			for _, app := range []string{"qits-x", "qits-y"} {
				rows = append(rows, h.seedDeployment(depSeed{app: app, status: "ACTIVE", version: "1", container: "gone-" + app, env: &gone.ID}).ID)
			}
			broken := true
			h.docker.SetScript(func(args []string) (swarmRes, bool) {
				// The listing has no order of its own: qits-x is always asked for first.
				if broken && len(args) > 1 && args[0] == "service" && args[1] == "ls" && !c.fails(args) {
					return outRes("gone-qits-x\ngone-qits-y"), true
				}
				if broken && c.fails(args) {
					return failRes(c.says), true
				}
				return swarmRes{}, false
			})

			err := h.e.Topology.DeleteEnvironment(h.ctx, gone.ID)
			if got := statusOf(t, err); got != http.StatusBadGateway {
				t.Fatalf("status %d: %v", got, err)
			}
			mustContain(t, err.Error(), c.says)
			if c.gone {
				mustContain(t, err.Error(), "gone-qits-y")
			}
			if (h.docker.Service("gone-qits-x") == nil) != c.gone || h.docker.Service("gone-qits-y") == nil {
				t.Fatalf("calls %v", h.docker.Calls)
			}
			for _, id := range rows {
				if h.deployment(id).Status != "ACTIVE" {
					t.Fatal("its rows were touched")
				}
			}
			if _, err := h.e.Topology.GetEnvironment(h.ctx, gone.ID); err != nil || len(h.docker.CallsLike("network", "rm")) != 0 {
				t.Fatalf("more than services was deleted: %v, calls %v", err, h.docker.Calls)
			}

			broken = false
			if err := h.e.Topology.DeleteEnvironment(h.ctx, gone.ID); err != nil {
				t.Fatal(err)
			}
			var left int
			if err := h.pool.QueryRow(h.ctx, `SELECT count(*) FROM pd_deployment WHERE environment_id = $1`, gone.ID).Scan(&left); err != nil || left != 0 {
				t.Fatalf("%d rows are left, %v", left, err)
			}
			if _, err := h.e.Topology.GetEnvironment(h.ctx, gone.ID); err == nil || h.docker.Service("gone-qits-y") != nil || h.docker.Service("dev-self") == nil {
				t.Fatalf("%v, calls %v", err, h.docker.Calls)
			}
		})
	}
}

// After a restart the deployer's own row is its own while docker is silent too: by the name this
// process was started under. No other row is taken for it.
func TestTheStartupKnowsItsOwnRowWhileDockerIsSilent(t *testing.T) {
	t.Run("its update has no verdict in time", func(t *testing.T) {
		for app, want := range map[string]string{selfApp: "ACTIVE", "qits-x": "FAILED"} {
			h := newHarness(t)
			h.startedAs(selfApp)
			h.docker.Self = ""
			row := h.seedDeployment(depSeed{app: app, status: "STARTING", version: vNew, container: "dev-" + app})
			h.docker.Put("dev-"+app, &fakeSvc{Image: "registry/qits/" + app + ":" + vNew, DeploymentID: row.ID, Tasks: "Running",
				Replicas: 1, UpdateState: "updating", StartedAt: h.docker.Stamp()})
			h.e.SweepInFlight(h.ctx)
			waitFor(t, func() bool { h.drain(); return h.deployment(row.ID).Status != "STARTING" })
			if got := h.deployment(row.ID); got.Status != want {
				t.Fatalf("%s: row %+v", app, got)
			}
		}
	})
	t.Run("it runs another deployment", func(t *testing.T) {
		h := newHarness(t)
		h.startedAs(selfApp)
		h.docker.Self = ""
		h.spec(vNew, "routes: /x\n")
		live := h.seedDeployment(depSeed{app: selfApp, status: "ACTIVE", version: vOld, container: selfSvc})
		row := h.seedDeployment(depSeed{app: selfApp, status: "STARTING", version: vNew, container: selfSvc})
		h.seedRequest(reqSeed{app: selfApp, version: vNew, repo: "r", settled: true, depID: row.ID})
		h.docker.Put(selfSvc, &fakeSvc{Image: "registry/qits/" + selfApp + ":" + vOld, DeploymentID: live.ID, Tasks: "Running",
			UpdateState: "completed", StartedAt: h.docker.Stamp()})
		h.e.SweepInFlight(h.ctx)
		got := h.deployment(row.ID)
		if got.Status != "FAILED" || h.stops() != 0 || h.deployment(live.ID).Status != "ACTIVE" {
			t.Fatalf("row %+v", got)
		}
		mustContain(t, deref(got.Detail), "the deployer runs another deployment")
	})
}
