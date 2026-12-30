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

// stops counts the calls that scale, remove or restart a service.
func (h *harness) stops() int {
	return len(h.docker.CallsLike("service", "rm")) + len(h.docker.CallsLike("service", "update")) + len(h.docker.CallsLike("service", "scale"))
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
		{"the deployer that was not told its name", selfApp, "", "", http.StatusBadGateway, "may be this deployer's own service, so nothing was done"},
		{"another application of a deployer that was not told its name", "qits-x", "", "", http.StatusBadGateway, "may be this deployer's own service, so nothing was done"},
		{"another application", "qits-x", selfSvc, selfApp, 0, ""},
		{"a leftover of the old name", "qits-deployments", selfSvc, selfApp, 0, ""},
	} {
		for lever, pull := range levers {
			t.Run(lever+", "+c.name, func(t *testing.T) {
				h := newHarness(t)
				h.startedAs(c.started)
				h.runsAs(c.self)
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
	h.runsAs("")
	h.served(selfApp, "1.0.0")
	if _, err := h.e.Scale(h.ctx, h.appID(selfApp), ip(1), "a"); err != nil {
		t.Fatal(err)
	}
}

func TestARenameOfTheRunningDeployerIsRefusedBeforeAnythingMoves(t *testing.T) {
	for _, order := range []string{"stop-first", "start-first"} {
		for _, c := range []struct{ name, self, started, detail string }{
			{"the deployer", oldSvc, oldApp, deployerRenamedRefusal(newApp, oldApp)},
			{"a deployer that was not told its name", "", "", "may be this deployer's own service, which a rename would remove, so nothing was changed"},
			{"another application", selfSvc, selfApp, ""},
		} {
			t.Run(order+", "+c.name, func(t *testing.T) {
				h := newRenameHarness(t)
				h.startedAs(c.started)
				h.runsAs(c.self)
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

// Taken for another application, the deployer could remove itself, and nobody would create it again.
func TestADeployerThatWasNotToldItsNameDeploysNothing(t *testing.T) {
	deploy := func(t *testing.T, app, self string) (*harness, string) {
		h := newHarness(t)
		h.startedAs("")
		h.runsAs(self)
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
}

func TestDeletingAnEnvironmentNeverRemovesTheDeployer(t *testing.T) {
	for _, c := range []struct {
		name, self string
		inTier     bool // the deployer runs in the tier to delete
		silent     bool // nodes-control does not answer
		status     int
	}{
		{"it holds the deployer", "dev-self", true, false, http.StatusConflict},
		{"nodes-control is silent", "dev-self", true, true, http.StatusBadGateway},
		{"it holds other applications only", "dev-self", false, false, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.runsAs(c.self)
			gone := h.seedEnv("gone", false)
			tier := h.env.ID
			if c.inTier {
				tier = gone.ID
			}
			h.docker.Put("dev-self", &fakeSvc{Tasks: "Running", Labels: map[string]string{domain.LabelEnvironment: tier}})
			h.nodes.Set(func() { h.nodes.Down = c.silent })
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
		{"one is not removed", isService("rm", "gone-qits-y"), "rpc error: code = Unavailable", true},
		{"nodes-control cannot be reached for one", isService("rm", "gone-qits-y"), "dial tcp: lookup docker: no such host", true},
		{"what runs is not known", isService("ls", ""), "is not known", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.runsAs("dev-self")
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

// After a restart the deployer's own row is its own.
func TestTheStartupKnowsItsOwnRow(t *testing.T) {
	t.Run("it runs another deployment", func(t *testing.T) {
		h := newHarness(t)
		h.runsAs(selfSvc)
		h.spec(vNew, "routes: /x\n")
		live := h.seedDeployment(depSeed{app: selfApp, status: "ACTIVE", version: vOld, container: selfSvc})
		row := h.seedDeployment(depSeed{app: selfApp, status: "STARTING", version: vNew, container: selfSvc})
		h.seedRequest(reqSeed{app: selfApp, version: vNew, repo: "r", settled: true, depID: row.ID})
		h.docker.Put(selfSvc, &fakeSvc{Image: "registry/qits/" + selfApp + ":" + vOld, DeploymentID: live.ID, Tasks: "Running",
			UpdateState: "completed"})
		h.e.SweepInFlight(h.ctx)
		got := h.deployment(row.ID)
		if got.Status != "FAILED" || h.stops() != 0 || h.deployment(live.ID).Status != "ACTIVE" {
			t.Fatalf("row %+v", got)
		}
		mustContain(t, deref(got.Detail), "the deployer runs another deployment")
	})
}
