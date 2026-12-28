package deploy

// An environment that was renamed while its services run (qits-4782): they keep their names, so
// nothing that stops one may look for it under a name made from the environment's present one.

import (
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/topology"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// renameEnv writes the tier's new name directly: the door refuses it while something runs.
func (h *harness) renameEnv(name string) {
	h.t.Helper()
	env, err := h.q.UpdateEnvironment(h.ctx, store.UpdateEnvironmentParams{ID: h.env.ID, Name: name, Designated: h.env.Designated})
	if err != nil {
		h.t.Fatal(err)
	}
	h.env = env
}

// belongings seeds what a retirement deletes: the catalogue row, a setting, the idp client and the
// own certificate.
func (h *harness) belongings(app string) {
	h.t.Helper()
	h.certSrv.handle(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	if _, _, err := h.e.Topology.UpsertService(h.ctx, app, topology.UpsertServiceRequest{EnvironmentIds: []string{h.env.ID}}); err != nil {
		h.t.Fatal(err)
	}
	if _, err := h.q.UpsertSetting(h.ctx, store.UpsertSettingParams{ID: ids.New().String(), ApplicationName: app, EnvironmentName: h.env.Name, SettingKey: "K", Value: "v", UpdatedAt: time.Now()}); err != nil {
		h.t.Fatal(err)
	}
	if _, err := h.q.InsertResource(h.ctx, store.InsertResourceParams{ID: ids.New().String(), ApplicationName: app, EnvironmentName: &h.env.Name, ResourceName: "idp",
		ResourceType: resources.TypeIdpClient, ClientID: sp("dev-" + app), Password: "pw", CreatedAt: time.Now(), Server: "private"}); err != nil {
		h.t.Fatal(err)
	}
}

// left names what is still there of belongings.
func (h *harness) left(app string) []string {
	h.t.Helper()
	var out []string
	if _, err := h.q.GetServiceByName(h.ctx, app); err == nil {
		out = append(out, "catalogue")
	}
	if rows, err := h.q.ListSettings(h.ctx, store.ListSettingsParams{Column1: app, Column2: h.env.Name}); err != nil || len(rows) > 0 {
		out = append(out, "settings")
	}
	if _, err := h.q.GetResourceOne(h.ctx, store.GetResourceOneParams{ApplicationName: app, EnvironmentName: &h.env.Name, ResourceName: "idp"}); err == nil {
		out = append(out, "client")
	}
	if len(h.certSrv.recorded()) == 0 {
		out = append(out, "certificate")
	}
	return out
}

var allBelongings = []string{"catalogue", "settings", "client", "certificate"}

func (h *harness) labels(app string) map[string]string {
	return map[string]string{domain.LabelEnvironment: h.env.ID, domain.LabelAppName: app, domain.LabelExposure: "private"}
}

func TestARetirementAfterTheEnvironmentWasRenamedRemovesTheServiceThatRuns(t *testing.T) {
	const app = "qits-x"
	for _, c := range []struct {
		name  string
		lives map[string]bool // the services that exist, and whether they carry labels
	}{
		{"by its recorded name", map[string]bool{"dev-qits-x": false}},
		{"by its seed's name", map[string]bool{"qits_dev-qits-x": false}},
		{"and the one a later deployment put beside it", map[string]bool{"dev-qits-x": true, "new-qits-x": true}},
		{"gone already", nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			row := h.served(app, "1.0.0")
			h.renameEnv("new")
			h.belongings(app)
			for name, labelled := range c.lives {
				svc := &fakeSvc{Tasks: "Running", Replicas: 1}
				if labelled {
					svc.Labels = h.labels(app)
				}
				h.docker.Put(name, svc)
			}
			h.docker.SetScript(func(args []string) (swarmRes, bool) {
				if left := h.left(app); args[0] == "service" && args[1] == "rm" && !slices.Equal(left, allBelongings) {
					t.Errorf("only %v is left while %s still runs", left, args[2])
				}
				return swarmRes{}, false
			})
			res, err := h.e.Retire(h.ctx, h.appID(app), nil, "a")
			if err != nil {
				t.Fatal(err)
			}
			if c.name != "by its seed's name" && res.ServiceName != "dev-qits-x" {
				t.Fatalf("response %+v", res)
			}
			h.drain()
			for name := range c.lives {
				if h.docker.Service(name) != nil {
					t.Errorf("%s still runs", name)
				}
			}
			if left := h.left(app); len(left) != 0 || h.deployment(row.ID).Status != "DECOMMISSIONED" {
				t.Fatalf("left %v, row %s", left, h.deployment(row.ID).Status)
			}
		})
	}
}

// The old name is free after a rename, so another environment may take it and run the same application.
func TestARetirementLeavesTheServiceOfTheEnvironmentThatTookTheOldName(t *testing.T) {
	h := newHarness(t)
	h.served("qits-x", "1.0.0")
	h.renameEnv("new")
	labels := h.labels("qits-x")
	labels[domain.LabelEnvironment] = h.seedEnv("dev", false).ID
	h.docker.Put("dev-qits-x", &fakeSvc{Tasks: "Running", Labels: labels})
	if _, err := h.e.Retire(h.ctx, h.appID("qits-x"), nil, "a"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	if h.docker.Service("dev-qits-x") == nil {
		t.Fatal("another environment's service was removed")
	}
}

func TestARetirementDeletesNothingWhileItsServiceMayRun(t *testing.T) {
	rm := func(args []string) bool { return args[0] == "service" && args[1] == "rm" }
	ls := func(args []string) bool { return args[0] == "service" && args[1] == "ls" }
	for _, c := range []struct {
		name, answer string
		match        func([]string) bool
	}{
		{"docker does not remove it", "rpc error: code = Unavailable", rm},
		{"docker cannot be reached at its removal", "error during connect: dial tcp: lookup docker: no such host", rm},
		{"docker cannot be asked any more", "Cannot connect to the Docker daemon", ls},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			row := h.served("qits-x", "1.0.0")
			h.belongings("qits-x")
			h.docker.Put("dev-qits-x", &fakeSvc{Tasks: "Running"})
			if _, err := h.e.Retire(h.ctx, h.appID("qits-x"), nil, "a"); err != nil {
				t.Fatal(err)
			}
			h.docker.SetScript(func(args []string) (swarmRes, bool) { return failRes(c.answer), c.match(args) })
			h.drain()
			if left := h.left("qits-x"); !slices.Equal(left, allBelongings) || h.deployment(row.ID).Status != "ACTIVE" || len(h.events.all()) != 0 {
				t.Fatalf("left %v, row %s, events %v", left, h.deployment(row.ID).Status, h.events.names())
			}
			// It can be asked for again.
			h.docker.SetScript(nil)
			if _, err := h.e.Retire(h.ctx, h.appID("qits-x"), nil, "a"); err != nil {
				t.Fatal(err)
			}
			h.drain()
			if left := h.left("qits-x"); len(left) != 0 || h.docker.Service("dev-qits-x") != nil {
				t.Fatalf("left %v", left)
			}
		})
	}
}

func TestAnApplicationThatNeverGotAServiceIsRetired(t *testing.T) {
	h := newHarness(t)
	row := h.seedDeployment(depSeed{app: "qits-x", status: "IMAGE_MISSING", version: "1"})
	h.renameEnv("new")
	h.belongings("qits-x")
	if res, err := h.e.Retire(h.ctx, h.appID("qits-x"), nil, "a"); err != nil || res.ServiceName != "new-qits-x" {
		t.Fatalf("%+v %v", res, err)
	}
	h.drain()
	if left := h.left("qits-x"); len(left) != 0 || h.stops() != 0 || h.deployment(row.ID).Status != "DECOMMISSIONED" {
		t.Fatalf("left %v, calls %v", left, h.docker.Calls)
	}
}

func TestTheDeployerKnowsItsOwnServiceAfterItsEnvironmentWasRenamed(t *testing.T) {
	const app = "qits-other-name" // none of deployerNames, so its service decides
	for _, c := range []struct {
		name, self, started, container string
		status                         int
	}{
		{"docker says so", "dev-" + app, "", "dev-" + app, http.StatusConflict},
		{"its labels say so", "dev-" + app, "", "", http.StatusConflict},
		{"docker is silent", "", app, "dev-" + app, http.StatusConflict},
		{"nothing says so", "", "", "dev-" + app, http.StatusBadGateway},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.startedAs(c.started)
			h.docker.Self = c.self
			row := h.seedDeployment(depSeed{app: app, status: "ACTIVE", version: "1", container: c.container})
			h.renameEnv("new")
			h.belongings(app)
			h.docker.Put("dev-"+app, &fakeSvc{Tasks: "Running", Labels: h.labels(app)})
			_, err := h.e.Retire(h.ctx, h.appID(app), nil, "a")
			if got := statusOf(t, err); got != c.status {
				t.Fatalf("status %d: %v", got, err)
			}
			h.drain()
			if left := h.left(app); h.stops() != 0 || !slices.Equal(left, allBelongings) || h.deployment(row.ID).Status != "ACTIVE" {
				t.Fatalf("left %v, calls %v", left, h.docker.Calls)
			}
			if c.container == "" || c.status != http.StatusConflict {
				return
			}
			if _, err := h.e.Start(h.ctx, h.appID(app)); err == nil || !strings.Contains(err.Error(), "is this deployer") {
				t.Fatalf("a start of itself: %v", err)
			}
		})
	}
}
