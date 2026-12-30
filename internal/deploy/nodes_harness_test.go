package deploy

// nodes-control for the scenarios (qits-5343) is that of swarmtest.

import (
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
)

// secondHome gives the driver nodes-control, as main.go does, with the homes that are stored.
func (h *harness) secondHome() {
	h.t.Helper()
	h.nodes = h.docker.Control
	loaded, err := homes.Load(h.ctx, h.pool)
	if err != nil {
		h.t.Fatal(err)
	}
	h.docker.Connect(h.t, h.driver, loaded)
	h.driver.Nodes.NewToken = h.newToken
}

// atNodes puts an application that runs version 1.0.0 at home at nodes-control.
func (h *harness) atNodes(app string) (id string) {
	h.t.Helper()
	h.docker.Put("dev-"+app, h.running100(app))
	return h.nodes.ID("dev-" + app)
}

func (h *harness) home(app string, state homes.State, id string) {
	h.t.Helper()
	if err := h.driver.Nodes.Homes.Set(h.ctx, homes.Home{Service: "dev-" + app, Application: domain.ApplicationKeyOf(&h.env.ID, app),
		State: state, ID: id, ChangedBy: "test"}); err != nil {
		h.t.Fatal(err)
	}
}

// atDocker has an application live at version 1.0.0 that nodes-control does not have, and returns its deployment.
func (h *harness) atDocker(app string) string {
	h.t.Helper()
	svc := h.running100(app)
	svc.ByHand = true
	h.docker.Put("dev-"+app, svc)
	return svc.DeploymentID
}

func (h *harness) running100(app string) *fakeSvc {
	live := h.served(app, "1.0.0")
	return &fakeSvc{Image: "x/" + app + ":1.0.0", DeploymentID: live.ID, Tasks: "Running", Replicas: 1,
		UpdateState: "completed", Order: "start-first", Labels: map[string]string{
			domain.LabelEnvironment: h.env.ID, domain.LabelAppName: app, domain.LabelApplication: domain.ApplicationKeyOf(&h.env.ID, app),
			domain.LabelDeployment: live.ID, domain.LabelExposure: "public"}}
}
