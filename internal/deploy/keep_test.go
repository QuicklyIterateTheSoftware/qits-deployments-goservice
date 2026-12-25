package deploy

// qits-4730: a release whose image content and spec match the running service keeps its task.

import (
	"slices"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

const keepRepo = "registry.qits.wohlben.eu/qits/qits-demo"

// sameImage makes every version's tag resolve to one digest, as a reproducible build does.
func (h *harness) sameImage(versions ...string) {
	for _, v := range versions {
		h.docker.Digests[keepRepo+":"+v] = keepRepo + "@sha256:feed"
	}
}

// imageUpdates are the updates that replace the service's task template.
func (h *harness) imageUpdates() [][]string {
	var out [][]string
	for _, c := range h.docker.CallsLike("service", "update") {
		if slices.Contains(c, "--image") {
			out = append(out, c)
		}
	}
	return out
}

// keptPair deploys 1.0.0 and then 1.0.1 of the same image and spec, and returns both rows.
func keptPair(t *testing.T, h *harness, file string) (previous, kept store.PdDeployment) {
	t.Helper()
	h.spec("1.0.0", file)
	h.spec("1.0.1", file)
	h.sameImage("1.0.0", "1.0.1")
	h.announce(rel{app: "qits-demo", version: "1.0.0"})
	h.events.reset()
	h.docker.ResetCalls()
	h.announce(rel{app: "qits-demo", version: "1.0.1"})
	deps := h.deployments("qits-demo")
	if len(deps) != 2 {
		t.Fatalf("rows %+v", deps)
	}
	return deps[1], deps[0]
}

func TestAReleaseOfTheSameImageAndSpecKeepsTheRunningTask(t *testing.T) {
	for name, file := range map[string]string{
		"start-first": "routes: /demo\n",
		"stop-first":  "routes: /demo\nupdate_order: stop-first\n",
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			previous, kept := keptPair(t, h, file)

			if kept.Status != "ACTIVE" || deref(kept.Version) != "1.0.1" || kept.FinishedAt == nil {
				t.Fatalf("the kept release is live: %+v", kept)
			}
			if deref(kept.Detail) != "[image unchanged since 1.0.0; task kept]" {
				t.Fatalf("detail %q", deref(kept.Detail))
			}
			if previous.Status != "DECOMMISSIONED" {
				t.Fatalf("the previous release is retired: %+v", previous)
			}
			if got := h.events.names(); !slices.Equal(got, []string{"DeploymentQueued", "DeploymentStarted", "DeploymentActive"}) {
				t.Fatalf("events %v", got)
			}
			if p := h.events.named("DeploymentActive")[0].Payload; p["version"] != "1.0.1" || p["containerName"] != "dev-qits-demo" {
				t.Fatalf("active payload %v", p)
			}
			if u := h.imageUpdates(); len(u) != 0 {
				t.Fatalf("the task was replaced: %v", u)
			}
			// Only the service label moved; the task still carries the deployment it was started for.
			svc := h.docker.Service("dev-qits-demo")
			if svc.DeploymentID != kept.ID || svc.Labels[domain.LabelTaskDeployment] != previous.ID || svc.TaskDep != previous.ID {
				t.Fatalf("service %+v", svc)
			}
		})
	}
}

func TestAChangedReleaseRollsOutAsBefore(t *testing.T) {
	cases := map[string]func(h *harness){
		"another image": func(h *harness) {
			h.docker.Digests[keepRepo+":1.0.1"] = keepRepo + "@sha256:beef"
		},
		"another spec": func(h *harness) {
			h.spec("1.0.1", "routes: /demo\nmemory: 512M\n")
		},
		"a changed setting": func(h *harness) {
			if _, err := h.q.UpsertSetting(h.ctx, store.UpsertSettingParams{
				ID: ids.New().String(), ApplicationName: "qits-demo", EnvironmentName: "dev", SettingKey: "API_TOKEN", Value: "2",
				Secret: true, UpdatedAt: time.Now().UTC(),
			}); err != nil {
				h.t.Fatal(err)
			}
		},
		"a service deployed before the fingerprint": func(h *harness) {
			delete(h.docker.Service("dev-qits-demo").Labels, domain.LabelSpecHash)
		},
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.spec("1.0.0", "routes: /demo\n")
			h.spec("1.0.1", "routes: /demo\n")
			h.sameImage("1.0.0", "1.0.1")
			h.announce(rel{app: "qits-demo", version: "1.0.0"})
			change(h)
			h.docker.ResetCalls()
			h.announce(rel{app: "qits-demo", version: "1.0.1"})

			deps := h.deployments("qits-demo")
			if deps[0].Status != "ACTIVE" || deps[0].Detail != nil || deps[1].Status != "DECOMMISSIONED" {
				t.Fatalf("rows %+v", deps)
			}
			if u := h.imageUpdates(); len(u) != 1 {
				t.Fatalf("expected the release applied once, got %v", h.docker.Calls)
			}
			if svc := h.docker.Service("dev-qits-demo"); svc.TaskDep != deps[0].ID || svc.Labels[domain.LabelSpecHash] == "" {
				t.Fatalf("service %+v", svc)
			}
		})
	}
}

func TestAKeptTaskServesTheKeptDeploymentForConvergeResumeAndTheObserver(t *testing.T) {
	h := newHarness(t)
	_, kept := keptPair(t, h, "routes: /demo\nupdate_order: stop-first\n")

	if !h.driver.ServesDeployment(h.ctx, swarm.ServiceSpec{ServiceName: "dev-qits-demo", DeploymentID: kept.ID}) {
		t.Fatal("converge: the kept task serves the kept deployment")
	}

	// The observer leaves it ACTIVE.
	h.e.Observer.ObserveOnce(h.ctx)
	h.e.Observer.ObserveOnce(h.ctx)
	if got := h.deployment(kept.ID).Status; got != "ACTIVE" {
		t.Fatalf("observed as %s", got)
	}

	// A restart between the relabel and the cutover finds the row STARTING: resume adopts it.
	if err := h.q.UpdateDeploymentStatus(h.ctx, store.UpdateDeploymentStatusParams{ID: kept.ID, Status: "STARTING"}); err != nil {
		t.Fatal(err)
	}
	h.e.SweepInFlight(h.ctx)
	if got := h.deployment(kept.ID); got.Status != "ACTIVE" {
		t.Fatalf("resumed as %s: %q", got.Status, deref(got.Detail))
	}

	// A FAILED row the kept task serves is recovered by observation, as the task is its own.
	if err := h.q.UpdateDeploymentStatus(h.ctx, store.UpdateDeploymentStatusParams{ID: kept.ID, Status: "FAILED"}); err != nil {
		t.Fatal(err)
	}
	h.e.Observer.ObserveOnce(h.ctx)
	if got := h.deployment(kept.ID).Status; got != "ACTIVE" {
		t.Fatalf("recovered as %s", got)
	}
}

func TestTheNextChangedReleaseAfterAKeptOneReplacesTheTask(t *testing.T) {
	h := newHarness(t)
	_, kept := keptPair(t, h, "routes: /demo\n")
	h.spec("1.0.2", "routes: /demo\n")
	h.docker.Digests[keepRepo+":1.0.2"] = keepRepo + "@sha256:beef"
	h.docker.ResetCalls()
	h.announce(rel{app: "qits-demo", version: "1.0.2"})

	deps := h.deployments("qits-demo")
	if deps[0].Status != "ACTIVE" || deref(deps[0].Version) != "1.0.2" || h.deployment(kept.ID).Status != "DECOMMISSIONED" {
		t.Fatalf("rows %+v", deps)
	}
	up := h.imageUpdates()
	if len(up) != 1 || !slices.Contains(up[0], domain.LabelTaskDeployment) {
		t.Fatalf("the update removes the kept-task label: %v", up)
	}
	if svc := h.docker.Service("dev-qits-demo"); svc.TaskDep != deps[0].ID {
		t.Fatalf("service %+v", svc)
	}
}
