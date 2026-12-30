package swarm_test

import (
	"context"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm/swarmtest"
)

func TestCrashesAndServesDeploymentMatchByDeployment(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	active := now.Add(-2 * time.Minute)
	created := active.Add(-time.Minute)

	setup := func(t *testing.T, svc *swarmtest.Service) (*swarm.Driver, *swarmtest.Docker) {
		t.Helper()
		d, f, _ := newDriver(t)
		f.Nodes = map[string]swarmtest.Node{
			"n1": {State: "ready", Availability: "active", UpdatedAt: active.Add(-time.Hour)},
		}
		f.Put("dev-a", svc)
		return d, f
	}

	t.Run("same image from earlier deployment is not reported as crash", func(t *testing.T) {
		d, _ := setup(t, &swarmtest.Service{
			Image:        "registry.example.org/a:1",
			DeploymentID: "dep-2",
			Tasks:        "Running 5 seconds ago",
			UpdatedAt:    active.Add(-time.Second),
			Ended: []swarmtest.Task{{
				Node:       "n1",
				State:      "failed",
				Err:        "task: non-zero exit (2)",
				ExitCode:   2,
				Image:      "registry.example.org/a:1",
				Deployment: "dep-1",
				At:         active.Add(40 * time.Second),
			}},
		})
		crashes, ok := d.Crashes(ctx, "dev-a", "dep-2", created, active)
		if !ok || len(crashes) != 0 {
			t.Fatalf("got crashes=%+v ok=%v, want empty and ok=true", crashes, ok)
		}
	})

	t.Run("failed update with old task running same image does not serve new deployment", func(t *testing.T) {
		d, _ := setup(t, &swarmtest.Service{
			Image:        "registry.example.org/a:1",
			DeploymentID: "dep-2",
			TemplateDep:  "dep-2",
			TaskDep:      "dep-1",
			Tasks:        "Running 5 seconds ago",
			Wanted: []swarmtest.Task{{
				Node:       "n1",
				State:      "running",
				Image:      "registry.example.org/a:1",
				Deployment: "dep-1",
			}},
		})
		if d.ServesDeployment(ctx, swarm.ServiceSpec{ServiceName: "dev-a", DeploymentID: "dep-2", Replicas: 1}) {
			t.Fatal("ServesDeployment returned true when only dep-1 task runs with same image")
		}
	})

	t.Run("kept deployment matches tasks via ContainerSpec deployment label", func(t *testing.T) {
		d, _ := setup(t, &swarmtest.Service{
			Image:        "registry.example.org/a:1",
			DeploymentID: "dep-2",
			TemplateDep:  "dep-1",
			TaskDep:      "dep-1",
			Tasks:        "Running 5 seconds ago",
			UpdatedAt:    active.Add(-time.Second),
			Ended: []swarmtest.Task{{
				Node:       "n1",
				State:      "failed",
				Err:        "task: non-zero exit (3)",
				ExitCode:   3,
				Image:      "registry.example.org/a:1",
				Deployment: "dep-1",
				At:         active.Add(30 * time.Second),
			}},
		})
		if !d.ServesDeployment(ctx, swarm.ServiceSpec{ServiceName: "dev-a", DeploymentID: "dep-2", Replicas: 1}) {
			t.Fatal("ServesDeployment returned false for kept deployment")
		}
		crashes, ok := d.Crashes(ctx, "dev-a", "dep-2", created, active)
		if !ok || len(crashes) != 1 || crashes[0].ExitCode == nil || *crashes[0].ExitCode != 3 {
			t.Fatalf("got crashes=%+v ok=%v, want 1 crash with exit code 3", crashes, ok)
		}
	})

	t.Run("chain of kept deployments keeps matching original task deployment", func(t *testing.T) {
		d, f, _ := newDriver(t)
		f.Nodes = map[string]swarmtest.Node{
			"n1": {State: "ready", Availability: "active", UpdatedAt: active.Add(-time.Hour)},
		}
		f.Digests["registry.example.org/a:1"] = "registry.example.org/a@sha256:aaa"
		f.Digests["registry.example.org/a:2"] = "registry.example.org/a@sha256:aaa"
		f.Digests["registry.example.org/a:3"] = "registry.example.org/a@sha256:aaa"
		req := func(dep, image string) nodescontrol.Request {
			return nodescontrol.Request{
				Consumer:        nodescontrol.Consumer,
				Swarm:           swarmtest.SwarmID,
				Name:            "dev-a",
				Deployment:      dep,
				Replicas:        1,
				Image:           image,
				Labels:          map[string]string{domain.LabelDeployment: dep, domain.LabelApplication: "dev:a"},
				ContainerLabels: map[string]string{domain.LabelDeployment: dep},
				Update:          nodescontrol.Update{Order: "stop-first", MonitorSeconds: 30},
				Volatile:        nodescontrol.Volatile{ContainerLabels: []string{domain.LabelDeployment}},
			}
		}
		const svcID = "00000000-0000-7000-8000-000000000001"
		if _, err := d.Nodes.Client.Put(ctx, svcID, req("dep-1", "registry.example.org/a:1")); err != nil {
			t.Fatal(err)
		}
		if err := d.Nodes.Homes.Set(ctx, homes.Home{Service: "dev-a", Application: "dev:a", State: homes.Nodes, ID: svcID, ChangedBy: "test"}); err != nil {
			t.Fatal(err)
		}
		if _, err := d.Nodes.Client.Put(ctx, svcID, req("dep-2", "registry.example.org/a:2")); err != nil {
			t.Fatal(err)
		}
		if _, err := d.Nodes.Client.Put(ctx, svcID, req("dep-3", "registry.example.org/a:3")); err != nil {
			t.Fatal(err)
		}
		svc := f.Service("dev-a")
		if svc.DeploymentID != "dep-3" || svc.TemplateDep != "dep-1" || svc.TaskDep != "dep-1" {
			t.Fatalf("unexpected service state: dep=%q template=%q task=%q", svc.DeploymentID, svc.TemplateDep, svc.TaskDep)
		}
		if !d.ServesDeployment(ctx, swarm.ServiceSpec{ServiceName: "dev-a", DeploymentID: "dep-3", Replicas: 1}) {
			t.Fatal("ServesDeployment returned false after chain of kept deployments")
		}
	})

	t.Run("nil task deployment falls back to image match", func(t *testing.T) {
		d, _ := setup(t, &swarmtest.Service{
			Image:        "registry.example.org/a:1",
			DeploymentID: "dep-2",
			Tasks:        "Running 5 seconds ago",
			UpdatedAt:    active.Add(-time.Second),
			Wanted: []swarmtest.Task{{
				Node:         "n1",
				State:        "running",
				Image:        "registry.example.org/a:1",
				NoDeployment: true,
			}},
			Ended: []swarmtest.Task{
				{
					Node:         "n1",
					State:        "failed",
					Err:          "same image",
					ExitCode:     7,
					Image:        "registry.example.org/a:1",
					NoDeployment: true,
					At:           active.Add(20 * time.Second),
				},
				{
					Node:         "n1",
					State:        "failed",
					Err:          "old image",
					ExitCode:     8,
					Image:        "registry.example.org/a:0",
					NoDeployment: true,
					At:           active.Add(25 * time.Second),
				},
			},
		})
		if !d.ServesDeployment(ctx, swarm.ServiceSpec{ServiceName: "dev-a", DeploymentID: "dep-2", Replicas: 1}) {
			t.Fatal("ServesDeployment should fall back to sameImage when task deployment is nil")
		}
		crashes, ok := d.Crashes(ctx, "dev-a", "dep-2", created, active)
		if !ok || len(crashes) != 1 || crashes[0].ExitCode == nil || *crashes[0].ExitCode != 7 {
			t.Fatalf("got crashes=%+v ok=%v, want only exit code 7", crashes, ok)
		}
	})
}
