package deploy

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm/swarmtest"
)

// crashed seeds a deployment that became ACTIVE some time ago, with one task that ended 40 s after that.
func crashed(t *testing.T, ago time.Duration) (h *harness, row store.PdDeployment, svc *fakeSvc, logs *bytes.Buffer) {
	t.Helper()
	h = newHarness(t)
	active := time.Now().UTC().Add(-ago)
	row = h.seedDeployment(depSeed{app: "qits-a", status: "ACTIVE", version: "1.0.1", container: "dev-qits-a", detail: "[endpoints]", created: active.Add(-time.Minute)})
	h.activeSince(row.ID, active)
	svc = &fakeSvc{
		Image: obsImage + "1.0.1", DeploymentID: row.ID, Tasks: "Running 5 seconds ago", UpdatedAt: active.Add(-time.Second),
		Ended: []swarmtest.Task{{Node: "n1", State: "failed", Err: "task: non-zero exit (2)", ExitCode: 2, At: active.Add(40 * time.Second)}},
	}
	h.docker.Nodes = map[string]swarmtest.Node{"n1": {State: "ready", Availability: "active", UpdatedAt: active.Add(-time.Hour)}}
	h.docker.Put("dev-qits-a", svc)
	logs = &bytes.Buffer{}
	h.e.Log = slog.New(slog.NewTextHandler(logs, nil))
	return h, row, svc, logs
}

func (h *harness) activeSince(id string, at time.Time) {
	h.t.Helper()
	if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment SET finished_at = $2 WHERE id = $1", id, at); err != nil {
		h.t.Fatal(err)
	}
}

func TestACrashSoonAfterADeploymentIsReportedOnce(t *testing.T) {
	h, row, svc, logs := crashed(t, 2*time.Minute)
	svc.Ended = append(svc.Ended, swarmtest.Task{Node: "n1", State: "failed", Err: "task: non-zero exit (3)", ExitCode: 3, At: time.Now().UTC().Add(-10 * time.Second)})
	said := newCrashesSaid()
	h.e.reportCrashes(h.ctx, said)
	h.e.reportCrashes(h.ctx, said)
	h.e.reportCrashes(h.ctx, newCrashesSaid()) // a process that was started since

	if n := strings.Count(logs.String(), "level=ERROR"); n != 1 {
		t.Fatalf("%d errors: %s", n, logs)
	}
	for _, want := range []string{"qits-a crashed soon after its deployment and was not rolled back", "version=1.0.1", "service=dev-qits-a", "exitCode=2", "task: non-zero exit (2)", "crashes=2"} {
		mustContain(t, logs.String(), want)
	}
	got := h.deployment(row.ID)
	if got.Status != "ACTIVE" || strings.Count(deref(got.Detail), "[crashed at ") != 1 {
		t.Fatalf("%s %q", got.Status, deref(got.Detail))
	}
	mustContain(t, deref(got.Detail), "[endpoints]\n[crashed at ")
	mustContain(t, deref(got.Detail), "exit code 2, task: non-zero exit (2)")
}

func TestACrashIsReportedAfterTheDeployerWasAway(t *testing.T) {
	h, _, _, logs := crashed(t, 12*time.Minute)
	h.e.reportCrashes(h.ctx, newCrashesSaid())
	mustContain(t, logs.String(), "level=ERROR")
}

// Docker ends its watch a moment before the row is ACTIVE.
func TestACrashBetweenTheEndOfTheWatchAndTheRowIsReported(t *testing.T) {
	h, row, svc, logs := crashed(t, 2*time.Minute)
	active := *h.deployment(row.ID).FinishedAt
	since := active.Add(-3 * time.Second)
	id := h.nodes.ID("dev-qits-a")
	h.nodes.Set(func() { h.nodes.Services[id].Results[0].HealthySince = &since })
	svc.Ended[0].At = active.Add(-2 * time.Second)
	h.e.reportCrashes(h.ctx, newCrashesSaid())
	mustContain(t, logs.String(), "level=ERROR")
}

func TestWhatIsNoCrashOfADeploymentIsNotReported(t *testing.T) {
	for name, change := range map[string]func(*harness, *fakeSvc, time.Time){
		"no task ended":    func(_ *harness, s *fakeSvc, _ time.Time) { s.Ended = nil },
		"stopped by swarm": func(_ *harness, s *fakeSvc, _ time.Time) { s.Ended[0].State = "shutdown" },
		"restarted, scaled or deployed again": func(_ *harness, s *fakeSvc, active time.Time) {
			s.UpdatedAt = active.Add(41 * time.Second) // the manager's clock is a little ahead
		},
		"a task of the version before": func(_ *harness, s *fakeSvc, _ time.Time) { s.Ended[0].Image = obsImage + "1.0.0" },
		"a try before it was healthy":  func(_ *harness, s *fakeSvc, active time.Time) { s.Ended[0].At = active.Add(-20 * time.Second) },
		"long after the deployment":    func(_ *harness, s *fakeSvc, active time.Time) { s.Ended[0].At = active.Add(6 * time.Minute) },
		"the node is down": func(h *harness, _ *fakeSvc, _ time.Time) {
			h.docker.Nodes["n1"] = swarmtest.Node{State: "down", Availability: "active"}
		},
		"the node is drained": func(h *harness, _ *fakeSvc, _ time.Time) {
			h.docker.Nodes["n1"] = swarmtest.Node{State: "ready", Availability: "drain"}
		},
		"the node is gone": func(h *harness, _ *fakeSvc, _ time.Time) { delete(h.docker.Nodes, "n1") },
		"the node was away and is back": func(h *harness, _ *fakeSvc, active time.Time) {
			h.docker.Nodes["n1"] = swarmtest.Node{State: "ready", Availability: "active", UpdatedAt: active.Add(time.Minute)}
		},
	} {
		t.Run(name, func(t *testing.T) {
			h, row, svc, logs := crashed(t, 8*time.Minute)
			change(h, svc, *h.deployment(row.ID).FinishedAt)
			h.e.reportCrashes(h.ctx, newCrashesSaid())
			if logs.Len() > 0 || deref(h.deployment(row.ID).Detail) != "[endpoints]" {
				t.Fatalf("%s %q", logs, deref(h.deployment(row.ID).Detail))
			}
		})
	}
}

func TestACrashIsReportedLaterWhileItIsNotKnown(t *testing.T) {
	h, _, _, logs := crashed(t, 2*time.Minute)
	said := newCrashesSaid()
	for refused, set := range map[string]func(bool){
		"nodes-control is away":   func(on bool) { h.nodes.Down = on },
		"the manager is away":     func(on bool) { h.nodes.Stale = on },
		"the agent is too old":    func(on bool) { h.nodes.OldAgent = on },
		"what runs is not stated": func(on bool) { h.docker.Mu.Lock(); h.docker.Services["dev-qits-a"].Unknown = on; h.docker.Mu.Unlock() },
	} {
		h.nodes.Set(func() { set(true) })
		logs.Reset()
		said = newCrashesSaid()
		for range 3 {
			h.e.reportCrashes(h.ctx, said)
		}
		if strings.Count(logs.String(), "level=WARN") != 1 || strings.Contains(logs.String(), "level=ERROR") {
			t.Fatalf("%s: %s", refused, logs)
		}
		mustContain(t, logs.String(), "whether a new version crashed")
		mustContain(t, logs.String(), "application=qits-a")
		h.nodes.Set(func() { set(false) })
	}
	h.e.reportCrashes(h.ctx, said)
	mustContain(t, logs.String(), "level=ERROR")
}

// A deployment that waits must not keep a crash from being reported.
func TestACrashIsReportedWhileTheWorkerIsBusy(t *testing.T) {
	h, row, _, _ := crashed(t, 2*time.Minute)
	h.e.CrashCheckEvery = 3 * time.Millisecond
	ctx, cancel := context.WithCancel(h.ctx)
	h.e.Run(ctx)
	busy := make(chan struct{})
	h.e.Enqueue(func(context.Context) { <-busy })
	waitFor(t, func() bool { return strings.Contains(deref(h.deployment(row.ID).Detail), "[crashed at ") })
	close(busy)
	done := make(chan struct{})
	h.e.Enqueue(func(context.Context) { close(done) })
	<-done
	cancel()
}

// A service that begins to crash in a loop long after its deployment, which no deployment explains: its row says so
// after two observations, and again once it runs. Only a crash soon after a deployment is logged as that one's.
func TestACrashLoopWithoutADeploymentIsSeenOnTheRow(t *testing.T) {
	h, row, svc, logs := crashed(t, 48*time.Hour)
	svc.Ended = nil
	for i := range 5 {
		svc.Ended = append(svc.Ended, swarmtest.Task{Node: "n1", State: "failed", Err: "task: non-zero exit (1)", ExitCode: 1, At: time.Now().UTC().Add(-time.Duration(i) * time.Second)})
	}
	svc.Wanted = []swarmtest.Task{{Node: "n1", State: "failed"}}
	svc.Tasks = "Failed 1 second ago"
	for range 2 {
		h.e.Observer.ObserveOnce(h.ctx)
		h.e.reportCrashes(h.ctx, newCrashesSaid())
	}
	if got := h.deployment(row.ID); got.Status != "GONE" || !strings.Contains(deref(got.Detail), "exited/unhealthy on 2 consecutive observations") {
		t.Fatalf("%s %q", got.Status, deref(got.Detail))
	}
	if strings.Contains(logs.String(), "crashed soon after its deployment") {
		t.Fatal("it is said of its deployment")
	}
	svc.Wanted, svc.Tasks = nil, "Running 1 second ago"
	h.e.Observer.ObserveOnce(h.ctx)
	if got := h.deployment(row.ID); got.Status != "ACTIVE" {
		t.Fatalf("%s %q", got.Status, deref(got.Detail))
	}
}

func TestPublicIngressIsNeverWatchedForSwarmCrashes(t *testing.T) {
	h := newHarness(t)
	active := time.Now().UTC().Add(-2 * time.Minute)
	row := h.seedDeployment(depSeed{
		app:       "public-ingress",
		status:    "ACTIVE",
		version:   "2026.1231.113449",
		container: "dev-public-ingress",
		created:   active.Add(-time.Minute),
	})
	h.activeSince(row.ID, active)
	logs := &bytes.Buffer{}
	h.e.Log = slog.New(slog.NewTextHandler(logs, nil))

	// Even with no Swarm dev-public-ingress service and nodes-control down, crash watch
	// must skip public-ingress completely and log zero WARNs or ERRORs.
	h.nodes.Set(func() { h.nodes.Down = true })
	h.e.reportCrashes(h.ctx, newCrashesSaid())
	h.nodes.Set(func() { h.nodes.Down = false })
	h.e.reportCrashes(h.ctx, newCrashesSaid())

	if logs.Len() > 0 {
		t.Fatalf("expected no logs watching public-ingress for Swarm crashes, got: %s", logs)
	}
	if calls := h.nodes.Called(); len(calls) > 0 {
		t.Fatalf("expected no nodes-control calls for public-ingress crash watch, got: %v", calls)
	}
}
