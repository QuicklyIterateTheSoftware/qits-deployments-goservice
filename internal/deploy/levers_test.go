package deploy

// Ported from PdApplicationScaleTest, PdApplicationStartTest, PdApplicationRedeployTest,
// PdApplicationRollbackTest, PdApplicationRetireTest, PdApplicationRetirementTest and
// PdApplicationDecommissionPurgeTest.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/certs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/internal/topology"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

func (h *harness) appID(app string) string { return h.env.ID + ":" + app }

// served seeds an ACTIVE deployment of app at version with the request that produced it.
func (h *harness) served(app, version string) store.PdDeployment {
	h.t.Helper()
	d := h.seedDeployment(depSeed{app: app, status: "ACTIVE", version: version, container: "dev-" + app})
	h.seedRequest(reqSeed{app: app, version: version, repo: "repo-" + app, settled: true, depID: d.ID})
	return d
}

// ---------------------------------------------------------------- scale & restart

func TestScaleRefusals(t *testing.T) {
	h := newHarness(t)
	h.seedDeployment(depSeed{app: "qits-never", status: "FAILED", version: "1"})
	cases := []struct {
		name     string
		id       string
		replicas *int
		status   int
		msg      string
	}{
		{"a scale with no count is refused rather than read as zero", h.appID("qits-x"), nil, 400, "replicas is required"},
		{"a negative count", h.appID("qits-x"), ip(-1), 400, "cannot be negative"},
		{"a replica count above one", h.appID("qits-x"), ip(2), 400, "between 0 and 1"},
		{"a malformed application id", "no-colon", ip(1), 400, "or platform:<name> for an application on no tier"},
		{"an invalid name", h.env.ID + ":Bad_Name", ip(1), 400, ""},
		{"nothing ever deployed", h.appID("qits-x"), ip(1), 404, "nothing has ever been deployed"},
		{"a deployment that never reached the orchestrator", h.appID("qits-never"), ip(0), 409, "never reached the orchestrator"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := h.e.Scale(h.ctx, c.id, c.replicas, "alice")
			if got := statusOf(t, err); got != c.status {
				t.Fatalf("status %d: %v", got, err)
			}
			if c.msg != "" {
				mustContain(t, err.Error(), c.msg)
			}
		})
	}
	if len(h.e.workCh) != 0 {
		t.Fatal("nothing should be queued")
	}
}

func TestScalingToZeroStopsTheWorkloadAndTheRowSaysSo(t *testing.T) {
	h := newHarness(t)
	d := h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: "1", container: "dev-qits-x", detail: "[adopted at startup: fine]"})
	h.docker.Put("dev-qits-x", &fakeSvc{Tasks: "Running", Replicas: 1})
	res, err := h.e.Scale(h.ctx, h.appID("qits-x"), ip(0), "alice")
	if err != nil {
		t.Fatal(err)
	}
	if res.ServiceName != "dev-qits-x" || res.DeploymentID != d.ID || *res.Replicas != 0 || deref(res.EnvironmentName) != h.env.Name {
		t.Fatalf("response %+v", res)
	}
	h.drain()
	if h.docker.Service("dev-qits-x").Replicas != 0 {
		t.Fatal("the orchestrator was not asked")
	}
	row := h.deployment(d.ID)
	lines := strings.Split(deref(row.Detail), "\n")
	if row.Status != "SCALED_TO_ZERO" || !strings.HasPrefix(lines[0], "[scaled to 0 by alice at ") || lines[1] != "[adopted at startup: fine]" {
		t.Fatalf("row %+v", row)
	}

	// Scaling back up asks the orchestrator and leaves the row to the observation.
	if _, err := h.e.Scale(h.ctx, h.appID("qits-x"), ip(1), ""); err != nil {
		t.Fatal(err)
	}
	h.drain()
	row = h.deployment(d.ID)
	lines = strings.Split(deref(row.Detail), "\n")
	if row.Status != "SCALED_TO_ZERO" || !strings.HasPrefix(lines[0], "[scaled to 1 by an operator at ") || len(lines) != 2 || lines[1] != "[adopted at startup: fine]" {
		t.Fatalf("an operator stamp replaces the previous one: %q", deref(row.Detail))
	}
	h.e.Observer.ObserveOnce(h.ctx)
	if h.deployment(d.ID).Status != "ACTIVE" {
		t.Fatal("the observation settles the row")
	}
}

func TestScaleKeepsAnInFlightStatusAndARefusedScaleLeavesTheRowAlone(t *testing.T) {
	h := newHarness(t)
	d := h.seedDeployment(depSeed{app: "qits-x", status: "STARTING", version: "1", container: "dev-qits-x"})
	h.docker.Put("dev-qits-x", &fakeSvc{Replicas: 1})
	if _, err := h.e.Scale(h.ctx, h.appID("qits-x"), ip(0), "a"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	if row := h.deployment(d.ID); row.Status != "STARTING" || !strings.HasPrefix(deref(row.Detail), "[scaled to 0") {
		t.Fatalf("row %+v", row)
	}
	h2 := newHarness(t)
	d2 := h2.seedDeployment(depSeed{app: "qits-y", status: "ACTIVE", version: "1", container: "dev-qits-y"})
	h2.docker.SetScript(func(args []string) (swarm.CmdResult, bool) {
		if len(args) > 1 && args[1] == "update" {
			return failRes("no such service"), true
		}
		return swarm.CmdResult{}, false
	})
	if _, err := h2.e.Scale(h2.ctx, h2.appID("qits-y"), ip(0), "a"); err != nil {
		t.Fatal(err)
	}
	if _, err := h2.e.Restart(h2.ctx, h2.appID("qits-y"), "a"); err != nil {
		t.Fatal(err)
	}
	h2.drain()
	if row := h2.deployment(d2.ID); row.Status != "ACTIVE" || row.Detail != nil {
		t.Fatalf("row %+v", row)
	}
}

func TestAPlatformApplicationIsAddressedByPlatformColonName(t *testing.T) {
	h := newHarness(t)
	h.e.Driver = nil
	d := h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: "1", container: "qits-x", noEnv: true})
	res, err := h.e.Scale(h.ctx, "platform:qits-x", ip(1), "a")
	if err != nil || res.EnvironmentName != nil || res.ApplicationName != "qits-x" {
		t.Fatalf("%v %+v", err, res)
	}
	h.drain()
	if !strings.HasPrefix(deref(h.deployment(d.ID).Detail), "[scaled to 1 by a") {
		t.Fatal("stamped without a driver")
	}
}

func TestARestartBouncesTheServiceAndCreatesNoDeploymentRow(t *testing.T) {
	h := newHarness(t)
	d := h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: "1", container: "dev-qits-x", detail: "[scaled to 1 by bob at t: x]\n[own diagnosis]"})
	h.docker.Put("dev-qits-x", &fakeSvc{Tasks: "Running", Replicas: 1})
	res, err := h.e.Restart(h.ctx, h.appID("qits-x"), "")
	if err != nil || res.Replicas != nil || res.ServiceName != "dev-qits-x" {
		t.Fatalf("%v %+v", err, res)
	}
	h.drain()
	if len(h.docker.CallsLike("service", "update", "--detach", "--force", "dev-qits-x")) != 1 {
		t.Fatalf("calls %v", h.docker.Calls)
	}
	if len(h.deployments("qits-x")) != 1 {
		t.Fatal("no new row")
	}
	lines := strings.Split(deref(h.deployment(d.ID).Detail), "\n")
	if len(lines) != 2 || !strings.HasPrefix(lines[0], "[restarted by an operator at ") || lines[1] != "[own diagnosis]" {
		t.Fatalf("detail %q", lines)
	}
	// Refusals mirror the scale door.
	if _, err := h.e.Restart(h.ctx, "bad", ""); statusOf(t, err) != 400 {
		t.Fatal()
	}
	if _, err := h.e.Restart(h.ctx, h.appID("qits-none"), ""); statusOf(t, err) != 404 {
		t.Fatal()
	}
	h.seedDeployment(depSeed{app: "qits-nocontainer", status: "FAILED", version: "1"})
	if _, err := h.e.Restart(h.ctx, h.appID("qits-nocontainer"), ""); statusOf(t, err) != 409 {
		t.Fatal()
	}
}

func TestReplaceLeadingStamp(t *testing.T) {
	cases := []struct{ existing, want string }{
		{"", "NEW"},
		{"[scaled to 0 by a at t: x]", "NEW"},
		{"[restarted by a at t: x]\n", "NEW"},
		{"[decommissioned by a at t]\nolder", "NEW\nolder"},
		{"[own diagnosis]", "NEW\n[own diagnosis]"},
		{"[own]\n[scaled to 0 by a]", "NEW\n[own]\n[scaled to 0 by a]"},
	}
	for _, c := range cases {
		if got := replaceLeadingStamp(c.existing, "NEW"); got != c.want {
			t.Errorf("replaceLeadingStamp(%q) = %q, want %q", c.existing, got, c.want)
		}
	}
}

func TestRunnableRow(t *testing.T) {
	row := func(id, status, container string) store.PdDeployment {
		return store.PdDeployment{ID: id, Status: status, ContainerName: strPtrOrNil(container)}
	}
	cases := []struct {
		name   string
		deps   []store.PdDeployment
		wantID string
		wantOK bool
	}{
		{
			name:   "active under rolled back",
			deps:   []store.PdDeployment{row("2", "ROLLED_BACK", "c"), row("1", "ACTIVE", "c")},
			wantID: "1", wantOK: true,
		},
		{
			name:   "active under failed with container",
			deps:   []store.PdDeployment{row("2", "FAILED", "c"), row("1", "ACTIVE", "c")},
			wantID: "1", wantOK: true,
		},
		{
			name:   "scaled to zero under rolled back",
			deps:   []store.PdDeployment{row("2", "ROLLED_BACK", "c"), row("1", "SCALED_TO_ZERO", "c")},
			wantID: "1", wantOK: true,
		},
		{
			name:   "scaled to zero under failed with container",
			deps:   []store.PdDeployment{row("2", "FAILED", "c"), row("1", "SCALED_TO_ZERO", "c")},
			wantID: "1", wantOK: true,
		},
		{
			name:   "decommissioned replaces older scaled to zero",
			deps:   []store.PdDeployment{row("2", "DECOMMISSIONED", "c"), row("1", "SCALED_TO_ZERO", "c")},
			wantID: "2", wantOK: true,
		},
		{
			name:   "gone under rolled back",
			deps:   []store.PdDeployment{row("2", "ROLLED_BACK", "c"), row("1", "GONE", "c")},
			wantID: "1", wantOK: true,
		},
		{
			name:   "gone under refused and rolled back",
			deps:   []store.PdDeployment{row("3", "FAILED", ""), row("2", "ROLLED_BACK", "c"), row("1", "GONE", "c")},
			wantID: "1", wantOK: true,
		},
		{
			name:   "failed with container replaces older gone",
			deps:   []store.PdDeployment{row("2", "FAILED", "c"), row("1", "GONE", "c")},
			wantID: "2", wantOK: true,
		},
		{
			name:   "first deployment failed with container",
			deps:   []store.PdDeployment{row("1", "FAILED", "c")},
			wantID: "1", wantOK: true,
		},
		{
			name:   "first deployment starting with container",
			deps:   []store.PdDeployment{row("1", "STARTING", "c")},
			wantID: "1", wantOK: true,
		},
		{
			name:   "none with container",
			deps:   []store.PdDeployment{row("1", "FAILED", "")},
			wantID: "", wantOK: false,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, ok := runnableRow(c.deps)
			if ok != c.wantOK || got.ID != c.wantID {
				t.Fatalf("runnableRow = (%q, %v), want (%q, %v)", got.ID, ok, c.wantID, c.wantOK)
			}
		})
	}
}

func TestScaleToZeroAndBackAfterRolledBackOrFailedKeepsServingVersionActive(t *testing.T) {
	for _, topStatus := range []string{"ROLLED_BACK", "FAILED"} {
		for _, clearTasks := range []bool{true, false} {
			name := topStatus + "/fake-docker-default"
			if clearTasks {
				name = topStatus + "/cleared-tasks"
			}
			t.Run(name, func(t *testing.T) {
				h := newHarness(t)
				serving := h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: "1.0.0", container: "dev-qits-x", detail: "[serving 1.0.0]"})
				top := h.seedDeployment(depSeed{app: "qits-x", status: topStatus, version: "2.0.0", container: "dev-qits-x", detail: "[2.0.0 failed]"})
				h.docker.Put("dev-qits-x", &fakeSvc{
					Image: "registry.qits.wohlben.eu/qits/qits-x:1.0.0", DeploymentID: serving.ID, Tasks: "Running", Replicas: 1,
				})

				res0, err := h.e.Scale(h.ctx, h.appID("qits-x"), ip(0), "alice")
				if err != nil {
					t.Fatal(err)
				}
				if res0.DeploymentID != serving.ID {
					t.Fatalf("scale 0 targeted %s, want %s", res0.DeploymentID, serving.ID)
				}
				h.drain()
				if got := h.deployment(serving.ID); got.Status != "SCALED_TO_ZERO" || !strings.HasPrefix(deref(got.Detail), "[scaled to 0 by alice at ") {
					t.Fatalf("serving after scale 0: %+v", got)
				}
				if got := h.deployment(top.ID); got.Status != topStatus || deref(got.Detail) != "[2.0.0 failed]" {
					t.Fatalf("top row mutated by scale 0: %+v", got)
				}

				if clearTasks {
					h.docker.Service("dev-qits-x").Tasks = ""
					h.e.Observer.ObserveOnce(h.ctx)
					if got := h.deployment(serving.ID); got.Status != "SCALED_TO_ZERO" {
						t.Fatalf("serving while stopped: %s", got.Status)
					}
					if got := h.deployment(top.ID); got.Status != topStatus {
						t.Fatalf("top while stopped: %s", got.Status)
					}
				}

				res1, err := h.e.Scale(h.ctx, h.appID("qits-x"), ip(1), "bob")
				if err != nil {
					t.Fatal(err)
				}
				if res1.DeploymentID != serving.ID {
					t.Fatalf("scale 1 targeted %s, want %s", res1.DeploymentID, serving.ID)
				}
				h.drain()
				if got := h.deployment(serving.ID); got.Status != "SCALED_TO_ZERO" || !strings.HasPrefix(deref(got.Detail), "[scaled to 1 by bob at ") {
					t.Fatalf("serving after scale 1: %+v", got)
				}
				if got := h.deployment(top.ID); got.Status != topStatus || deref(got.Detail) != "[2.0.0 failed]" {
					t.Fatalf("top row mutated by scale 1: %+v", got)
				}

				if clearTasks {
					h.docker.Service("dev-qits-x").Tasks = "Running"
				}
				h.e.Observer.ObserveOnce(h.ctx)
				if got := h.deployment(serving.ID); got.Status != "ACTIVE" {
					t.Fatalf("serving after observe: %+v", got)
				}
				if got := h.deployment(top.ID); got.Status != topStatus || deref(got.Detail) != "[2.0.0 failed]" {
					t.Fatalf("top after observe: %+v", got)
				}
				activeEv := h.events.named("DeploymentActive")
				if len(activeEv) != 1 || activeEv[0].Payload["version"] != "1.0.0" {
					t.Fatalf("events: %+v", activeEv)
				}
			})
		}
	}
}

func TestRestartAfterRolledBackOrFailedStampsServingRowAndLeavesFailedUntouched(t *testing.T) {
	for _, topStatus := range []string{"ROLLED_BACK", "FAILED"} {
		t.Run(topStatus, func(t *testing.T) {
			h := newHarness(t)
			serving := h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: "1.0.0", container: "dev-qits-x", detail: "[serving 1.0.0]"})
			top := h.seedDeployment(depSeed{app: "qits-x", status: topStatus, version: "2.0.0", container: "dev-qits-x", detail: "[2.0.0 failed]"})
			h.docker.Put("dev-qits-x", &fakeSvc{Image: "x/qits-x:1.0.0", DeploymentID: serving.ID, Tasks: "Running", Replicas: 1})

			res, err := h.e.Restart(h.ctx, h.appID("qits-x"), "alice")
			if err != nil {
				t.Fatal(err)
			}
			if res.DeploymentID != serving.ID {
				t.Fatalf("restart targeted %s, want %s", res.DeploymentID, serving.ID)
			}
			h.drain()
			if got := h.deployment(serving.ID); got.Status != "ACTIVE" || !strings.HasPrefix(deref(got.Detail), "[restarted by alice at ") {
				t.Fatalf("serving after restart: %+v", got)
			}
			if got := h.deployment(top.ID); got.Status != topStatus || deref(got.Detail) != "[2.0.0 failed]" {
				t.Fatalf("top row mutated by restart: %+v", got)
			}
		})
	}
}

func TestScaleAndRestartOnFirstFailedDeploymentWithContainerTargetThatRow(t *testing.T) {
	h := newHarness(t)
	first := h.seedDeployment(depSeed{app: "qits-x", status: "FAILED", version: "1.0.0", container: "dev-qits-x", detail: "[boot failed]"})
	h.docker.Put("dev-qits-x", &fakeSvc{Image: "x/qits-x:1.0.0", DeploymentID: first.ID, Tasks: "Failed", Replicas: 1})

	res, err := h.e.Restart(h.ctx, h.appID("qits-x"), "alice")
	if err != nil || res.DeploymentID != first.ID {
		t.Fatalf("restart: %v %+v", err, res)
	}
	h.drain()
	if got := h.deployment(first.ID); got.Status != "FAILED" || !strings.HasPrefix(deref(got.Detail), "[restarted by alice at ") {
		t.Fatalf("after restart: %+v", got)
	}

	res, err = h.e.Scale(h.ctx, h.appID("qits-x"), ip(0), "bob")
	if err != nil || res.DeploymentID != first.ID {
		t.Fatalf("scale 0: %v %+v", err, res)
	}
	h.drain()
	if got := h.deployment(first.ID); got.Status != "SCALED_TO_ZERO" || !strings.HasPrefix(deref(got.Detail), "[scaled to 0 by bob at ") {
		t.Fatalf("after scale 0: %+v", got)
	}
}

func TestScaleAndRestartOnGoneUnderRolledBackTargetGoneRow(t *testing.T) {
	h := newHarness(t)
	gone := h.seedDeployment(depSeed{app: "qits-x", status: "GONE", version: "1.0.0", container: "dev-qits-x", detail: "[gone]"})
	rb := h.seedDeployment(depSeed{app: "qits-x", status: "ROLLED_BACK", version: "2.0.0", container: "dev-qits-x", detail: "[rolled back]"})
	h.docker.Put("dev-qits-x", &fakeSvc{Image: "x/qits-x:1.0.0", DeploymentID: gone.ID, Tasks: "", Replicas: 1})

	res, err := h.e.Restart(h.ctx, h.appID("qits-x"), "alice")
	if err != nil || res.DeploymentID != gone.ID {
		t.Fatalf("restart: %v %+v", err, res)
	}
	h.drain()
	if got := h.deployment(gone.ID); got.Status != "GONE" || !strings.HasPrefix(deref(got.Detail), "[restarted by alice at ") {
		t.Fatalf("gone after restart: %+v", got)
	}
	if got := h.deployment(rb.ID); got.Status != "ROLLED_BACK" || deref(got.Detail) != "[rolled back]" {
		t.Fatalf("rb after restart: %+v", got)
	}

	res, err = h.e.Scale(h.ctx, h.appID("qits-x"), ip(0), "bob")
	if err != nil || res.DeploymentID != gone.ID {
		t.Fatalf("scale 0: %v %+v", err, res)
	}
	h.drain()
	if got := h.deployment(gone.ID); got.Status != "SCALED_TO_ZERO" || !strings.HasPrefix(deref(got.Detail), "[scaled to 0 by bob at ") {
		t.Fatalf("gone after scale 0: %+v", got)
	}
	if got := h.deployment(rb.ID); got.Status != "ROLLED_BACK" || deref(got.Detail) != "[rolled back]" {
		t.Fatalf("rb after scale 0: %+v", got)
	}
}

func TestScaleAndRestartWhileWatchedDeploymentSettlesUpdateTheWinningRow(t *testing.T) {
	for _, op := range []string{"scale", "restart"} {
		for _, verdict := range []string{"completed", "rollback_completed"} {
			t.Run(op+"/"+verdict, func(t *testing.T) {
				h := newHarness(t)
				h.running("", "qits-x")
				oldRow := h.deployments("qits-x")[0]
				h.sends("qits-x", "2.0.0", plain)
				h.begins("qits-x", 1)
				newRow := h.deployments("qits-x")[0]
				if newRow.Status != "STARTING" || oldRow.Status != "ACTIVE" {
					t.Fatalf("expected watched 2.0.0 STARTING over 1.0.0 ACTIVE, got %+v / %+v", newRow.Status, oldRow.Status)
				}

				var err error
				if op == "scale" {
					_, err = h.e.Scale(h.ctx, h.appID("qits-x"), ip(0), "alice")
				} else {
					_, err = h.e.Restart(h.ctx, h.appID("qits-x"), "alice")
				}
				if err != nil {
					t.Fatal(err)
				}

				h.docker.End("dev-qits-x", verdict, "verdict detail")

				if verdict == "completed" {
					if op == "scale" {
						waitFor(t, func() bool { return h.deployment(newRow.ID).Status == "SCALED_TO_ZERO" })
						if got := h.deployment(newRow.ID); !strings.HasPrefix(deref(got.Detail), "[scaled to 0 by alice at ") {
							t.Fatalf("new row detail: %q", deref(got.Detail))
						}
					} else {
						waitFor(t, func() bool {
							return strings.HasPrefix(deref(h.deployment(newRow.ID).Detail), "[restarted by alice at ")
						})
						if got := h.deployment(newRow.ID); got.Status != "ACTIVE" {
							t.Fatalf("new row status: %s", got.Status)
						}
					}
					if got := h.deployment(oldRow.ID); got.Status != "DECOMMISSIONED" || strings.Contains(deref(got.Detail), "[scaled to ") || strings.Contains(deref(got.Detail), "[restarted by ") {
						t.Fatalf("old row should be DECOMMISSIONED and unstamped: %+v", got)
					}
				} else {
					if op == "scale" {
						waitFor(t, func() bool { return h.deployment(oldRow.ID).Status == "SCALED_TO_ZERO" })
						if got := h.deployment(oldRow.ID); !strings.HasPrefix(deref(got.Detail), "[scaled to 0 by alice at ") {
							t.Fatalf("old row detail: %q", deref(got.Detail))
						}
					} else {
						waitFor(t, func() bool {
							return strings.HasPrefix(deref(h.deployment(oldRow.ID).Detail), "[restarted by alice at ")
						})
						if got := h.deployment(oldRow.ID); got.Status != "ACTIVE" {
							t.Fatalf("old row status: %s", got.Status)
						}
					}
					if got := h.deployment(newRow.ID); got.Status != "ROLLED_BACK" || strings.Contains(deref(got.Detail), "[scaled to ") || strings.Contains(deref(got.Detail), "[restarted by ") {
						t.Fatalf("rolled-back row should be unstamped: %+v", got)
					}
				}
			})
		}
	}
}

// ---------------------------------------------------------------- start / redeploy / rollback refusals

// actionRefusals covers resolveActiveForAction and the self/platform guards each lever shares.
func TestStartRedeployRollbackRefusals(t *testing.T) {
	h := newHarness(t)
	h.seedDeployment(depSeed{app: "qits-inflight", status: "ACTIVE", version: "1", container: "c"})
	h.seedDeployment(depSeed{app: "qits-inflight", status: "QUEUED", version: "2"})
	h.seedDeployment(depSeed{app: "qits-failed", status: "FAILED", version: "1"})
	h.seedDeployment(depSeed{app: "qits-norequest", status: "ACTIVE", version: "1", container: "c"})
	d := h.seedDeployment(depSeed{app: "qits-norepo", status: "ACTIVE", version: "1", container: "c"})
	h.seedRequest(reqSeed{app: "qits-norepo", version: "1", settled: true, depID: d.ID})

	type lever func(id string) error
	levers := map[string]lever{
		"start":    func(id string) error { _, err := h.e.Start(h.ctx, id); return err },
		"redeploy": func(id string) error { _, err := h.e.Redeploy(h.ctx, id); return err },
		"rollback": func(id string) error {
			_, err := h.e.Rollback(h.ctx, id, &RollbackRequest{Version: "0.9", Reason: "bad"}, "a")
			return err
		},
	}
	cases := []struct {
		id     string
		status int
		msg    string
	}{
		{"bad-id", 400, "is not an application id"},
		{"platform:qits-x", 404, "names no tier"},
		{"unknown-tier:qits-x", 404, "No such environment: unknown-tier"},
		{h.appID("qits-none"), 404, "nothing has ever been deployed"},
		{h.appID("qits-inflight"), 409, "is QUEUED: it decides what runs"},
		{h.appID("qits-failed"), 409, "has no ACTIVE deployment"},
		{h.appID("qits-norequest"), 409, "no release request is on record"},
		{h.appID("qits-norepo"), 409, "names no released version of a repository"},
	}
	for name, fn := range levers {
		for _, c := range cases {
			t.Run(name+" "+c.id, func(t *testing.T) {
				err := fn(c.id)
				if got := statusOf(t, err); got != c.status {
					t.Fatalf("status %d: %v", got, err)
				}
				mustContain(t, err.Error(), c.msg)
			})
		}
	}
	if len(h.e.workCh) != 0 {
		t.Fatal("nothing queued by a refusal")
	}
}

// qits-4768: the levers compared with the deployer's old name only, so its live one passed. Only a
// start is refused: a redeploy works, and says that the deployer replaces itself.
func TestStartRefusesTheDeployerAndARedeploySaysItReplacesItself(t *testing.T) {
	const live = "qits-deployments-goservice"
	for _, c := range []struct {
		name, app, self, started string // self "" is a docker that does not answer
		own                      bool
	}{
		{"the live name", live, "dev-" + live, live, true},
		{"the live name while docker is silent", live, "", "", true},
		{"the old name while docker is silent", "qits-deployments", "", live, true},
		{"a later name, by what it was started with", "qits-deployer", "", "qits-deployer", true},
		{"a later name, by docker", "qits-deployer", "dev-qits-deployer", "", true},
		{"another application", "qits-x", "dev-" + live, live, false},
		{"another application while docker is silent", "qits-x", "", live, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			t.Setenv(domain.EnvApplication, c.started)
			h.docker.Self = c.self
			h.served(c.app, "1.0.0")
			_, err := h.e.Start(h.ctx, h.appID(c.app))
			if c.own {
				if err == nil || statusOf(t, err) != http.StatusConflict || len(h.e.workCh) != 0 {
					t.Fatalf("start: %v, queued %d", err, len(h.e.workCh))
				}
				mustContain(t, err.Error(), c.app+" is this deployer")
			} else if err != nil || len(h.e.workCh) != 1 {
				t.Fatalf("start: %v, queued %d", err, len(h.e.workCh))
			}
			queued := len(h.e.workCh)
			res, err := h.e.Redeploy(h.ctx, h.appID(c.app))
			if err != nil || len(h.e.workCh) != queued+1 {
				t.Fatalf("redeploy: %v, queued %d", err, len(h.e.workCh)-queued)
			}
			if !c.own {
				if res.Note != "" {
					t.Fatal(res.Note)
				}
				return
			}
			mustContain(t, res.Note, "it now replaces itself")
			mustContain(t, res.Note, res.DeploymentID)
		})
	}
}

func TestAReleaseARedeployAndARolloutUpdateTheDeployer(t *testing.T) {
	const app = "qits-deployments-goservice"
	for name, update := range map[string]func(h *harness){
		"release": func(h *harness) { h.announce(rel{app: app, version: "1.0.1"}) },
		"redeploy": func(h *harness) {
			if _, err := h.e.Redeploy(h.ctx, h.appID(app)); err != nil {
				h.t.Fatal(err)
			}
			h.drain()
		},
		"rollout": func(h *harness) {
			if err := h.e.QueueRedeployLive(h.ctx, app, "dev", "the certificate rotated"); err != nil {
				h.t.Fatal(err)
			}
			h.drain()
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			t.Setenv(domain.EnvApplication, app)
			h.docker.Self = "dev-" + app
			h.docker.Put("dev-"+app, &fakeSvc{Image: "old", Tasks: "Running"})
			h.spec("1.0.0", "routes: /deployments\n")
			h.spec("1.0.1", "routes: /deployments\n")
			h.served(app, "1.0.0")
			update(h)
			// The next process adopts the row.
			if rows := h.deployments(app); len(rows) != 2 || rows[0].Status != "STARTING" {
				t.Fatalf("rows %+v", rows)
			}
			if len(h.docker.CallsLike("service", "update")) == 0 {
				t.Fatal("the service was not updated")
			}
		})
	}
}

func TestTheStartRedeploysTheNewestActiveVersionOnTheClaimsAsTheyAre(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	active := h.served("qits-x", "1.0.0")
	res, err := h.e.Start(h.ctx, h.appID("qits-x"))
	if err != nil {
		t.Fatal(err)
	}
	if res.DeploymentID != active.ID || res.Version != "1.0.0" || deref(res.EnvironmentName) != h.env.Name {
		t.Fatalf("response %+v", res)
	}
	h.drain()
	rows := h.deployments("qits-x")
	if len(rows) != 2 || rows[0].Status != "ACTIVE" || deref(rows[0].Version) != "1.0.0" || rows[1].Status != "DECOMMISSIONED" {
		t.Fatalf("rows %+v", rows)
	}
}

func TestARedeployDeploysTheServingVersionAgainAsADeploymentOfItsOwn(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\nupdate_order: stop-first\n")
	active := h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: "1.0.0", container: "dev-qits-x"})
	// Found by application and version when no request points at the deployment itself.
	h.seedRequest(reqSeed{app: "qits-x", version: "1.0.0", repo: "repo-x", settled: true})
	res, err := h.e.Redeploy(h.ctx, h.appID("qits-x"))
	if err != nil {
		t.Fatal(err)
	}
	if res.DeploymentID == active.ID || !slices.Equal(res.Services, []string{"dev-qits-x"}) || len(res.VariantsNotRedeployed) != 0 {
		t.Fatalf("response %+v", res)
	}
	h.drain()
	row := h.deployment(res.DeploymentID)
	if row.Status != "ACTIVE" || deref(row.Version) != "1.0.0" || deref(row.CommitSha) != "sha-1.0.0" {
		t.Fatalf("row %+v", row)
	}
	if h.deployment(active.ID).Status != "DECOMMISSIONED" {
		t.Fatal("the predecessor is decommissioned")
	}
}

func TestAVariantIsRedeployedAloneFromItsOwnFile(t *testing.T) {
	h := newHarness(t)
	h.git.file("1.0.0", ".config/qits/deployments.private.yml", "exposure: private\ninherit_settings: A\n", "sha-v")
	h.spec("1.0.0", "application: qits-edge\nroutes: /edge\nvariants: private\n")
	d := h.seedDeployment(depSeed{app: "qits-edge-private", status: "ACTIVE", version: "1.0.0", container: "dev-qits-edge-private"})
	h.seedRequest(reqSeed{app: "qits-edge-private", version: "1.0.0", repo: "repo-edge", variant: "private", settled: true, depID: d.ID})
	res, err := h.e.Redeploy(h.ctx, h.appID("qits-edge-private"))
	if err != nil {
		t.Fatal(err)
	}
	h.drain()
	if row := h.deployment(res.DeploymentID); row.Status != "ACTIVE" || deref(row.CommitSha) != "sha-v" {
		t.Fatalf("row %+v", row)
	}
	if pulls := h.docker.CallsLike("pull"); len(pulls) != 1 || !strings.HasSuffix(pulls[0][1], "/qits/qits-edge:1.0.0") {
		t.Fatalf("a variant runs its main application's image, and it alone is redeployed: %v", pulls)
	}
}

// A redeploy never falls back on the defaults: they would take the live service's TLS, routes,
// volumes and resources away.
func TestARedeployWhoseFileCannotBeReadChangesNothing(t *testing.T) {
	for name, c := range map[string]struct {
		serve func(h *harness)
		want  string
	}{
		"the git host refuses": {func(h *harness) { h.git.answer("1.0.0", specPath, 400, "bad") }, "400"},
		"the file is gone":     {func(h *harness) { h.git.forget("1.0.0", specPath) }, "has no " + specPath},
		"the file is refused":  {func(h *harness) { h.spec("1.0.0", "nonsense: 1\n") }, "unknown key"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			active := h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: "1.0.0", container: "dev-qits-x"})
			h.seedRequest(reqSeed{app: "qits-x", version: "1.0.0", repo: "repo-x", settled: true, depID: active.ID})
			c.serve(h)
			res, err := h.e.Redeploy(h.ctx, h.appID("qits-x"))
			if err != nil {
				t.Fatal(err)
			}
			h.drain()
			row := h.deployment(res.DeploymentID)
			if row.Status != "FAILED" || !strings.Contains(deref(row.Detail), "nothing was changed") || !strings.Contains(deref(row.Detail), c.want) {
				t.Fatalf("row %s %s", row.Status, deref(row.Detail))
			}
			if h.deployment(active.ID).Status != "ACTIVE" || len(h.docker.CallsLike("service", "update"))+len(h.docker.CallsLike("service", "create")) != 0 {
				t.Fatal("the serving deployment stays as it is")
			}
			if len(h.events.named("DeploymentFailed")) != 1 {
				t.Fatalf("events %v", h.events.names())
			}
		})
	}
}

func TestRedeployOneRecordsAnInsertFailureAndStops(t *testing.T) {
	h := newHarness(t)
	existing := h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: "1"})
	h.e.redeployOne(h.ctx, redeployJob{depID: existing.ID, appName: "qits-x", tier: h.env, reqRow: store.PdDeploymentRequest{RepoID: sp("r")}, version: "1"})
	if len(h.deployments("qits-x")) != 1 || len(h.docker.Calls) != 0 {
		t.Fatal("a duplicate id inserts and runs nothing")
	}
}

func TestQueueRedeployLive(t *testing.T) {
	h := newHarness(t)
	var logs bytes.Buffer
	h.e.Log = slog.New(slog.NewTextHandler(&logs, nil))
	h.served("qits-x", "1.0.0")
	if err := h.e.QueueRedeployLive(h.ctx, "qits-x", "dev", "the certificate rotated"); err != nil {
		t.Fatal(err)
	}
	if len(h.e.workCh) != 1 || strings.Count(logs.String(), "queuing rollout redeploy") != 1 {
		t.Fatalf("one redeploy queued and logged, got %d: %s", len(h.e.workCh), logs.String())
	}
	if err := h.e.QueueRedeployLive(h.ctx, "qits-x", "nowhere", "x"); err == nil {
		t.Fatal("an unknown tier is an error")
	}
	h.seedDeployment(depSeed{app: "qits-x", status: "STARTING", version: "1.0.1"})
	if err := h.e.QueueRedeployLive(h.ctx, "qits-x", "dev", "x"); err == nil {
		t.Fatal("a redeploy while another deployment is starting is refused")
	}
	if len(h.e.workCh) != 1 || strings.Count(logs.String(), "queuing rollout redeploy") != 1 {
		t.Fatalf("a refused redeploy queues and logs nothing, got %d: %s", len(h.e.workCh), logs.String())
	}
}

func TestRollback(t *testing.T) {
	setup := func(t *testing.T) (*harness, store.PdDeployment) {
		h := newHarness(t)
		old := h.served("qits-x", "1.0.0")
		_ = old
		h.seedDeployment(depSeed{app: "qits-x", status: "FAILED", version: "1.0.1"})
		h.seedDeployment(depSeed{app: "qits-x", status: "DECOMMISSIONED", version: "1.0.2", container: "dev-qits-x"})
		if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment SET status = 'DECOMMISSIONED' WHERE id = $1", old.ID); err != nil {
			t.Fatal(err)
		}
		active := h.served("qits-x", "1.0.3")
		return h, active
	}

	t.Run("a rollback puts the earlier served version back and announces the decision", func(t *testing.T) {
		h, active := setup(t)
		h.spec("1.0.0", "routes: /x\n")
		res, err := h.e.Rollback(h.ctx, h.appID("qits-x"), &RollbackRequest{Version: " 1.0.0 ", Reason: " broke checkout "}, "")
		if err != nil {
			t.Fatal(err)
		}
		if res.FromVersion != "1.0.3" || res.ToVersion != "1.0.0" || res.DeploymentID != active.ID {
			t.Fatalf("response %+v", res)
		}
		ev := h.events.named("ApplicationRollbackRequested")
		if len(ev) != 1 || ev[0].Payload["reason"] != "broke checkout" || ev[0].Payload["requestedBy"] != "an operator" || ev[0].Payload["fromVersion"] != "1.0.3" {
			t.Fatalf("events %v", ev)
		}
		h.drain()
		if active := h.events.named("DeploymentActive"); len(active) != 1 || active[0].Parent != ev[0].ID {
			t.Fatalf("the rollback's deployment names the request %s as its cause: %+v", ev[0].ID, active)
		}
		rows := h.deployments("qits-x")
		if rows[0].Status != "ACTIVE" || deref(rows[0].Version) != "1.0.0" || rows[0].CausationID == nil {
			t.Fatalf("rows %+v", rows[0])
		}
		if h.deployment(active.ID).Status != "DECOMMISSIONED" {
			t.Fatal("the rolled-back deployment is decommissioned")
		}
		// The rolled-back version stays through an observation pass.
		h.e.Observer.ObserveOnce(h.ctx)
		if h.deployments("qits-x")[0].Status != "ACTIVE" {
			t.Fatal("stays")
		}
	})
	t.Run("a rollback whose image is gone ends IMAGE_MISSING and the serving deployment stays", func(t *testing.T) {
		h, active := setup(t)
		h.spec("1.0.2", "routes: /x\n")
		h.docker.SetScript(func(args []string) (swarm.CmdResult, bool) {
			if args[0] == "pull" {
				return failRes("manifest unknown"), true
			}
			return swarm.CmdResult{}, false
		})
		if _, err := h.e.Rollback(h.ctx, h.appID("qits-x"), &RollbackRequest{Version: "1.0.2", Reason: "r"}, "alice"); err != nil {
			t.Fatal(err)
		}
		h.drain()
		if rows := h.deployments("qits-x"); rows[0].Status != "IMAGE_MISSING" {
			t.Fatalf("rows %+v", rows[0])
		}
		if h.deployment(active.ID).Status != "ACTIVE" {
			t.Fatal("serving deployment stays")
		}
	})
	t.Run("the body is checked before anything is read", func(t *testing.T) {
		h := newHarness(t)
		cases := []struct {
			req *RollbackRequest
			id  string
			msg string
		}{
			{nil, h.appID("qits-x"), "the rollback body must be"},
			{&RollbackRequest{Version: "1", Reason: "r"}, "bad", "is not an application id"},
			{&RollbackRequest{Version: " ", Reason: "r"}, h.appID("qits-x"), "version is required"},
			{&RollbackRequest{Version: "1", Reason: ""}, h.appID("qits-x"), "reason is required"},
			{&RollbackRequest{Version: "1", Reason: strings.Repeat("x", 501)}, h.appID("qits-x"), "at most 500 characters, and this one is 501"},
		}
		for _, c := range cases {
			_, err := h.e.Rollback(h.ctx, c.id, c.req, "a")
			if statusOf(t, err) != 400 {
				t.Fatalf("%v", err)
			}
			mustContain(t, err.Error(), c.msg)
		}
	})
	t.Run("only a version that served here and is not serving now is accepted", func(t *testing.T) {
		h, _ := setup(t)
		for _, v := range []string{"1.0.1", "1.0.3", "9.9.9"} {
			_, err := h.e.Rollback(h.ctx, h.appID("qits-x"), &RollbackRequest{Version: v, Reason: "r"}, "a")
			if statusOf(t, err) != 409 {
				t.Fatalf("%s: %v", v, err)
			}
			mustContain(t, err.Error(), "has never served "+v+" in dev (serving 1.0.3)")
		}
	})
	t.Run("a version served only before a retirement is no rollback target", func(t *testing.T) {
		h := newHarness(t)
		t0 := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
		h.seedDeployment(depSeed{app: "qits-x", status: "DECOMMISSIONED", version: "1.0.0", container: "dev-qits-x", created: t0})
		h.seedDeployment(depSeed{app: "qits-x", status: "DECOMMISSIONED", version: "1.1.0", container: "dev-qits-x", created: t0.Add(30 * time.Minute)})
		if err := h.q.InsertDecommission(h.ctx, store.InsertDecommissionParams{
			ID: ids.New().String(), ApplicationName: "qits-x", EnvironmentID: &h.env.ID, DecommissionedAt: t0.Add(10 * time.Minute),
			Repositories: []byte(`[]`), PurgeOutcome: "PURGED",
		}); err != nil {
			t.Fatal(err)
		}
		d := h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: "1.2.0", container: "dev-qits-x", created: t0.Add(time.Hour)})
		h.seedRequest(reqSeed{app: "qits-x", version: "1.2.0", repo: "repo-qits-x", settled: true, depID: d.ID})
		h.spec("1.0.0", "routes: /x\n")
		h.spec("1.1.0", "routes: /x\n")
		_, err := h.e.Rollback(h.ctx, h.appID("qits-x"), &RollbackRequest{Version: "1.0.0", Reason: "r"}, "a")
		if statusOf(t, err) != 409 {
			t.Fatalf("%v", err)
		}
		mustContain(t, err.Error(), "has never served 1.0.0 in dev since it was retired")
		if _, err := h.e.Rollback(h.ctx, h.appID("qits-x"), &RollbackRequest{Version: "1.1.0", Reason: "r"}, "a"); err != nil {
			t.Fatalf("a version served after the revival still rolls back: %v", err)
		}
	})
	t.Run("a stop-first or undeclared application is rolled back by a person", func(t *testing.T) {
		h, _ := setup(t)
		_, err := h.e.Rollback(h.ctx, h.appID("qits-x"), &RollbackRequest{Version: "1.0.0", Reason: "r"}, "a")
		mustContain(t, err.Error(), "declares no .config/qits/deployments.yml at 1.0.0")
		h.spec("1.0.0", "update_order: stop-first\n")
		_, err = h.e.Rollback(h.ctx, h.appID("qits-x"), &RollbackRequest{Version: "1.0.0", Reason: "r"}, "a")
		mustContain(t, err.Error(), "is stop-first at 1.0.0")
		h.spec("1.0.0", "bogus\n")
		_, err = h.e.Rollback(h.ctx, h.appID("qits-x"), &RollbackRequest{Version: "1.0.0", Reason: "r"}, "a")
		if statusOf(t, err) != http.StatusBadGateway {
			t.Fatal(err)
		}
		h.git.answer("1.0.0", specPath, 503, "")
		_, err = h.e.Rollback(h.ctx, h.appID("qits-x"), &RollbackRequest{Version: "1.0.0", Reason: "r"}, "a")
		if statusOf(t, err) != http.StatusBadGateway {
			t.Fatal(err)
		}
	})
}

// ---------------------------------------------------------------- retire

func TestAnActiveApplicationIsRetiredCompletely(t *testing.T) {
	h := newHarness(t)
	h.certSrv.handle(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	older := h.seedDeployment(depSeed{app: "qits-x", status: "FAILED", version: "0.9", detail: "[pull failed]"})
	held := h.seedDeployment(depSeed{app: "qits-x", status: "SPEC_UNREADABLE", version: "1.0"})
	active := h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: "1.1", container: "dev-qits-x"})
	h.docker.Put("dev-qits-x", &fakeSvc{Tasks: "Running", Labels: map[string]string{domain.LabelExposure: "private"}})
	if _, _, err := h.e.Topology.UpsertService(h.ctx, "qits-x", topology.UpsertServiceRequest{EnvironmentIds: []string{h.env.ID}}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.q.UpsertSetting(h.ctx, store.UpsertSettingParams{ID: ids.New().String(), ApplicationName: "qits-x", EnvironmentName: "dev", SettingKey: "K", Value: "v", UpdatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}

	dbName := "qits_x"
	resID := ids.New().String()
	if _, err := h.q.InsertResource(h.ctx, store.InsertResourceParams{ID: resID, ApplicationName: "qits-x", EnvironmentName: &h.env.Name, ResourceName: "db",
		ResourceType: "postgresql", DatabaseName: &dbName, RoleName: &dbName, Password: "pw", CreatedAt: time.Now(), Server: "private"}); err != nil {
		t.Fatal(err)
	}

	res, err := h.e.Retire(h.ctx, h.appID("qits-x"), nil, "alice")
	if err != nil {
		t.Fatal(err)
	}
	if res.ServiceName != "dev-qits-x" || res.PreviousStatus != "ACTIVE" || res.DeploymentID != active.ID {
		t.Fatalf("response %+v", res)
	}
	// qits-5690: the answer names the database and the time after which it is deleted.
	if len(res.Databases) != 1 || res.Databases[0].Name != dbName || res.Databases[0].DropAfter == nil {
		t.Fatalf("databases %+v", res.Databases)
	}
	dropAfter := *res.Databases[0].DropAfter
	mustContain(t, res.DatabaseNotice, "The database qits_x is deleted for good after "+dropAfter.Format(time.RFC3339))
	mustContain(t, res.DatabaseNotice, "qits deployments retire --application qits-x --environment dev --keep-database")
	h.drain()

	if got := h.deployment(active.ID); got.Status != "DECOMMISSIONED" || !strings.HasPrefix(deref(got.Detail), "[decommissioned by alice at ") {
		t.Fatalf("active %+v", got)
	}
	if got := h.deployment(held.ID); got.Status != "DECOMMISSIONED" {
		t.Fatal("a SPEC_UNREADABLE row stops being retried wherever it sits")
	}
	if got := h.deployment(older.ID); got.Status != "FAILED" || deref(got.Detail) != "[pull failed]" {
		t.Fatal("every older row keeps the word it earned")
	}
	if h.docker.Service("dev-qits-x") != nil {
		t.Fatal("service removed")
	}
	if _, err := h.q.GetServiceByName(h.ctx, "qits-x"); err == nil {
		t.Fatal("catalog entry removed")
	}
	if rows, _ := h.q.ListSettings(h.ctx, store.ListSettingsParams{Column1: "qits-x", Column2: "dev"}); len(rows) != 0 {
		t.Fatal("settings removed")
	}
	active2 := h.events.named("DeploymentActive")
	if len(active2) != 1 || len(active2[0].Payload["endpoints"].([]any)) != 0 || active2[0].Payload["exposure"] != "private" {
		t.Fatalf("retirement announcement %v", active2)
	}
	if calls := h.certSrv.recorded(); len(calls) != 1 || calls[0].Method != http.MethodDelete {
		t.Fatalf("own certificate released: %+v", calls)
	}
	// qits-4313: the database stays for now, with a drop date seven days out.
	drop, err := h.q.GetResourceDrop(h.ctx, resID)
	if err != nil || drop.Reason != "retired" || time.Until(drop.DropAfter) < 7*24*time.Hour-time.Minute || !drop.DropAfter.Equal(dropAfter) {
		t.Fatalf("drop date %+v %v", drop, err)
	}
	if _, err := h.q.GetResourceOne(h.ctx, store.GetResourceOneParams{ApplicationName: "qits-x", EnvironmentName: &h.env.Name, ResourceName: "db"}); err != nil {
		t.Fatalf("the row stays until the date: %v", err)
	}
}

// qits-5690: a hold is asked for with the retirement or after it, and survives a sweep in between.
func TestARetirementHoldsItsDatabase(t *testing.T) {
	h := newHarness(t)
	h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: "1.1", container: "dev-qits-x"})
	dbName, resID := "qits_x", ids.New().String()
	if _, err := h.q.InsertResource(h.ctx, store.InsertResourceParams{ID: resID, ApplicationName: "qits-x", EnvironmentName: &h.env.Name, ResourceName: "db",
		ResourceType: "postgresql", DatabaseName: &dbName, RoleName: &dbName, Password: "pw", CreatedAt: time.Now(), Server: "private"}); err != nil {
		t.Fatal(err)
	}
	retire := func(keep *bool) RetireResponse {
		t.Helper()
		res, err := h.e.Retire(h.ctx, h.appID("qits-x"), keep, "alice")
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	yes, no := true, false
	res := retire(&yes)
	// The application is live until the worker comes to it, so a sweep takes the hold away.
	if _, err := h.q.UnmarkLiveResourceDrops(h.ctx); err != nil {
		t.Fatal(err)
	}
	h.drain()
	if drop, err := h.q.GetResourceDrop(h.ctx, resID); err != nil || drop.Reason != "held" {
		t.Fatalf("held %+v %v", drop, err)
	}
	if d := res.Databases; len(d) != 1 || d[0].DropAfter != nil || deref(d[0].KeptBecause) != "it is held" {
		t.Fatalf("databases %+v", d)
	}
	mustContain(t, res.DatabaseNotice, "The database qits_x is kept: it is held.")
	mustContain(t, res.DatabaseNotice, "--no-keep-database")

	res = retire(&no)
	h.drain()
	if drop, err := h.q.GetResourceDrop(h.ctx, resID); err != nil || drop.Reason != "retired" || !drop.DropAfter.Equal(*res.Databases[0].DropAfter) {
		t.Fatalf("let go %+v %v", drop, err)
	}
	retire(&yes)
	h.drain()
	if drop, err := h.q.GetResourceDrop(h.ctx, resID); err != nil || drop.Reason != "held" {
		t.Fatalf("held after the retirement %+v %v", drop, err)
	}

	// The newest request counts, whatever waits for the worker: here only the job of the older one runs.
	retire(&no)
	retire(&yes)
	(<-h.e.workCh)(h.ctx)
	if drop, err := h.q.GetResourceDrop(h.ctx, resID); err != nil || drop.Reason != "held" {
		t.Fatalf("the newer hold %+v %v", drop, err)
	}
	h.drain()
	retire(&yes)
	retire(&no)
	(<-h.e.workCh)(h.ctx)
	if drop, err := h.q.GetResourceDrop(h.ctx, resID); err != nil || drop.Reason != "retired" {
		t.Fatalf("the newer end of the hold %+v %v", drop, err)
	}
	h.drain()

	// The sweep is deleting it.
	if _, err := h.pool.Exec(h.ctx, `UPDATE pd_resource_drop SET reason = 'dropping'`); err != nil {
		t.Fatal(err)
	}
	mustContain(t, retire(nil).DatabaseNotice, "The database qits_x is being deleted for good now")
	_, err := h.e.Retire(h.ctx, h.appID("qits-x"), &yes, "alice")
	if err == nil || statusOf(t, err) != http.StatusConflict {
		t.Fatal(err)
	}
	mustContain(t, err.Error(), "is being deleted right now, so it cannot be kept any more")
	h.drain()
}

// qits-5690: what a plain retirement answers as held is held, also when a sweep comes before its job
// and the application was deployed since the hold.
func TestAPlainRetirementRenewsAHold(t *testing.T) {
	h := newHarness(t)
	yes := true
	dbName, resID := "qits_x", ids.New().String()
	if _, err := h.q.InsertResource(h.ctx, store.InsertResourceParams{ID: resID, ApplicationName: "qits-x", EnvironmentName: &h.env.Name, ResourceName: "db",
		ResourceType: "postgresql", DatabaseName: &dbName, RoleName: &dbName, Password: "pw", CreatedAt: time.Now(), Server: "private"}); err != nil {
		t.Fatal(err)
	}
	if err := h.e.DBDrops.MarkRetired(h.ctx, "qits-x", h.env.Name, &yes); err != nil {
		t.Fatal(err)
	}
	h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: "2", container: "dev-qits-x"})
	if _, err := h.pool.Exec(h.ctx, `UPDATE pd_resource_drop SET marked_at = now() - interval '1 day'`); err != nil {
		t.Fatal(err)
	}
	res, err := h.e.Retire(h.ctx, h.appID("qits-x"), nil, "alice")
	if err != nil {
		t.Fatal(err)
	}
	mustContain(t, res.DatabaseNotice, "it is held")
	if _, err := h.q.UnmarkLiveResourceDrops(h.ctx); err != nil {
		t.Fatal(err)
	}
	h.drain()
	if drop, err := h.q.GetResourceDrop(h.ctx, resID); err != nil || drop.Reason != "held" {
		t.Fatalf("held %+v %v", drop, err)
	}
}

func TestRetireRefusals(t *testing.T) {
	h := newHarness(t)
	h.seedDeployment(depSeed{app: "qits-busy", status: "STARTING", version: "1", container: "c"})
	h.seedDeployment(depSeed{app: "qits-plat", status: "ACTIVE", version: "1", container: "c", noEnv: true})
	h.seedDeployment(depSeed{app: "qits-deployments", status: "ACTIVE", version: "1", container: "dev-qits-deployments"})
	h.docker.Self = "qits_dev-qits-deployments"
	cases := []struct {
		id     string
		status int
		msg    string
	}{
		{"bad", 400, "it reads <environmentId>:<name>"},
		{h.appID("qits-none"), 404, "nothing to retire"},
		{h.appID("qits-busy"), 409, "is STARTING, so the deploy worker still has work"},
		{"platform:qits-plat", 404, "No such environment: platform"},
		{h.appID("qits-deployments"), 409, "is this deployer's own service"},
	}
	for _, c := range cases {
		_, err := h.e.Retire(h.ctx, c.id, nil, "")
		if got := statusOf(t, err); got != c.status {
			t.Fatalf("%s: status %d (%v)", c.id, got, err)
		}
		mustContain(t, err.Error(), c.msg)
	}
	if strings.Contains(func() string { _, err := h.e.Retire(h.ctx, "bad", nil, ""); return err.Error() }(), "platform:<name>") {
		t.Fatal("the retire door uses the short id message")
	}
}

func TestRetireWithoutOptionalCollaboratorsStillRetiresTheRows(t *testing.T) {
	h := newHarness(t)
	active := h.seedDeployment(depSeed{app: "qits-x", status: "SCALED_TO_ZERO", version: "1", container: "dev-qits-x"})
	h.e.Driver, h.e.Topology, h.e.Resources, h.e.PublicClaims, h.e.Certs, h.e.Announcer = nil, nil, nil, nil, nil, nil
	if _, err := h.e.Retire(h.ctx, h.appID("qits-x"), nil, ""); err != nil {
		t.Fatal(err)
	}
	h.drain()
	if got := h.deployment(active.ID); got.Status != "DECOMMISSIONED" || !strings.Contains(deref(got.Detail), "by an operator") {
		t.Fatalf("row %+v", got)
	}
}

// ---------------------------------------------------------------- decommission

type decommissionRow struct {
	outcome string
	repos   []string
	removed []peers.RemovedArtifact
	failure string
	actor   string
}

func decommissions(h *harness, app string) []decommissionRow {
	h.t.Helper()
	rows, err := h.pool.Query(h.ctx, "SELECT purge_outcome, repositories, removed, failure_detail, actor FROM pd_decommission WHERE application_name = $1 ORDER BY decommissioned_at", app)
	if err != nil {
		h.t.Fatal(err)
	}
	defer rows.Close()
	var out []decommissionRow
	for rows.Next() {
		var r decommissionRow
		var repos, removed []byte
		var failure, actor *string
		if err := rows.Scan(&r.outcome, &repos, &removed, &failure, &actor); err != nil {
			h.t.Fatal(err)
		}
		_ = json.Unmarshal(repos, &r.repos)
		_ = json.Unmarshal(removed, &r.removed)
		r.failure, r.actor = deref(failure), deref(actor)
		out = append(out, r)
	}
	return out
}

func TestADecommissionPurgesOnceWithTheNameAndEveryRepositoryAndRecordsWhatWent(t *testing.T) {
	h := newHarness(t)
	h.artifact.handle(jsonReply(200, map[string]any{"removed": []map[string]any{{"type": "oci", "repository": "qits-x", "name": "qits/qits-x", "versions": []string{"1"}}}}))
	h.seedOrphan(owedSeed{app: "qits-x", version: "1"}) // the ledger names repository "qits-x"
	older := h.seedDeployment(depSeed{app: "qits-x", status: "SPEC_UNREADABLE", version: "0.9"})
	newest := h.seedDeployment(depSeed{app: "qits-x", status: "FAILED", version: "1", detail: "[decommissioned by bob at t0: old]\n[pull failed]"})

	res, err := h.e.Decommission(h.ctx, h.appID("qits-x"), nil, []string{"qits-x-extra"}, "alice")
	if err != nil {
		t.Fatal(err)
	}
	if deref(res.CurrentDeploymentID) != newest.ID || deref(res.PreviousStatus) != "FAILED" || !slices.Equal(res.DecommissionedIDs, []string{newest.ID, older.ID}) {
		t.Fatalf("response %+v", res)
	}
	if len(res.RemovedArtifacts) != 1 || res.RemovedArtifacts[0].Name != "qits/qits-x" {
		t.Fatalf("removed %+v", res.RemovedArtifacts)
	}
	calls := h.artifact.recorded()
	if len(calls) != 1 || calls[0].Path != "/artifacts/api/applications/qits-x/purge" || calls[0].Body != `{"project":"qits","repositories":["qits-x","qits-x-extra"]}` {
		t.Fatalf("purge calls %+v", calls)
	}
	got := h.deployment(newest.ID)
	lines := strings.Split(deref(got.Detail), "\n")
	if got.Status != "DECOMMISSIONED" || len(lines) != 2 || !strings.HasPrefix(lines[0], "[decommissioned by alice at ") || lines[1] != "[pull failed]" {
		t.Fatalf("retiring twice says the same thing once: %q", deref(got.Detail))
	}
	recs := decommissions(h, "qits-x")
	if len(recs) != 1 || recs[0].outcome != "PURGED" || !slices.Equal(recs[0].repos, []string{"qits-x", "qits-x-extra"}) || recs[0].actor != "alice" || len(recs[0].removed) != 1 {
		t.Fatalf("records %+v", recs)
	}

	// A second decommission purges again, finds nothing, and records a second run.
	h.artifact.handle(jsonReply(200, map[string]any{"removed": nil}))
	res, err = h.e.Decommission(h.ctx, h.appID("qits-x"), nil, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(res.RemovedArtifacts) != 0 || res.RemovedArtifacts == nil || len(res.DecommissionedIDs) != 0 {
		t.Fatalf("second run %+v", res)
	}
	if recs := decommissions(h, "qits-x"); len(recs) != 2 || recs[1].actor != "an operator" {
		t.Fatalf("records %+v", recs)
	}
}

func TestADecommissionWhoseLedgerCannotBeReadChangesAndPurgesNothing(t *testing.T) {
	h := newHarness(t)
	h.artifact.handle(jsonReply(200, map[string]any{"removed": nil}))
	h.seedOrphan(owedSeed{app: "qits-x", version: "1"}) // the ledger names repository "qits-x"
	dep := h.seedDeployment(depSeed{app: "qits-x", status: "FAILED", version: "1", detail: "[pull failed]"})
	repair := h.hides("pd_owed_release")

	assertUntouched := func(err error) {
		t.Helper()
		if err == nil {
			t.Fatal("expected an error, got none")
		}
		var he *domain.HTTPError
		if errors.As(err, &he) {
			t.Fatalf("a failed read is a plain error (a 500), got %+v", he)
		}
		mustContain(t, err.Error(), "so nothing was retired or purged")
		if calls := h.artifact.recorded(); len(calls) != 0 {
			t.Fatalf("purge calls %+v", calls)
		}
		if recs := decommissions(h, "qits-x"); len(recs) != 0 {
			t.Fatalf("records %+v", recs)
		}
	}

	_, err := h.e.Decommission(h.ctx, h.appID("qits-x"), nil, []string{"qits-x-extra"}, "alice")
	assertUntouched(err)
	got := h.deployment(dep.ID)
	if got.Status != "FAILED" || deref(got.Detail) != "[pull failed]" {
		t.Fatalf("deployment changed: %s %q", got.Status, deref(got.Detail))
	}

	// A name that was never deployed fails the same way.
	_, err = h.e.Decommission(h.ctx, h.appID("qits-ghost"), nil, []string{"qits-ghost"}, "alice")
	assertUntouched(err)

	// Once the ledger can be read, the same call goes through with the stored name too.
	repair()
	if _, err := h.e.Decommission(h.ctx, h.appID("qits-x"), nil, []string{"qits-x-extra"}, "alice"); err != nil {
		t.Fatal(err)
	}
	calls := h.artifact.recorded()
	if len(calls) != 1 || calls[0].Body != `{"project":"qits","repositories":["qits-x","qits-x-extra"]}` {
		t.Fatalf("purge calls %+v", calls)
	}
	if got := h.deployment(dep.ID); got.Status != "DECOMMISSIONED" {
		t.Fatalf("status %s", got.Status)
	}
	if recs := decommissions(h, "qits-x"); len(recs) != 1 || recs[0].outcome != "PURGED" {
		t.Fatalf("records %+v", recs)
	}
}

func TestDecommissionRefusals(t *testing.T) {
	h := newHarness(t)
	h.seedDeployment(depSeed{app: "qits-live", status: "ACTIVE", version: "1", container: "c"})
	h.seedDeployment(depSeed{app: "qits-stopped", status: "SCALED_TO_ZERO", version: "1", container: "c"})
	h.seedDeployment(depSeed{app: "qits-busy", status: "QUEUED", version: "1"})
	other := h.seedEnv("prod", false)
	h.seedDeployment(depSeed{app: "qits-elsewhere", status: "FAILED", version: "1", env: &other.ID})
	h.seedRequest(reqSeed{app: "qits-waiting", version: "1", repo: "r", gate: "UNMET", hold: true})
	cases := []struct {
		id     string
		repos  []string
		status int
		msg    string
	}{
		{"bad", nil, 400, "is not an application id"},
		{h.appID("qits-x"), []string{"Bad Repo"}, 400, ""},
		{h.appID("qits-never"), nil, 404, "nothing to retire"},
		{h.appID("qits-live"), nil, 409, "is ACTIVE, so this application is still deployed"},
		{h.appID("qits-stopped"), nil, 409, "is SCALED_TO_ZERO"},
		{h.appID("qits-busy"), nil, 409, "is QUEUED, so the deploy worker still has work"},
		{h.appID("qits-elsewhere"), []string{"qits-elsewhere"}, 409, "has deployments in other tiers"},
		{h.appID("qits-waiting"), []string{"qits-waiting"}, 409, "has a deployment request held for manual deployment"},
	}
	for _, c := range cases {
		_, err := h.e.Decommission(h.ctx, c.id, nil, c.repos, "a")
		if got := statusOf(t, err); got != c.status {
			t.Fatalf("%s: status %d (%v)", c.id, got, err)
		}
		mustContain(t, err.Error(), c.msg)
	}
	if len(h.artifact.recorded()) != 0 || len(decommissions(h, "qits-elsewhere")) != 0 {
		t.Fatal("a refusal purges nothing and records nothing")
	}
}

func TestANeverDeployedNameWithRepositoriesIsPurgedAndAFailedPurgeIsRecordedAndRetried(t *testing.T) {
	h := newHarness(t)
	h.artifact.handle(jsonReply(500, map[string]string{"message": "disk full"}))
	_, err := h.e.Decommission(h.ctx, h.appID("qits-ghost"), sp("qits"), []string{"qits-ghost"}, "a")
	if statusOf(t, err) != http.StatusBadGateway {
		t.Fatal(err)
	}
	mustContain(t, err.Error(), "call decommission again to retry the purge")
	recs := decommissions(h, "qits-ghost")
	if len(recs) != 1 || recs[0].outcome != "FAILED" || !strings.Contains(recs[0].failure, "qits-artifacts answered 500") {
		t.Fatalf("records %+v", recs)
	}
	h.artifact.handle(jsonReply(200, map[string]any{"removed": []any{}}))
	res, err := h.e.Decommission(h.ctx, h.appID("qits-ghost"), sp("qits"), []string{"qits-ghost"}, "a")
	if err != nil || res.CurrentDeploymentID != nil || res.PreviousStatus != nil {
		t.Fatalf("%v %+v", err, res)
	}
	if recs := decommissions(h, "qits-ghost"); len(recs) != 2 || recs[1].outcome != "PURGED" {
		t.Fatalf("records %+v", recs)
	}
}

func TestADecommissionWithoutAnArtifactsClientRecordsAnEmptyPurge(t *testing.T) {
	h := newHarness(t)
	h.e.Artifacts, h.e.Certs, h.e.PublicClaims = nil, nil, nil
	h.seedDeployment(depSeed{app: "qits-x", status: "GONE", version: "1"})
	res, err := h.e.Decommission(h.ctx, h.appID("qits-x"), sp("qits"), nil, "a")
	if err != nil || len(res.RemovedArtifacts) != 0 || res.RemovedArtifacts == nil {
		t.Fatalf("%v %+v", err, res)
	}
}

func TestParseApplicationID(t *testing.T) {
	env, app, err := parseApplicationID("platform:qits-x", false)
	if err != nil || env != nil || app != "qits-x" {
		t.Fatal(env, app, err)
	}
	env, app, err = parseApplicationID("e1:qits-x", true)
	if err != nil || *env != "e1" || app != "qits-x" {
		t.Fatal(env, app, err)
	}
	for _, bad := range []string{":x", "x:", "nocolon"} {
		if _, _, err := parseApplicationID(bad, true); err == nil {
			t.Fatalf("%q accepted", bad)
		}
	}
}

// ---------------------------------------------------------------- a redeploy the git host holds up

func TestARedeployIsRetriedUntilTheGitHostAnswers(t *testing.T) {
	h := newHarness(t)
	active := h.served("qits-x", "1.0.0")
	h.git.answer("1.0.0", specPath, http.StatusServiceUnavailable, "")
	res, err := h.e.Redeploy(h.ctx, h.appID("qits-x"))
	if err != nil {
		t.Fatal(err)
	}
	h.drain()
	h.e.RetryRedeploys(h.ctx)
	row := h.deployment(res.DeploymentID)
	if row.Status != "QUEUED" || !strings.Contains(deref(row.Detail), "could not be read yet") || len(h.events.all()) != 0 {
		t.Fatalf("row %s %s", row.Status, deref(row.Detail))
	}
	// The worker is free: another application deploys meanwhile.
	h.spec("2.0.0", "routes: /y\n")
	h.announce(rel{app: "qits-y", version: "2.0.0"})
	if h.deployments("qits-y")[0].Status != "ACTIVE" {
		t.Fatal("another deployment waits for the held one")
	}
	h.spec("1.0.0", "routes: /x\nupstream_port: 9000\n")
	h.e.RetryRedeploys(h.ctx)
	row = h.deployment(res.DeploymentID)
	if row.Status != "ACTIVE" || deref(row.Routes) != "/x" || *row.UpstreamPort != 9000 || deref(row.CommitSha) != "sha-1.0.0" || row.Detail != nil {
		t.Fatalf("row %+v", row)
	}
	if h.deployment(active.ID).Status != "DECOMMISSIONED" || len(h.deployments("qits-x")) != 2 {
		t.Fatal("one deployment, in the place of the one before")
	}
	hits := h.git.hitCount("1.0.0", specPath)
	h.e.RetryRedeploys(h.ctx)
	if h.git.hitCount("1.0.0", specPath) != hits {
		t.Fatal("a settled redeploy is not tried again")
	}
}

func TestAHeldRedeployIsRefusedAtTheDeadline(t *testing.T) {
	h := newHarness(t)
	active := h.served("qits-x", "1.0.0")
	h.git.answer("1.0.0", specPath, http.StatusServiceUnavailable, "")
	res, err := h.e.Redeploy(h.ctx, h.appID("qits-x"))
	if err != nil {
		t.Fatal(err)
	}
	h.drain()
	job := h.e.heldRedeploys[res.DeploymentID]
	job.firstAt = time.Now().Add(-2 * RedeployRetryDeadline)
	h.e.heldRedeploys[res.DeploymentID] = job
	h.e.RetryRedeploys(h.ctx)
	row := h.deployment(res.DeploymentID)
	if row.Status != "FAILED" || !strings.Contains(deref(row.Detail), "nothing was changed") || len(h.e.heldRedeploys) != 0 {
		t.Fatalf("row %s %s", row.Status, deref(row.Detail))
	}
	if h.deployment(active.ID).Status != "ACTIVE" || len(h.events.named("DeploymentFailed")) != 1 {
		t.Fatalf("events %v", h.events.names())
	}
}

func TestAHeldRedeployNeverUndoesWhatHappenedMeanwhile(t *testing.T) {
	for name, meanwhile := range map[string]func(h *harness){
		"a newer release": func(h *harness) {
			h.spec("1.0.1", "routes: /x\n")
			h.announce(rel{app: "qits-x", version: "1.0.1", repo: "repo-qits-x"})
		},
		"a stop": func(h *harness) {
			if _, err := h.e.Scale(h.ctx, h.appID("qits-x"), ip(0), "alice"); err != nil {
				h.t.Fatal(err)
			}
			h.drain()
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.served("qits-x", "1.0.0")
			h.docker.Put("dev-qits-x", &fakeSvc{Tasks: "Running", Replicas: 1})
			h.git.answer("1.0.0", specPath, http.StatusServiceUnavailable, "")
			res, err := h.e.Redeploy(h.ctx, h.appID("qits-x"))
			if err != nil {
				t.Fatal(err)
			}
			h.drain()
			meanwhile(h)
			h.spec("1.0.0", "routes: /x\n")
			h.docker.ResetCalls()
			h.e.RetryRedeploys(h.ctx)
			if row := h.deployment(res.DeploymentID); row.Status != "SUPERSEDED" || !strings.Contains(deref(row.Detail), "nothing was changed") {
				t.Fatalf("row %s %s", row.Status, deref(row.Detail))
			}
			if len(h.docker.Calls) != 0 {
				t.Fatalf("docker was asked %v", h.docker.Calls)
			}
		})
	}
}

// A git host that is down for longer than a redeploy waits fails its row; the certificate stays owed.
func TestACertificateRolloutSurvivesAGitHostThatIsDown(t *testing.T) {
	h := newHarness(t)
	d := h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: "1.0.0", container: "dev-qits-x", created: time.Now().UTC().Add(-time.Hour)})
	h.seedRequest(reqSeed{app: "qits-x", version: "1.0.0", repo: "repo-x", settled: true, depID: d.ID})
	h.docker.Put("dev-qits-x", &fakeSvc{Tasks: "Running", Replicas: 1, Labels: map[string]string{
		domain.LabelAppName: "qits-x", domain.LabelEnvironment: h.env.ID, domain.LabelTLS: "wildcard", domain.LabelCertificateSerial: "aa",
	}})
	h.certSrv.handle(jsonReply(200, map[string]any{"serial": "bb", "chain": "c", "key": "k"}))
	asked := 0
	h.e.Certs.QueueRedeploy = func(ctx context.Context, app, envName, why string) error {
		if asked++; asked == 1 {
			return errors.New("the database does not answer")
		}
		return h.e.QueueRedeployLive(ctx, app, envName, why)
	}
	h.git.answer("1.0.0", specPath, http.StatusServiceUnavailable, "")
	tick := func() {
		h.e.RetryRedeploys(h.ctx)
		h.e.Certs.RetryRollouts(h.ctx)
		h.drain()
	}
	h.e.Certs.OnIssued(h.ctx, certs.CertificateIssuedPayload{Serial: "bb"})
	tick()
	tick()
	if rows := h.deployments("qits-x"); asked != 2 || len(rows) != 2 || rows[0].Status != "QUEUED" {
		t.Fatalf("asked %d, rows %+v", asked, rows)
	}
	h.spec("1.0.0", "routes: /x\ningress: direct\ntls: wildcard\n")
	tick()
	tick()
	if rows := h.deployments("qits-x"); asked != 2 || len(rows) != 2 || rows[0].Status != "ACTIVE" {
		t.Fatalf("asked %d, rows %+v", asked, rows)
	}
	if got := h.docker.Service("dev-qits-x").Labels[domain.LabelCertificateSerial]; got != "bb" {
		t.Fatalf("serial %q", got)
	}
}

func TestAnEgressSecretSurvivesAGitHostThatIsDown(t *testing.T) {
	h := newHarness(t)
	const app = "qits-egress-goservice"
	d := h.seedDeployment(depSeed{app: app, status: "ACTIVE", version: "1.0.0", container: "dev-" + app, created: time.Now().UTC().Add(-time.Hour)})
	h.seedRequest(reqSeed{app: app, version: "1.0.0", repo: "repo-egress", settled: true, depID: d.ID})
	h.e.Egress.QueueRedeploy, h.e.Egress.SecretDebounce = h.e.QueueRedeployLive, time.Nanosecond
	h.git.answer("1.0.0", specPath, http.StatusServiceUnavailable, "")
	h.e.Egress.NotifySettingChanged(app, "dev", "QITS_EGRESS_SECRET_X")
	tick := func() {
		h.e.RetryRedeploys(h.ctx)
		h.e.Egress.Reconcile(h.ctx)
		h.drain()
	}
	tick()
	tick()
	h.spec("1.0.0", "routes: /egress\n")
	tick()
	tick()
	rows := h.deployments(app)
	if len(rows) != 2 || rows[0].Status != "ACTIVE" || rows[1].Status != "DECOMMISSIONED" {
		t.Fatalf("one redeploy with the new secret: %+v", rows)
	}
}

// ---------------------------------------------------------------- a refused deployment on top

// refusedOnTop seeds a live deployment under a newer one that never got a container.
func (h *harness) refusedOnTop(app, liveStatus string) (live, refused store.PdDeployment) {
	h.t.Helper()
	live = h.seedDeployment(depSeed{app: app, status: liveStatus, version: "1", container: "dev-" + app})
	refused = h.seedDeployment(depSeed{app: app, status: "FAILED", version: "1", detail: "[not redeployed]"})
	h.docker.Put("dev-"+app, &fakeSvc{Tasks: "Running", Replicas: 1, Labels: map[string]string{domain.LabelExposure: "private"}})
	return live, refused
}

func TestRestartAndScaleReachTheServiceUnderARefusedRedeploy(t *testing.T) {
	h := newHarness(t)
	live, refused := h.refusedOnTop("qits-x", "ACTIVE")
	res, err := h.e.Restart(h.ctx, h.appID("qits-x"), "alice")
	if err != nil || res.DeploymentID != live.ID || res.ServiceName != "dev-qits-x" {
		t.Fatalf("%v %+v", err, res)
	}
	if res, err = h.e.Scale(h.ctx, h.appID("qits-x"), ip(0), "alice"); err != nil || res.DeploymentID != live.ID {
		t.Fatalf("%v %+v", err, res)
	}
	h.drain()
	if h.docker.Service("dev-qits-x").Replicas != 0 || h.deployment(live.ID).Status != "SCALED_TO_ZERO" || h.deployment(refused.ID).Status != "FAILED" {
		t.Fatalf("rows %+v", h.deployments("qits-x"))
	}
}

func TestADecommissionIsRefusedWhileAnOlderRowIsStillDeployed(t *testing.T) {
	for _, status := range []string{"ACTIVE", "SCALED_TO_ZERO"} {
		h := newHarness(t)
		live, refused := h.refusedOnTop("qits-x", status)
		_, err := h.e.Decommission(h.ctx, h.appID("qits-x"), sp("qits"), nil, "a")
		if statusOf(t, err) != http.StatusConflict {
			t.Fatal(err)
		}
		mustContain(t, err.Error(), live.ID+" is "+status)
		if len(h.artifact.recorded()) != 0 || h.deployment(refused.ID).Status != "FAILED" {
			t.Fatal("a refusal purges and changes nothing")
		}
	}
}

// A deployment over a stopped one leaves its SCALED_TO_ZERO row, which must not bar the name forever.
func TestAStoppedOrRetiredApplicationIsStillDecommissioned(t *testing.T) {
	for name, newer := range map[string]string{"stopped": "GONE", "retired": "DECOMMISSIONED"} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.artifact.handle(jsonReply(200, map[string]any{"removed": []any{}}))
			h.seedDeployment(depSeed{app: "qits-x", status: "SCALED_TO_ZERO", version: "1", container: "dev-qits-x"})
			h.seedDeployment(depSeed{app: "qits-x", status: newer, version: "2", container: "dev-qits-x"})
			h.seedDeployment(depSeed{app: "qits-x", status: "FAILED", version: "3"})
			if _, err := h.e.Decommission(h.ctx, h.appID("qits-x"), sp("qits"), nil, "a"); err != nil {
				t.Fatal(err)
			}
			if len(h.artifact.recorded()) != 1 {
				t.Fatal("the artifacts are purged")
			}
		})
	}
}

func TestARetirementSettlesTheLiveRowUnderARefusedRedeploy(t *testing.T) {
	for _, status := range []string{"ACTIVE", "SCALED_TO_ZERO"} {
		h := newHarness(t)
		h.artifact.handle(jsonReply(200, map[string]any{"removed": []any{}}))
		live, refused := h.refusedOnTop("qits-x", status)
		if _, err := h.e.Retire(h.ctx, h.appID("qits-x"), nil, "alice"); err != nil {
			t.Fatal(err)
		}
		h.drain()
		if a, b := h.deployment(live.ID).Status, h.deployment(refused.ID).Status; a != "DECOMMISSIONED" || b != "DECOMMISSIONED" || h.docker.Service("dev-qits-x") != nil {
			t.Fatalf("live row %s, refused row %s", a, b)
		}
		if _, err := h.e.Decommission(h.ctx, h.appID("qits-x"), sp("qits"), nil, "a"); err != nil {
			t.Fatalf("a retired application is decommissioned: %v", err)
		}
	}
}

func TestARetirementNeedsDockerToAnswer(t *testing.T) {
	h := newHarness(t)
	live, _ := h.refusedOnTop("qits-x", "ACTIVE")
	h.dockerFails(func([]string) bool { return true })
	_, err := h.e.Retire(h.ctx, h.appID("qits-x"), nil, "a")
	if statusOf(t, err) != http.StatusBadGateway {
		t.Fatal(err)
	}
	h.drain()
	if h.deployment(live.ID).Status != "ACTIVE" || len(h.events.all()) != 0 {
		t.Fatal("nothing is retired and nothing is announced")
	}
}
