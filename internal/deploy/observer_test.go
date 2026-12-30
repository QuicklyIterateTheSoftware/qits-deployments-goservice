package deploy

// Ported from PdDeploymentObservationTest and PdObservedRecoveryPublishTest.

import (
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

const obsImage = "registry.qits.wohlben.eu/qits/qits-obs:"

func TestAFailedLatestRowWhoseOwnContainerIsHealthyIsRecoveredAndAnnouncedOnce(t *testing.T) {
	h := newHarness(t)
	cause := ids.New().String()
	failed := h.seedDeployment(depSeed{app: "qits-obs", status: "FAILED", version: "1.0.0", container: "dev-qits-obs", detail: "[container exited]", routes: "/recovered", causation: cause})
	h.docker.Put("dev-qits-obs", &fakeSvc{Image: obsImage + "1.0.0", DeploymentID: failed.ID, Tasks: "Running 1 second ago"})

	h.e.Observer.ObserveOnce(h.ctx)

	row := h.deployment(failed.ID)
	if row.Status != "ACTIVE" || row.FinishedAt == nil {
		t.Fatalf("row %+v", row)
	}
	lines := strings.Split(deref(row.Detail), "\n")
	if len(lines) != 2 || !strings.HasPrefix(lines[0], "[recovered by observation at ") || !strings.Contains(lines[0], "container dev-qits-obs is running/healthy") || lines[1] != "[container exited]" {
		t.Fatalf("detail %q", deref(row.Detail))
	}
	active := h.events.named("DeploymentActive")
	if len(active) != 1 {
		t.Fatalf("events %v", h.events.names())
	}
	if active[0].Parent != cause {
		t.Fatalf("the build's trace edge is kept: parent %q", active[0].Parent)
	}
	p := active[0].Payload
	if p["version"] != "1.0.0" || p["containerName"] != "dev-qits-obs" || p["environmentName"] != "dev" {
		t.Fatalf("payload %v", p)
	}
	if eps := p["endpoints"].([]any); len(eps) != 1 || eps[0].(map[string]any)["path"] != "/recovered" {
		t.Fatalf("endpoints %v", eps)
	}
	// The next pass finds the row ACTIVE and serving: nothing is said twice.
	h.e.Observer.ObserveOnce(h.ctx)
	if n := len(h.events.named("DeploymentActive")); n != 1 {
		t.Fatalf("announced %d times", n)
	}
}

func TestAServiceThatNoDeploymentMadeRecoversNoRow(t *testing.T) {
	h := newHarness(t)
	failed := h.seedDeployment(depSeed{app: "qits-obs", status: "FAILED", version: "1.0.0", container: "dev-qits-obs"})
	h.docker.Put("dev-qits-obs", &fakeSvc{Image: obsImage + "1.0.0", ByHand: true, Tasks: "Running"})
	h.e.Observer.ObserveOnce(h.ctx)
	if h.deployment(failed.ID).Status != "FAILED" || len(h.events.named("DeploymentActive")) != 0 {
		t.Fatalf("row %s, events %v", h.deployment(failed.ID).Status, h.events.names())
	}
}

// Whatever became of the deployment the service runs, it is not the failed one.
func TestAFailedRowWhoseServiceRunsAnotherDeploymentIsNeverRecovered(t *testing.T) {
	for _, c := range []struct {
		other       string
		wantServing string
	}{
		{"ACTIVE", "ACTIVE"},
		{"DECOMMISSIONED", "DECOMMISSIONED"},
		{"GONE", "ACTIVE"},
		{"SCALED_TO_ZERO", "ACTIVE"},
		{"FAILED", "FAILED"},
	} {
		t.Run(c.other, func(t *testing.T) {
			h := newHarness(t)
			serving := h.seedDeployment(depSeed{app: "qits-obs", status: c.other, version: "1.0.0", container: "dev-qits-obs"})
			failed := h.seedDeployment(depSeed{app: "qits-obs", status: "FAILED", version: "1.0.1", container: "dev-qits-obs"})
			h.docker.Put("dev-qits-obs", &fakeSvc{Image: obsImage + "1.0.0", DeploymentID: serving.ID, Tasks: "Running"})
			h.e.Observer.ObserveOnce(h.ctx)
			if a, b := h.deployment(serving.ID).Status, h.deployment(failed.ID).Status; a != c.wantServing || b != "FAILED" {
				t.Fatalf("serving row %s (want %s), failed row %s", a, c.wantServing, b)
			}
		})
	}
}

func TestAScaledOrGoneRowWhoseServiceRunsAnotherDeploymentOrPredecessorIsNeverPromoted(t *testing.T) {
	for _, status := range []string{"SCALED_TO_ZERO", "GONE"} {
		t.Run(status+"/other-deployment-label", func(t *testing.T) {
			h := newHarness(t)
			serving := h.seedDeployment(depSeed{app: "qits-obs", status: "ACTIVE", version: "1.0.0", container: "dev-qits-obs"})
			wrong := h.seedDeployment(depSeed{app: "qits-obs", status: status, version: "2.0.0", container: "dev-qits-obs"})
			h.docker.Put("dev-qits-obs", &fakeSvc{Image: obsImage + "1.0.0", DeploymentID: serving.ID, Tasks: "Running"})
			h.e.Observer.ObserveOnce(h.ctx)
			if a, b := h.deployment(serving.ID).Status, h.deployment(wrong.ID).Status; a != "ACTIVE" || b != status {
				t.Fatalf("serving row %s, %s row %s", a, status, b)
			}
			if len(h.events.named("DeploymentActive")) != 0 {
				t.Fatalf("events %v", h.events.names())
			}
		})
		t.Run(status+"/predecessor-task-running", func(t *testing.T) {
			h := newHarness(t)
			row := h.seedDeployment(depSeed{app: "qits-obs", status: status, version: "2.0.0", container: "dev-qits-obs"})
			h.docker.Put("dev-qits-obs", &fakeSvc{Image: obsImage + "2.0.0", DeploymentID: row.ID, TaskDep: "the-predecessor", Tasks: "Running"})
			h.e.Observer.ObserveOnce(h.ctx)
			if got := h.deployment(row.ID).Status; got != status {
				t.Fatalf("predecessor task running promoted %s row to %s", status, got)
			}
			h.docker.Service("dev-qits-obs").TaskDep = row.ID
			h.e.Observer.ObserveOnce(h.ctx)
			if got := h.deployment(row.ID).Status; got != "ACTIVE" {
				t.Fatalf("once its own task runs, expected ACTIVE, got %s", got)
			}
		})
	}
}

func TestAStoppedOrGoneRowUnderRolledBackOrFailedRecoversWhenItServesAndRetiredStaysRetired(t *testing.T) {
	for _, underlyingStatus := range []string{"SCALED_TO_ZERO", "GONE"} {
		for _, topStatus := range []string{"ROLLED_BACK", "FAILED"} {
			t.Run(underlyingStatus+"-under-"+topStatus+"/underlying-serves", func(t *testing.T) {
				h := newHarness(t)
				underlying := h.seedDeployment(depSeed{app: "qits-obs", status: underlyingStatus, version: "1.0.0", container: "dev-qits-obs"})
				top := h.seedDeployment(depSeed{app: "qits-obs", status: topStatus, version: "2.0.0", container: "dev-qits-obs"})
				h.docker.Put("dev-qits-obs", &fakeSvc{Image: obsImage + "1.0.0", DeploymentID: underlying.ID, Tasks: "Running"})

				h.e.Observer.ObserveOnce(h.ctx)
				if a, b := h.deployment(underlying.ID).Status, h.deployment(top.ID).Status; a != "ACTIVE" || b != topStatus {
					t.Fatalf("underlying %s, top %s", a, b)
				}
				active := h.events.named("DeploymentActive")
				if len(active) != 1 || active[0].Payload["version"] != "1.0.0" {
					t.Fatalf("events %+v", active)
				}
			})
		}

		t.Run(underlyingStatus+"-under-FAILED/failed-serves", func(t *testing.T) {
			h := newHarness(t)
			underlying := h.seedDeployment(depSeed{app: "qits-obs", status: underlyingStatus, version: "1.0.0", container: "dev-qits-obs"})
			top := h.seedDeployment(depSeed{app: "qits-obs", status: "FAILED", version: "2.0.0", container: "dev-qits-obs"})
			h.docker.Put("dev-qits-obs", &fakeSvc{Image: obsImage + "2.0.0", DeploymentID: top.ID, Tasks: "Running"})

			h.e.Observer.ObserveOnce(h.ctx)
			if a, b := h.deployment(underlying.ID).Status, h.deployment(top.ID).Status; a != underlyingStatus || b != "ACTIVE" {
				t.Fatalf("underlying %s, top %s", a, b)
			}
			active := h.events.named("DeploymentActive")
			if len(active) != 1 || active[0].Payload["version"] != "2.0.0" {
				t.Fatalf("events %+v", active)
			}
		})

		t.Run(underlyingStatus+"-under-DECOMMISSIONED-stays-retired", func(t *testing.T) {
			h := newHarness(t)
			underlying := h.seedDeployment(depSeed{app: "qits-obs", status: underlyingStatus, version: "1.0.0", container: "dev-qits-obs"})
			h.seedDeployment(depSeed{app: "qits-obs", status: "DECOMMISSIONED", version: "1.0.0", container: "dev-qits-obs"})
			h.seedDeployment(depSeed{app: "qits-obs", status: "ROLLED_BACK", version: "2.0.0", container: "dev-qits-obs"})
			h.docker.Put("dev-qits-obs", &fakeSvc{Image: obsImage + "1.0.0", DeploymentID: underlying.ID, Tasks: "Running"})

			h.e.Observer.ObserveOnce(h.ctx)
			if got := h.deployment(underlying.ID).Status; got != underlyingStatus {
				t.Fatalf("retired place recovered: %s", got)
			}
			if len(h.events.named("DeploymentActive")) != 0 {
				t.Fatalf("events %v", h.events.names())
			}
		})
	}
}

func TestAFailedRowIsLeftAloneWhileItsServiceCannotBeReadOrItsPredecessorStillRuns(t *testing.T) {
	h := newHarness(t)
	failed := h.seedDeployment(depSeed{app: "qits-obs", status: "FAILED", version: "1.0.1", container: "dev-qits-obs"})
	h.docker.Put("dev-qits-obs", &fakeSvc{Image: obsImage + "1.0.1", DeploymentID: failed.ID, TaskDep: "the-predecessor", Tasks: "Running"})
	h.e.Observer.ObserveOnce(h.ctx)
	if got := h.deployment(failed.ID).Status; got != "FAILED" {
		t.Fatalf("the running task is the start-first predecessor's: %s", got)
	}
	h.docker.Service("dev-qits-obs").TaskDep = failed.ID
	h.docker.SetScript(func(args []string) (swarmRes, bool) {
		return failRes("rpc error"), len(args) > 1 && args[1] == "inspect"
	})
	h.e.Observer.ObserveOnce(h.ctx)
	if got := h.deployment(failed.ID).Status; got != "FAILED" {
		t.Fatalf("an unreadable image is no proof: %s", got)
	}
	h.docker.SetScript(nil)
	h.e.Observer.ObserveOnce(h.ctx)
	if got := h.deployment(failed.ID).Status; got != "ACTIVE" {
		t.Fatalf("the next pass asks again: %s", got)
	}
}

func TestTheActiveRowUnderANewerFailedOneIsStillWatched(t *testing.T) {
	h := newHarness(t)
	active := h.seedDeployment(depSeed{app: "qits-obs", status: "ACTIVE", version: "1.0.0", container: "dev-qits-obs"})
	failed := h.seedDeployment(depSeed{app: "qits-obs", status: "FAILED", version: "1.0.1", container: "dev-qits-obs"})
	for i := 0; i < strikesToDemote; i++ {
		h.e.Observer.ObserveOnce(h.ctx) // no service at all
	}
	if a, f := h.deployment(active.ID).Status, h.deployment(failed.ID).Status; a != "GONE" || f != "FAILED" {
		t.Fatalf("active row %s, failed row %s", a, f)
	}
}

func TestARecoveredRowWhoseServiceCarriesItsDeploymentLabelIsAnnounced(t *testing.T) {
	h := newHarness(t)
	failed := h.seedDeployment(depSeed{app: "qits-obs", status: "FAILED", version: "1.0.0", container: "dev-qits-obs"})
	h.docker.Put("dev-qits-obs", &fakeSvc{Image: obsImage + "@sha256:abc", DeploymentID: failed.ID, Tasks: "Running"})
	h.e.Observer.ObserveOnce(h.ctx)
	if len(h.events.named("DeploymentActive")) != 1 {
		t.Fatalf("events %v", h.events.names())
	}
}

func TestAGoneOrStoppedRowWhoseContainerCameBackIsRecoveredAndAnnouncedOnce(t *testing.T) {
	// qits-4270: its first DeploymentActive may have been lost, and nothing else says it is live.
	for _, status := range []string{"GONE", "SCALED_TO_ZERO"} {
		t.Run(status, func(t *testing.T) {
			h := newHarness(t)
			row := h.seedDeployment(depSeed{app: "qits-obs", status: status, version: "1.0.0", container: "dev-qits-obs", detail: "[scaled to 0 by alice at t0: the deployment is otherwise untouched]"})
			h.docker.Put("dev-qits-obs", &fakeSvc{Image: obsImage + "1.0.0", DeploymentID: row.ID, Tasks: "Running"})
			h.e.Observer.ObserveOnce(h.ctx)
			got := h.deployment(row.ID)
			if got.Status != "ACTIVE" || !strings.Contains(deref(got.Detail), "recovered by observation") {
				t.Fatalf("row %+v", got)
			}
			h.e.Observer.ObserveOnce(h.ctx)
			if n := len(h.events.named("DeploymentActive")); n != 1 {
				t.Fatalf("announced %d times", n)
			}
		})
	}
}

func TestAGoneRowWhoseServiceRunsAnotherImageIsNotAnnounced(t *testing.T) {
	h := newHarness(t)
	h.seedDeployment(depSeed{app: "qits-obs", status: "GONE", version: "1.0.0", container: "dev-qits-obs"})
	h.docker.Put("dev-qits-obs", &fakeSvc{Image: obsImage + "1.0.0", ByHand: true, Tasks: "Running"})
	h.e.Observer.ObserveOnce(h.ctx)
	if len(h.events.named("DeploymentActive")) != 0 {
		t.Fatal("another image is not this version live")
	}
}

func TestAForeignHealthyContainerDoesNotResurrectAFailedRow(t *testing.T) {
	h := newHarness(t)
	failed := h.seedDeployment(depSeed{app: "qits-obs", status: "FAILED", version: "1", container: "dev-qits-obs-deadbeef"})
	h.docker.Put("dev-qits-obs-somebodyelse", &fakeSvc{Tasks: "Running"})
	h.e.Observer.ObserveOnce(h.ctx)
	if h.deployment(failed.ID).Status != "FAILED" {
		t.Fatal("a foreign container proves nothing about this row")
	}
}

func TestAnActiveRowWhoseContainerVanishedOrExitedIsDemotedOnlyOnTheSecondPass(t *testing.T) {
	cases := []struct {
		name, tasks string
		present     bool
		wantWord    string
	}{
		{"vanished", "", false, "is gone on 2 consecutive observations"},
		{"exited", "Failed 3 seconds ago\nShutdown 1 minute ago", true, "is exited/unhealthy on 2 consecutive observations"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			active := h.seedDeployment(depSeed{app: "qits-obs", status: "ACTIVE", version: "1", container: "dev-qits-obs"})
			if c.present {
				h.docker.Put("dev-qits-obs", &fakeSvc{Tasks: c.tasks, Replicas: 1})
			}
			h.e.Observer.ObserveOnce(h.ctx)
			if h.deployment(active.ID).Status != "ACTIVE" {
				t.Fatal("one absent observation is a hiccup, not a death")
			}
			h.e.Observer.ObserveOnce(h.ctx)
			row := h.deployment(active.ID)
			if row.Status != "GONE" {
				t.Fatalf("row %+v", row)
			}
			mustContain(t, deref(row.Detail), c.wantWord)
		})
	}
}

func TestARestartingContainerLeavesItsActiveRowAloneAndClearsItsStrike(t *testing.T) {
	h := newHarness(t)
	active := h.seedDeployment(depSeed{app: "qits-obs", status: "ACTIVE", version: "1", container: "dev-qits-obs"})
	h.docker.Put("dev-qits-obs", &fakeSvc{Tasks: "Starting 1 second ago", Replicas: 1})
	for i := 0; i < 3; i++ {
		h.e.Observer.ObserveOnce(h.ctx)
	}
	if h.deployment(active.ID).Status != "ACTIVE" {
		t.Fatal("restarting is not dead")
	}
	// A strike followed by a live observation is forgotten.
	h.docker.Service("dev-qits-obs").Tasks = "Failed 1 second ago"
	h.e.Observer.ObserveOnce(h.ctx)
	h.docker.Service("dev-qits-obs").Tasks = "Running"
	h.e.Observer.ObserveOnce(h.ctx)
	h.docker.Service("dev-qits-obs").Tasks = "Failed 1 second ago"
	h.e.Observer.ObserveOnce(h.ctx)
	if h.deployment(active.ID).Status != "ACTIVE" {
		t.Fatal("strikes must be consecutive")
	}
}

func TestAFailedRowThatIsNotTheLatestForItsPlaceIsLeftAlone(t *testing.T) {
	h := newHarness(t)
	older := h.seedDeployment(depSeed{app: "qits-obs", status: "FAILED", version: "1", container: "dev-qits-obs"})
	h.seedDeployment(depSeed{app: "qits-obs", status: "ACTIVE", version: "2", container: "dev-qits-obs"})
	h.docker.Put("dev-qits-obs", &fakeSvc{Tasks: "Running"})
	h.e.Observer.ObserveOnce(h.ctx)
	if h.deployment(older.ID).Status != "FAILED" {
		t.Fatal("history stays history")
	}
}

func TestAQueuedOrStartingRowOrOneWithoutAContainerIsNeverTouched(t *testing.T) {
	h := newHarness(t)
	q := h.seedDeployment(depSeed{app: "qits-a", status: "QUEUED", version: "1", container: "dev-qits-a"})
	s := h.seedDeployment(depSeed{app: "qits-b", status: "STARTING", version: "1", container: "dev-qits-b"})
	n := h.seedDeployment(depSeed{app: "qits-c", status: "FAILED", version: "1"})
	h.docker.Put("dev-qits-a", &fakeSvc{Tasks: "Running"})
	h.docker.Put("dev-qits-b", &fakeSvc{Tasks: "Running"})
	h.e.Observer.ObserveOnce(h.ctx)
	if h.deployment(q.ID).Status != "QUEUED" || h.deployment(s.ID).Status != "STARTING" || h.deployment(n.ID).Status != "FAILED" {
		t.Fatal("untouched rows expected")
	}
}

func TestARecoveredRowRetiresThePredecessorItsOwnCutoverNeverDecommissioned(t *testing.T) {
	h := newHarness(t)
	pred := h.seedDeployment(depSeed{app: "qits-obs", status: "ACTIVE", version: "1", container: "dev-qits-obs-old"})
	rec := h.seedDeployment(depSeed{app: "qits-obs", status: "FAILED", version: "2", container: "dev-qits-obs"})
	h.docker.Put("dev-qits-obs", &fakeSvc{DeploymentID: rec.ID, Tasks: "Running"})
	h.e.Observer.ObserveOnce(h.ctx)
	if h.deployment(rec.ID).Status != "ACTIVE" || h.deployment(pred.ID).Status != "DECOMMISSIONED" {
		t.Fatal("one ACTIVE row per (application, tier)")
	}
	if len(h.docker.CallsLike("service", "rm")) != 0 {
		t.Fatal("nothing reaped")
	}
}

func TestAPlaceTheOrchestratorDeclaresEmptyIsRecordedStoppedRatherThanDemoted(t *testing.T) {
	h := newHarness(t)
	active := h.seedDeployment(depSeed{app: "qits-obs", status: "ACTIVE", version: "1", container: "dev-qits-obs"})
	h.docker.Put("dev-qits-obs", &fakeSvc{Tasks: "", Replicas: 0})
	for i := 0; i < 3; i++ {
		h.e.Observer.ObserveOnce(h.ctx)
	}
	row := h.deployment(active.ID)
	if row.Status != "SCALED_TO_ZERO" {
		t.Fatalf("row %+v", row)
	}
	mustContain(t, deref(row.Detail), "is declared to run no tasks, so this place is stopped rather than gone")
}

func TestAnObserverWithoutADriverDoesNothing(t *testing.T) {
	(&Observer{}).ObserveOnce(t.Context())
	h := newHarness(t)
	h.e.Driver = nil
	h.seedDeployment(depSeed{app: "qits-obs", status: "ACTIVE", version: "1", container: "dev-qits-obs"})
	h.e.Observer.ObserveOnce(h.ctx)
}

func TestIsDeadObservation(t *testing.T) {
	cases := map[[2]string]bool{
		{"exited/unhealthy", ""}:   true,
		{"Dead", ""}:               true,
		{"running/healthy", ""}:    false,
		{"starting/unhealthy", ""}: false,
		{"", "no such service"}:    true,
	}
	for in, want := range cases {
		if got := isDeadObservation(in[0], in[1]); got != want {
			t.Errorf("isDeadObservation(%q, %q) = %v", in[0], in[1], got)
		}
	}
}

// dockerFails leaves out what the swarm was asked for where match is true.
func (h *harness) dockerFails(match func(args []string) bool) {
	h.docker.SetScript(func(args []string) (swarmRes, bool) {
		return failRes("Cannot connect to the Docker daemon"), match(args)
	})
}

func labelsOf(args []string) bool {
	return len(args) > 1 && args[1] == "inspect"
}

// qits-4310: qits-dns keeps the newest event, so a private service announced as public is
// unreachable until its next deployment.
func TestARecoveryNeverGuessesTheExposure(t *testing.T) {
	unreadable := map[string]func(args []string) bool{
		"the listing": func(args []string) bool { return len(args) > 1 && args[0] == "service" && args[1] == "ls" },
		"the labels":  labelsOf,
	}
	for _, status := range []string{"GONE", "SCALED_TO_ZERO", "FAILED"} {
		for what, match := range unreadable {
			t.Run(status+" without "+what, func(t *testing.T) {
				h := newHarness(t)
				row := h.seedDeployment(depSeed{app: "qits-obs", status: status, version: "1.0.0", container: "dev-qits-obs"})
				h.docker.Put("dev-qits-obs", &fakeSvc{Image: obsImage + "1.0.0", DeploymentID: row.ID, Tasks: "Running",
					Labels: map[string]string{domain.LabelExposure: "private"}})
				h.dockerFails(match)
				h.e.Observer.ObserveOnce(h.ctx)
				if got := h.deployment(row.ID).Status; got != status || len(h.events.all()) != 0 {
					t.Fatalf("row %s, events %v", got, h.events.all())
				}
				h.docker.SetScript(nil)
				h.e.Observer.ObserveOnce(h.ctx)
				active := h.events.named("DeploymentActive")
				if h.deployment(row.ID).Status != "ACTIVE" || len(active) != 1 || active[0].Payload["exposure"] != "private" {
					t.Fatalf("row %s, events %v", h.deployment(row.ID).Status, active)
				}
			})
		}
	}
}

func TestAServiceWithoutTheLabelOfItsExposureIsAnnouncedPublic(t *testing.T) {
	h := newHarness(t)
	row := h.seedDeployment(depSeed{app: "qits-obs", status: "GONE", version: "1.0.0", container: "dev-qits-obs"})
	h.docker.Put("dev-qits-obs", &fakeSvc{Image: obsImage + "1.0.0", DeploymentID: row.ID, Tasks: "Running"})
	h.e.Observer.ObserveOnce(h.ctx)
	if active := h.events.named("DeploymentActive"); len(active) != 1 || active[0].Payload["exposure"] != "public" {
		t.Fatalf("events %v", active)
	}
}

func TestADockerThatDoesNotAnswerMarksNothingGone(t *testing.T) {
	h := newHarness(t)
	active := h.seedDeployment(depSeed{app: "qits-obs", status: "ACTIVE", version: "1", container: "dev-qits-obs"})
	h.dockerFails(func([]string) bool { return true })
	for i := 0; i < strikesToDemote+1; i++ {
		h.e.Observer.ObserveOnce(h.ctx)
	}
	if got := h.deployment(active.ID).Status; got != "ACTIVE" {
		t.Fatalf("row %s", got)
	}
}

// A redeploy refused before it had a container is the place's newest row.
func TestARefusedRedeployDoesNotHideTheRowBelowIt(t *testing.T) {
	h := newHarness(t)
	stopped := h.seedDeployment(depSeed{app: "qits-obs", status: "SCALED_TO_ZERO", version: "1.0.0", container: "dev-qits-obs"})
	h.seedDeployment(depSeed{app: "qits-obs", status: "FAILED", version: "1.0.0"})
	h.docker.Put("dev-qits-obs", &fakeSvc{Image: obsImage + "1.0.0", DeploymentID: stopped.ID, Tasks: "Running"})
	h.e.Observer.ObserveOnce(h.ctx)
	if got := h.deployment(stopped.ID).Status; got != "ACTIVE" {
		t.Fatalf("row %s", got)
	}
	// A retired place stays retired, whatever its older rows say.
	old := h.seedDeployment(depSeed{app: "qits-old", status: "GONE", version: "1.0.0", container: "dev-qits-old"})
	h.seedDeployment(depSeed{app: "qits-old", status: "DECOMMISSIONED", version: "1.0.0"})
	h.docker.Put("dev-qits-old", &fakeSvc{Image: obsImage + "1.0.0", Tasks: "Running"})
	h.e.Observer.ObserveOnce(h.ctx)
	if got := h.deployment(old.ID).Status; got != "GONE" {
		t.Fatalf("row %s", got)
	}
}

func TestTheServicesThatNodesControlDoesNotHaveAreNamedOnce(t *testing.T) {
	h := newHarness(t)
	logs := h.logged()
	h.docker.Put("dev-a", &fakeSvc{Tasks: "Running", ByHand: true})
	h.docker.Put("dev-b", &fakeSvc{Tasks: "Running"})
	const told = "nodes-control does not have these services"
	h.nodes.Set(func() { h.nodes.Down = true })
	h.e.Observer.ObserveOnce(h.ctx)
	if strings.Contains(logs.String(), told) {
		t.Fatal("told while it is not known")
	}
	h.nodes.Set(func() { h.nodes.Down = false })
	for range 3 {
		h.e.Observer.ObserveOnce(h.ctx)
	}
	if strings.Count(logs.String(), told) != 1 || !strings.Contains(logs.String(), "services=[dev-a]") {
		t.Fatalf("the log says\n%s", logs)
	}
}
