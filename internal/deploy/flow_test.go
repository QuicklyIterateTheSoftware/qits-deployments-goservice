package deploy

// Ported from PdDeploymentFlowTest, PdSwarmDeployFlowTest, PdRegistrationTest,
// PdDeployPublishTest and the deploy half of PdCausationTest: a release goes
// through processRelease -> queueForTier -> executeDeployment against the fake
// docker CLI and the fake githost.

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/bus"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

func TestAGreenBuildDeploysAndAnnouncesQueuedStartedActiveInOrder(t *testing.T) {
	h := newHarness(t)
	h.spec("2026.1220.100000", "routes: /demo\nnavigation-entries: system.Demo:3\napi-docs: /demo/q/openapi\n")
	h.announce(rel{app: "qits-demo", version: "2026.1220.100000", runID: sp("run-7")})

	deps := h.deployments("qits-demo")
	if len(deps) != 1 {
		t.Fatalf("expected one deployment, got %+v", deps)
	}
	d := deps[0]
	if d.Status != "ACTIVE" || deref(d.ContainerName) != "dev-qits-demo" {
		t.Fatalf("unexpected row %+v", d)
	}
	// The spec is read at the released tag and the resolved commit lands on the row.
	if deref(d.CommitSha) != "sha-2026.1220.100000" || deref(d.Version) != "2026.1220.100000" || deref(d.RunID) != "run-7" {
		t.Fatalf("row does not carry commit/version/run: %+v", d)
	}
	if deref(d.Routes) != "/demo" || deref(d.BrowserHost) != "demo" || deref(d.NavigationEntries) != "system.Demo:3" || deref(d.ApiDocs) != "/demo/q/openapi" {
		t.Fatalf("routing snapshot not stored: %+v", d)
	}
	if got := h.git.hitCount("2026.1220.100000", specPath); got != 1 {
		t.Fatalf("expected the spec read once at the tag, got %d", got)
	}

	if got := h.events.names(); !slices.Equal(got, []string{"DeploymentQueued", "DeploymentStarted", "DeploymentActive"}) {
		t.Fatalf("unexpected event order %v", got)
	}
	active := h.events.named("DeploymentActive")[0].Payload
	if active["containerName"] != "dev-qits-demo" || active["browserHost"] != "demo" || active["apiDocsPath"] != "/demo/q/openapi" || active["runId"] != "run-7" {
		t.Fatalf("active payload %v", active)
	}
	eps := active["endpoints"].([]any)
	if len(eps) != 1 || eps[0].(map[string]any)["upstreamHost"] != "dev-qits-demo" || eps[0].(map[string]any)["path"] != "/demo" {
		t.Fatalf("endpoints %v", eps)
	}
	nav := active["navigation"].([]any)
	if len(nav) != 1 || nav[0].(map[string]any)["label"] != "Demo" {
		t.Fatalf("navigation %v", nav)
	}

	reqs := h.requests("qits-demo")
	if len(reqs) != 1 || reqs[0].QualityGate != "MET" || deref(reqs[0].DeploymentID) != d.ID || deref(reqs[0].DeploymentStatus) != "ACTIVE" {
		t.Fatalf("request %+v", reqs)
	}

	// The service was created with the conventional image reference.
	creates := h.docker.CallsLike("service", "create")
	if len(creates) != 1 || creates[0][len(creates[0])-1] != "registry.qits.wohlben.eu/qits/qits-demo:2026.1220.100000" {
		t.Fatalf("create argv %v", creates)
	}
}

func TestTheNextGreenBuildCutsOverAndDecommissionsThePrevious(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /demo\n")
	h.spec("1.0.1", "routes: /demo\n")
	h.announce(rel{app: "qits-demo", version: "1.0.0"})
	h.announce(rel{app: "qits-demo", version: "1.0.1"})

	deps := h.deployments("qits-demo")
	if len(deps) != 2 || deps[0].Status != "ACTIVE" || deps[1].Status != "DECOMMISSIONED" {
		t.Fatalf("unexpected rows %+v", deps)
	}
	// The second build updates the service in place rather than reaping it.
	if len(h.docker.CallsLike("service", "update")) != 1 || len(h.docker.CallsLike("service", "rm")) != 0 {
		t.Fatalf("expected one in-place update and no removal: %v", h.docker.Calls)
	}
	if h.docker.Service("dev-qits-demo").Image != "registry.qits.wohlben.eu/qits/qits-demo:1.0.1" {
		t.Fatal("service not moved to the new image")
	}
}

func TestPullOutcomes(t *testing.T) {
	cases := []struct {
		name       string
		pullOut    string
		digest     bool
		wantStatus string
		wantDetail string
	}{
		{"a missing image is its own recorded outcome", "manifest unknown: manifest unknown", false, "IMAGE_MISSING", "[manifest unknown"},
		{"a missing image is never deployed from the local store", "manifest unknown", true, "IMAGE_MISSING", "[manifest unknown"},
		{"a refused registry names the credential", "unauthorized: authentication required", false, "FAILED", "[image pull failed: unauthorized"},
		{"a refused registry deploys an image this node holds", "pull access denied", true, "ACTIVE", ""},
		{"a failed pull with no held image is still failed", "failed to register layer", false, "FAILED", "[image pull failed: failed to register layer"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.spec("1.0.0", "routes: /demo\n")
			ref := "registry.qits.wohlben.eu/qits/qits-demo:1.0.0"
			if c.digest {
				h.docker.Digests[ref] = "registry.qits.wohlben.eu/qits/qits-demo@sha256:abc"
			}
			h.docker.SetScript(func(args []string) (swarm.CmdResult, bool) {
				if args[0] == "pull" {
					return failRes(c.pullOut), true
				}
				return swarm.CmdResult{}, false
			})
			h.announce(rel{app: "qits-demo", version: "1.0.0"})
			d := h.deployments("qits-demo")[0]
			if d.Status != c.wantStatus {
				t.Fatalf("status %s, want %s (%s)", d.Status, c.wantStatus, deref(d.Detail))
			}
			if c.wantDetail != "" {
				mustContain(t, deref(d.Detail), c.wantDetail)
			}
			if c.wantStatus != "ACTIVE" {
				if len(h.docker.CallsLike("service", "create")) != 0 {
					t.Fatal("nothing should be applied after a failed pull")
				}
				failed := h.events.named("DeploymentFailed")
				if len(failed) != 1 || failed[0].Payload["status"] != c.wantStatus {
					t.Fatalf("failure event %v", failed)
				}
			}
		})
	}
}

func TestAVersionWhoseDeploymentFailedDeploysWhenItIsReleasedAgain(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /demo\n")
	fail := true
	h.docker.SetScript(func(args []string) (swarm.CmdResult, bool) {
		if args[0] == "pull" && fail {
			return failRes("manifest unknown"), true
		}
		return swarm.CmdResult{}, false
	})
	h.announce(rel{app: "qits-demo", version: "1.0.0"})
	fail = false
	h.announce(rel{app: "qits-demo", version: "1.0.0"})
	deps := h.deployments("qits-demo")
	if len(deps) != 2 || deps[0].Status != "ACTIVE" || deps[1].Status != "IMAGE_MISSING" {
		t.Fatalf("rows %+v", deps)
	}
}

// snapshotRace is the transient daemon error qits-3261 saw fail deployments for good.
const snapshotRace = `failed to cleanup "extract-1": snapshot extract-1 does not exist`

// failPulls scripts the first n pulls to answer out (n < 0: every pull).
func failPulls(h *harness, n int, out string) {
	failed := 0
	h.docker.SetScript(func(args []string) (swarm.CmdResult, bool) {
		if args[0] == "pull" && (n < 0 || failed < n) {
			failed++
			return failRes(out), true
		}
		return swarm.CmdResult{}, false
	})
}

// Ported from PdDeploymentFlowTest (qits-4310 item 9a, Java pullWithRetries).
func TestAPullThatFailsTwiceAndThenSucceedsDeploys(t *testing.T) {
	h := newHarness(t)
	h.e.PullRetryDelays = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}
	h.spec("1.0.0", "routes: /demo\n")
	failPulls(h, 2, snapshotRace)
	h.announce(rel{app: "qits-demo", version: "1.0.0"})

	d := h.deployments("qits-demo")[0]
	if d.Status != "ACTIVE" {
		t.Fatalf("status %s (%s)", d.Status, deref(d.Detail))
	}
	if got := len(h.docker.CallsLike("pull")); got != 3 {
		t.Fatalf("two failed pulls and the one that worked, got %d", got)
	}
	if got := len(h.docker.CallsLike("service", "create")); got != 1 {
		t.Fatalf("applied %d times", got)
	}
}

func TestAPullThatAlwaysFailsFailsTheDeploymentAfterFourAttempts(t *testing.T) {
	h := newHarness(t)
	h.e.PullRetryDelays = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}
	h.spec("1.0.0", "routes: /demo\n")
	failPulls(h, -1, snapshotRace)
	h.announce(rel{app: "qits-demo", version: "1.0.0"})

	d := h.deployments("qits-demo")[0]
	if d.Status != "FAILED" {
		t.Fatalf("status %s (%s)", d.Status, deref(d.Detail))
	}
	// The error, not a progress line.
	mustContain(t, deref(d.Detail), "[image pull failed: failed to cleanup")
	if got := len(h.docker.CallsLike("pull")); got != 4 {
		t.Fatalf("one pull and three retries, got %d", got)
	}
	if got := len(h.docker.CallsLike("service", "create")); got != 0 {
		t.Fatalf("nothing applied after a failed pull, got %d creates", got)
	}
}

func TestAMissingImageIsNotTriedAgain(t *testing.T) {
	for name, out := range map[string]string{
		"a missing image":      "manifest unknown: manifest unknown",
		"a refused credential": "unauthorized: authentication required",
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.e.PullRetryDelays = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}
			h.spec("1.0.0", "routes: /demo\n")
			failPulls(h, -1, out)
			h.announce(rel{app: "qits-demo", version: "1.0.0"})
			if got := len(h.docker.CallsLike("pull")); got != 1 {
				t.Fatalf("an answer, not an outage: %d pulls", got)
			}
		})
	}
}

// Ported from PdDeploymentNoDomainTest (qits-4310 item 8): a deploy without a dotted platform
// domain refuses, naming QITS_DOMAIN, before anything docker-side or in the database server.
func TestABlankOrDotlessDomainFailsTheDeployNamingQitsDomainRatherThanBuildAHostOnNothing(t *testing.T) {
	for _, stated := range []string{"", "   ", "localhost"} {
		t.Run("domain "+strconv.Quote(stated), func(t *testing.T) {
			h := newHarness(t)
			h.e.PlatformDomain = stated
			h.spec("1.0.0", "routes: /demo\nresources: postgresql:db\n")
			h.announce(rel{app: "qits-demo", version: "1.0.0"})

			deps := h.deployments("qits-demo")
			if len(deps) != 1 || deps[0].Status != "FAILED" {
				t.Fatalf("rows %+v", deps)
			}
			detail := deref(deps[0].Detail)
			mustContain(t, detail, "QITS_DOMAIN")
			if strings.Contains(detail, "registry.qits./") {
				t.Fatalf("never a reference built on nothing: %s", detail)
			}
			// No pull, no apply and no provisioning were ever attempted.
			if got := h.docker.CallsLike("pull"); len(got) != 0 {
				t.Fatalf("pulled %v", got)
			}
			if got := h.docker.CallsLike("service", "create"); len(got) != 0 {
				t.Fatalf("applied %v", got)
			}
			if len(h.pg.calls) != 0 {
				t.Fatalf("provisioned %v", h.pg.calls)
			}
		})
	}
}

func TestConvergenceOutcomes(t *testing.T) {
	t.Run("a successor that never converges leaves the old one serving", func(t *testing.T) {
		h := newHarness(t)
		h.spec("1.0.0", "routes: /demo\n")
		h.spec("1.0.1", "routes: /demo\n")
		h.announce(rel{app: "qits-demo", version: "1.0.0"})
		h.docker.Service("dev-qits-demo").Tasks = "Starting 1 second ago"
		h.announce(rel{app: "qits-demo", version: "1.0.1"})
		deps := h.deployments("qits-demo")
		if deps[0].Status != "FAILED" || deps[1].Status != "ACTIVE" {
			t.Fatalf("rows %+v", deps)
		}
		mustContain(t, deref(deps[0].Detail), "did not converge")
		failed := h.events.named("DeploymentFailed")
		if len(failed) != 1 {
			t.Fatalf("expected one failure event, got %v", h.events.names())
		}
		mustContain(t, failed[0].Payload["detail"].(string), "did not converge")
	})
	t.Run("a rolled back update ends ROLLED_BACK carrying swarm's own words", func(t *testing.T) {
		h := newHarness(t)
		h.spec("1.0.0", "routes: /demo\n")
		h.spec("1.0.1", "routes: /demo\n")
		h.announce(rel{app: "qits-demo", version: "1.0.0"})
		h.docker.Outcome = func(string) (string, string) {
			return "rollback_completed", "rollback completed: task failed health check"
		}
		h.announce(rel{app: "qits-demo", version: "1.0.1"})
		deps := h.deployments("qits-demo")
		if deps[0].Status != "ROLLED_BACK" || !strings.HasPrefix(deref(deps[0].Detail), "[rollback completed: task failed health check]\n--- all tasks:\n") {
			t.Fatalf("rows %+v", deps[0])
		}
		if deps[1].Status != "ACTIVE" {
			t.Fatal("predecessor should keep serving")
		}
	})
	t.Run("a refused apply is a failed deployment", func(t *testing.T) {
		h := newHarness(t)
		h.spec("1.0.0", "routes: /demo\n")
		h.docker.SetScript(func(args []string) (swarm.CmdResult, bool) {
			if len(args) > 1 && args[0] == "service" && args[1] == "create" {
				return failRes("network not found"), true
			}
			return swarm.CmdResult{}, false
		})
		h.announce(rel{app: "qits-demo", version: "1.0.0"})
		d := h.deployments("qits-demo")[0]
		if d.Status != "FAILED" {
			t.Fatalf("row %+v", d)
		}
		mustContain(t, deref(d.Detail), "[apply failed: docker service create dev-qits-demo failed: network not found")
	})
	t.Run("an unreadable network fails the deployment and leaves the service alone", func(t *testing.T) {
		h := newHarness(t)
		h.spec("1.0.0", "routes: /demo\n")
		h.spec("1.0.1", "routes: /demo\n")
		h.announce(rel{app: "qits-demo", version: "1.0.0"})
		h.docker.Service("dev-qits-demo").Networks = []string{"netid"}
		h.docker.ResetCalls()
		h.docker.SetScript(func(args []string) (swarm.CmdResult, bool) {
			if len(args) > 3 && args[0] == "network" && args[3] == "{{.Name}}" {
				return failRes("Error response from daemon: rpc error: context deadline exceeded"), true
			}
			return swarm.CmdResult{}, false
		})
		h.announce(rel{app: "qits-demo", version: "1.0.1"})
		deps := h.deployments("qits-demo")
		if deps[0].Status != "FAILED" || deps[1].Status != "ACTIVE" {
			t.Fatalf("rows %+v", deps)
		}
		mustContain(t, deref(deps[0].Detail), "could not be read")
		for _, verb := range []string{"rm", "create", "update"} {
			if calls := h.docker.CallsLike("service", verb); len(calls) != 0 {
				t.Fatalf("the live service was touched: %v", calls)
			}
		}
	})
	t.Run("a self update leaves the row STARTING for whoever survives", func(t *testing.T) {
		h := newHarness(t)
		h.spec("1.0.0", "routes: /deployments\n")
		h.docker.Self = "dev-qits-deployments"
		h.docker.Put("dev-qits-deployments", &fakeSvc{Image: "old", Tasks: "Running"})
		h.announce(rel{app: "qits-deployments", version: "1.0.0"})
		d := h.deployments("qits-deployments")[0]
		if d.Status != "STARTING" || d.FinishedAt != nil {
			t.Fatalf("row %+v", d)
		}
		if got := h.events.names(); !slices.Equal(got, []string{"DeploymentQueued", "DeploymentStarted"}) {
			t.Fatalf("events %v", got)
		}
	})
}

func TestAStopFirstDeploymentRunsTheWarmedUpImageByDigest(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /demo\nupdate_order: stop-first\nstop_grace_period: 90s\n")
	h.docker.Digests["registry.qits.wohlben.eu/qits/qits-demo:1.0.0"] = "registry.qits.wohlben.eu/qits/qits-demo@sha256:feed"
	h.announce(rel{app: "qits-demo", version: "1.0.0"})
	creates := h.docker.CallsLike("service", "create")
	if len(creates) != 1 || creates[0][len(creates[0])-1] != "registry.qits.wohlben.eu/qits/qits-demo@sha256:feed" {
		t.Fatalf("create argv %v", creates)
	}
	if h.deployments("qits-demo")[0].Status != "ACTIVE" {
		t.Fatal("stop-first deployment should be active")
	}
}

func TestADeclaredImageNameIsPulledInsteadOfTheApplicationName(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "image: qits-shared\n")
	h.announce(rel{app: "qits-demo", version: "1.0.0"})
	if len(h.docker.CallsLike("pull", "registry.qits.wohlben.eu/qits/qits-shared:1.0.0")) != 1 {
		t.Fatalf("pulls %v", h.docker.CallsLike("pull"))
	}
}

func TestImageDefaultsIsIgnoredWithAWarning(t *testing.T) {
	h := newHarness(t)
	var logs bytes.Buffer
	h.e.Log = slog.New(slog.NewTextHandler(&logs, nil))
	h.spec("1.0.0", "routes: /demo\nimage_defaults: SOME_KEY=from-the-image\n")
	h.announce(rel{app: "qits-demo", version: "1.0.0"})
	if d := h.deployments("qits-demo")[0]; d.Status != "ACTIVE" {
		t.Fatalf("row %s %s", d.Status, deref(d.Detail))
	}
	mustContain(t, logs.String(), "image_defaults is retired and ignored")
	if create := h.docker.CallsLike("service", "create")[0]; strings.Contains(strings.Join(create, " "), "SOME_KEY") {
		t.Fatalf("applied: %v", create)
	}
}

func TestDeclaredResources(t *testing.T) {
	t.Run("a declared resource is provisioned before the pull and injected", func(t *testing.T) {
		h := newHarness(t)
		h.spec("1.0.0", "routes: /demo\nresources: postgresql:db\n")
		h.announce(rel{app: "qits-demo", version: "1.0.0"})
		if len(h.pg.calls) != 1 || !strings.HasPrefix(h.pg.calls[0], "db:") {
			t.Fatalf("provisioner calls %v", h.pg.calls)
		}
		create := h.docker.CallsLike("service", "create")[0]
		envs := strings.Join(argsAfter(create, "--env"), " ")
		mustContain(t, envs, "QITS_RESOURCE_DB_URL=")
		mustContain(t, envs, "QITS_RESOURCE_DB_USERNAME=")
		if h.deployments("qits-demo")[0].Status != "ACTIVE" {
			t.Fatal("should deploy")
		}
	})
	t.Run("a resource that cannot be provisioned fails before anything runtime-side", func(t *testing.T) {
		h := newHarness(t)
		h.spec("1.0.0", "routes: /demo\nresources: postgresql:db\n")
		h.pg.err = errors.New("server unreachable")
		h.announce(rel{app: "qits-demo", version: "1.0.0"})
		d := h.deployments("qits-demo")[0]
		if d.Status != "FAILED" {
			t.Fatalf("row %+v", d)
		}
		mustContain(t, deref(d.Detail), "[resource provisioning failed:")
		if len(h.docker.CallsLike("pull")) != 0 {
			t.Fatal("nothing should be pulled")
		}
	})
	t.Run("an unresolvable resource set fails the deployment", func(t *testing.T) {
		h := newHarness(t)
		// The parser cannot see that the conventional name collides with an explicit one; the resolver does.
		h.spec("1.0.0", "resources: postgresql:db,postgresql:other:qits_demo\n")
		h.announce(rel{app: "qits-demo", version: "1.0.0"})
		d := h.deployments("qits-demo")[0]
		if d.Status != "FAILED" {
			t.Fatalf("row %+v", d)
		}
		mustContain(t, deref(d.Detail), "[resource error: two resources of qits-demo resolve to the database `qits_demo`")
	})
	t.Run("a rename that would abandon the predecessor's database is refused", func(t *testing.T) {
		h := newHarness(t)
		envName := "dev"
		if _, err := h.q.InsertResource(h.ctx, store.InsertResourceParams{
			ID: ids.New().String(), ApplicationName: "qits-old", EnvironmentName: &envName, ResourceName: "db",
			ResourceType: resources.TypePostgres, DatabaseName: sp("qits_old"), RoleName: sp("qits_old"), Password: "pw",
			CreatedAt: time.Now().UTC(), Server: resources.ServerPrivate,
		}); err != nil {
			t.Fatal(err)
		}
		h.spec("1.0.0", "application: qits-new\nrenamed_from: qits-old\nresources: postgresql:other\n")
		h.announce(rel{app: "qits-old", version: "1.0.0"})
		d := h.deployments("qits-new")[0]
		if d.Status != "FAILED" {
			t.Fatalf("row %+v", d)
		}
		mustContain(t, deref(d.Detail), "[the predecessor `qits-old` holds the database `qits_old`")
	})
	t.Run("a repository that declares no resource is deployed exactly as before", func(t *testing.T) {
		h := newHarness(t)
		h.spec("1.0.0", "routes: /demo\n")
		h.announce(rel{app: "qits-demo", version: "1.0.0"})
		if len(h.pg.calls) != 0 {
			t.Fatal("nothing provisioned")
		}
	})
}

func TestExposureReachesTheDriverAndTheAnnouncement(t *testing.T) {
	cases := []struct {
		name, spec, wantExposure, wantNet string
		ensure                            bool
	}{
		{"a repository that names no exposure is announced public", "routes: /demo\n", "public", "qits-net", true},
		{"a private repository is placed private and announced so", "routes: /demo\nexposure: private\n", "private", "qits-private", true},
		{"an isolated repository joins no network", "exposure: isolated\n", "isolated", "", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.spec("1.0.0", c.spec)
			h.announce(rel{app: "qits-demo", version: "1.0.0"})
			active := h.events.named("DeploymentActive")
			if len(active) != 1 || active[0].Payload["exposure"] != c.wantExposure {
				t.Fatalf("active %v / %v", active, h.events.names())
			}
			ensured := h.docker.CallsLike("network", "inspect", "--format", "{{.ID}}")
			if c.ensure != (len(ensured) == 1) {
				t.Fatalf("network ensure calls %v", ensured)
			}
			if c.ensure && ensured[0][len(ensured[0])-1] != c.wantNet {
				t.Fatalf("ensured %v", ensured)
			}
		})
	}
}

func TestADirectApplicationAnnouncesItsIngressAndPublicName(t *testing.T) {
	h := newHarness(t)
	h.certSrv.handle(jsonReply(200, map[string]any{"serial": "01", "chain": "c", "key": "k"}))
	h.spec("1.0.0", "ingress: direct\ntls: wildcard\npublic_name: true\nhost: shop\n")
	h.announce(rel{app: "qits-shop", version: "1.0.0"})
	active := h.events.named("DeploymentActive")
	if len(active) != 1 {
		t.Fatalf("events %v (%+v)", h.events.names(), h.deployments("qits-shop"))
	}
	p := active[0].Payload
	if p["ingress"] != "direct" || p["publicName"] != true || p["browserHost"] != "shop" {
		t.Fatalf("payload %v", p)
	}
	// A public-name service is handed the claim table.
	envs := strings.Join(argsAfter(h.docker.CallsLike("service", "create")[0], "--env"), "\n")
	mustContain(t, envs, domain.EnvPublicClaimTable+"=")
}

func TestHostNaming(t *testing.T) {
	t.Run("a host the file does not state is derived from the application name", func(t *testing.T) {
		h := newHarness(t)
		h.spec("1.0.0", "routes: /ci\n")
		h.announce(rel{app: "qits-ci", version: "1.0.0"})
		if h.events.named("DeploymentActive")[0].Payload["browserHost"] != "ci" {
			t.Fatal("expected derived host ci")
		}
	})
	t.Run("an application that asks for no host is announced without", func(t *testing.T) {
		h := newHarness(t)
		h.spec("1.0.0", "exposure: private\n")
		h.announce(rel{app: "qits-worker", version: "1.0.0"})
		p := h.events.named("DeploymentActive")[0].Payload
		if _, ok := p["browserHost"]; ok {
			t.Fatalf("no host expected: %v", p)
		}
		if len(p["endpoints"].([]any)) != 0 {
			t.Fatal("no endpoints expected")
		}
		if len(h.docker.CallsLike("service", "create")) != 1 {
			t.Fatal("still deployed")
		}
	})
	t.Run("an isolated public name is announced with its host and no endpoints", func(t *testing.T) {
		h := newHarness(t)
		h.spec("1.0.0", "exposure: isolated\npublic_name: true\n")
		h.announce(rel{app: "qits-landing", version: "1.0.0"})
		p := h.events.named("DeploymentActive")[0].Payload
		if p["browserHost"] != "landing" || len(p["endpoints"].([]any)) != 0 {
			t.Fatalf("payload %v", p)
		}
	})
	t.Run("a service without a public name is handed no claim table", func(t *testing.T) {
		h := newHarness(t)
		h.spec("1.0.0", "routes: /demo\n")
		h.announce(rel{app: "qits-demo", version: "1.0.0"})
		envs := strings.Join(argsAfter(h.docker.CallsLike("service", "create")[0], "--env"), "\n")
		if strings.Contains(envs, domain.EnvPublicClaimTable) {
			t.Fatal("unexpected claim table")
		}
	})
}

func TestARenamedApplicationRetiresItsPredecessorsRoutesBeforeAnnouncingItsOwn(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "application: qits-new\nrenamed_from: qits-old\nroutes: /new\n")
	h.announce(rel{app: "qits-old", version: "1.0.0"})
	active := h.events.named("DeploymentActive")
	if len(active) != 2 {
		t.Fatalf("expected two active events, got %v", h.events.names())
	}
	if active[0].Payload["applicationName"] != "qits-old" || len(active[0].Payload["endpoints"].([]any)) != 0 {
		t.Fatalf("first active should retire the predecessor: %v", active[0].Payload)
	}
	if active[1].Payload["applicationName"] != "qits-new" {
		t.Fatalf("second active %v", active[1].Payload)
	}
	// A repository that declares an application deploys under that name.
	if len(h.deployments("qits-new")) != 1 || len(h.deployments("qits-old")) != 0 {
		t.Fatal("deployment should be named after the declared application")
	}
}

func TestAHostClashFailsTheDeploymentAndChangesNothing(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /demo\nhost: shared\n")
	h.docker.Put("dev-qits-other", &fakeSvc{Image: "x", Tasks: "Running", Labels: map[string]string{
		domain.LabelEnvironment: h.env.ID, domain.LabelAppName: "qits-other", domain.LabelHosts: "shared",
		domain.LabelExposure: "public",
	}})
	h.announce(rel{app: "qits-demo", version: "1.0.0"})
	d := h.deployments("qits-demo")[0]
	if d.Status != "FAILED" {
		t.Fatalf("row %+v", d)
	}
	mustContain(t, deref(d.Detail), "nothing was changed")
	if len(h.docker.CallsLike("service", "create")) != 0 {
		t.Fatal("nothing applied")
	}
}

func TestCertificates(t *testing.T) {
	cert := map[string]any{"serial": "0A:0B", "names": []string{"*.qits.wohlben.eu"}, "chain": "-----BEGIN CERTIFICATE-----\nx\n-----END CERTIFICATE-----", "key": "-----BEGIN PRIVATE KEY-----\ny\n-----END PRIVATE KEY-----"}
	t.Run("a wildcard certificate is mounted as secrets", func(t *testing.T) {
		h := newHarness(t)
		h.certSrv.handle(jsonReply(200, cert))
		h.spec("1.0.0", "routes: /demo\ningress: direct\ntls: wildcard\n")
		h.announce(rel{app: "qits-demo", version: "1.0.0"})
		if h.deployments("qits-demo")[0].Status != "ACTIVE" {
			t.Fatalf("row %+v", h.deployments("qits-demo")[0])
		}
		if len(h.docker.CallsLike("secret", "create")) != 2 {
			t.Fatalf("secrets %v", h.docker.CallsLike("secret"))
		}
		create := h.docker.CallsLike("service", "create")[0]
		if len(argsAfter(create, "--secret")) != 2 {
			t.Fatalf("create argv lacks secrets %v", create)
		}
	})
	t.Run("an own certificate is asked for the served hosts", func(t *testing.T) {
		h := newHarness(t)
		h.certSrv.handle(jsonReply(200, cert))
		h.spec("1.0.0", "routes: /demo\ningress: direct\ntls: own\n")
		h.announce(rel{app: "qits-demo", version: "1.0.0"})
		calls := h.certSrv.recorded()
		if len(calls) != 1 || calls[0].Method != http.MethodPut || calls[0].Path != "/certificates/api/own-certificates/qits-demo" {
			t.Fatalf("cert calls %+v", calls)
		}
		mustContain(t, calls[0].Body, "demo.qits.wohlben.eu")
	})
	t.Run("an unavailable certificate fails once any service holds one", func(t *testing.T) {
		h := newHarness(t)
		h.certSrv.handle(jsonReply(500, map[string]string{}))
		h.docker.Put("dev-qits-other", &fakeSvc{Tasks: "Running", Labels: map[string]string{domain.LabelCertificateSerial: "01"}})
		h.spec("1.0.0", "routes: /demo\ningress: direct\ntls: wildcard\n")
		h.announce(rel{app: "qits-demo", version: "1.0.0"})
		d := h.deployments("qits-demo")[0]
		if d.Status != "FAILED" {
			t.Fatalf("row %+v", d)
		}
		mustContain(t, deref(d.Detail), "certificate unavailable")
	})
	t.Run("services that cannot be listed are no cold boot", func(t *testing.T) {
		h := newHarness(t)
		h.certSrv.handle(jsonReply(503, map[string]string{}))
		h.docker.Put("dev-qits-demo", &fakeSvc{Tasks: "Running", Labels: map[string]string{domain.LabelCertificateSerial: "01", domain.LabelTLS: "wildcard"}})
		h.docker.SetScript(func(args []string) (swarm.CmdResult, bool) {
			if args[0] == "service" && args[1] == "ls" {
				return failRes("daemon busy"), true
			}
			return swarm.CmdResult{}, false
		})
		h.spec("1.0.0", "routes: /demo\ningress: direct\ntls: wildcard\n")
		h.announce(rel{app: "qits-demo", version: "1.0.0"})
		d := h.deployments("qits-demo")[0]
		// Docker did not answer, so it waits (qits-5570).
		if d.Status != "QUEUED" || len(h.docker.CallsLike("service", "update")) != 0 {
			t.Fatalf("the live service keeps its certificate: %s %v", d.Status, h.docker.CallsLike("service"))
		}
		mustContain(t, deref(d.Detail), "could not be listed")
	})
	t.Run("switching back from tls own drops the set, and a failed drop is tried again", func(t *testing.T) {
		h := newHarness(t)
		deletes, status := 0, 500
		h.certSrv.handle(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodDelete {
				deletes++
				w.WriteHeader(status)
				return
			}
			jsonReply(200, cert)(w, r)
		})
		live := func(tls string) {
			h.docker.Put("dev-qits-demo", &fakeSvc{Tasks: "Running", Labels: map[string]string{domain.LabelTLS: tls, domain.LabelAppName: "qits-demo"}})
		}
		deploy := func(version string) {
			h.spec(version, "routes: /demo\ningress: direct\ntls: wildcard\n")
			h.announce(rel{app: "qits-demo", version: version})
			if d := h.deployments("qits-demo")[0]; d.Status != "ACTIVE" {
				t.Fatalf("a drop never fails a deployment: %s %s", d.Status, deref(d.Detail))
			}
		}
		live("own")
		deploy("1.0.0")
		live("wildcard")
		status = 204
		deploy("1.0.1")
		deploy("1.0.2")
		if deletes != 2 {
			t.Fatalf("asked, asked again while owed, then no more: %d", deletes)
		}
	})
}

func TestASpecThePlatformCannotHonourFailsBeforeAnythingIsPulled(t *testing.T) {
	for _, c := range []struct{ app, spec, want string }{
		{"qits-demo", "update_order: stop-first\npublishes: 127.0.0.1:9000:9000\n", "cannot publish 9000 on 127.0.0.1"},
		// Its file names neither itself nor its predecessor, so only the deployer knows.
		{"qits-certificates-goservice", "routes: /c\ntls: own\n", "tls: own cannot be declared by the certificates service"},
		{"qits-certs-next", "routes: /c\ntls: own\n", "tls: own cannot be declared by the certificates service"},
	} {
		h := newHarness(t)
		h.e.Certs.CertificatesApp = "qits-certs-next"
		h.spec("1.0.0", c.spec)
		h.announce(rel{app: c.app, version: "1.0.0"})
		d := h.deployments(c.app)[0]
		if d.Status != "FAILED" || len(h.docker.CallsLike("pull")) != 0 {
			t.Fatalf("%s: %s, pulls %v", c.app, d.Status, h.docker.CallsLike("pull"))
		}
		mustContain(t, deref(d.Detail), c.want)
	}
}

func TestTheSettingsOfThePlaceBecomeTheServicesEnvironment(t *testing.T) {
	// SettingsExtrasSourceTest: the place's rows become its env, and no other place's do.
	h := newHarness(t)
	for _, s := range []struct{ app, env, key, val string }{
		{"qits-demo", "dev", "FEATURE_X", "on"},
		{"qits-demo", "dev", "SECRET_TOKEN", "s3cr=t"},
		{"qits-demo", "prod", "FEATURE_X", "off"},
		{"qits-other", "dev", "OTHER", "1"},
	} {
		if _, err := h.q.UpsertSetting(h.ctx, store.UpsertSettingParams{
			ID: ids.New().String(), ApplicationName: s.app, EnvironmentName: s.env, SettingKey: s.key, Value: s.val,
			Secret: s.key == "SECRET_TOKEN", UpdatedAt: time.Now().UTC(),
		}); err != nil {
			t.Fatal(err)
		}
	}
	h.spec("1.0.0", "routes: /demo\n")
	h.announce(rel{app: "qits-demo", version: "1.0.0"})
	envs := argsAfter(h.docker.CallsLike("service", "create")[0], "--env")
	if !slices.Contains(envs, "FEATURE_X=on") || !slices.Contains(envs, "SECRET_TOKEN=s3cr=t") {
		t.Fatalf("settings not rendered: %v", envs)
	}
	if slices.Contains(envs, "FEATURE_X=off") || slices.Contains(envs, "OTHER=1") {
		t.Fatalf("another place's settings leaked: %v", envs)
	}
}

func TestTrustAnchorsAreHandedToTheService(t *testing.T) {
	h := newHarness(t)
	t.Setenv(domain.EnvTrustAnchors, "-----BEGIN CERTIFICATE-----\nanchor\n-----END CERTIFICATE-----")
	h.spec("1.0.0", "routes: /demo\n")
	h.announce(rel{app: "qits-demo", version: "1.0.0"})
	create := h.docker.CallsLike("service", "create")[0]
	mustContain(t, strings.Join(argsAfter(create, "--env"), "\n"), domain.EnvTrustAnchors+"=")
}

func pulledImages(h *harness) []string {
	var out []string
	for _, argv := range h.docker.CallsLike("pull") {
		out = append(out, strings.TrimPrefix(argv[1], "registry.qits.wohlben.eu/qits/"))
	}
	return out
}

func TestVariants(t *testing.T) {
	t.Run("a release with a variant deploys one image as two applications", func(t *testing.T) {
		h := newHarness(t)
		h.spec("1.0.0", "routes: /edge\nvariants: private\n")
		h.git.file("1.0.0", ".config/qits/deployments.private.yml", "exposure: private\n", "sha-v")
		h.announce(rel{app: "qits-edge", version: "1.0.0"})
		if d := h.deployments("qits-edge"); len(d) != 1 || d[0].Status != "ACTIVE" {
			t.Fatalf("main %+v", d)
		}
		v := h.deployments("qits-edge-private")
		if len(v) != 1 || v[0].Status != "ACTIVE" || deref(v[0].CommitSha) != "sha-v" {
			t.Fatalf("variant %+v", v)
		}
		if got := pulledImages(h); !slices.Equal(got, []string{"qits-edge:1.0.0", "qits-edge:1.0.0"}) {
			t.Fatalf("both run the main application's image: %v", got)
		}
		// A release's own requests leave out its variants; the main one names them.
		reqs := h.requests("qits-edge")
		if len(reqs) != 1 || !slices.Equal(reqs[0].Variants, []string{"private"}) {
			t.Fatalf("main request %+v", reqs)
		}
		vreqs := h.requests("qits-edge-private")
		if len(vreqs) != 1 || deref(vreqs[0].Variant) != "private" || len(vreqs[0].Variants) != 0 {
			t.Fatalf("variant request %+v", vreqs)
		}
	})
	t.Run("a variant runs its own image, else the one the main file names", func(t *testing.T) {
		h := newHarness(t)
		h.spec("1.0.0", "routes: /edge\nimage: qits-edge-image\nvariants: private,other\n")
		h.git.file("1.0.0", ".config/qits/deployments.private.yml", "exposure: private\n", "sha-v")
		h.git.file("1.0.0", ".config/qits/deployments.other.yml", "exposure: private\nimage: qits-other-image\n", "sha-o")
		h.announce(rel{app: "qits-edge", version: "1.0.0"})
		if got := pulledImages(h); !slices.Equal(got, []string{"qits-edge-image:1.0.0", "qits-edge-image:1.0.0", "qits-other-image:1.0.0"}) {
			t.Fatalf("pulled %v", got)
		}
	})
}

func TestUnreadableSpecs(t *testing.T) {
	t.Run("a spec that cannot be understood is refused rather than guessed", func(t *testing.T) {
		h := newHarness(t)
		h.spec("1.0.0", "replicas: many\n")
		h.announce(rel{app: "qits-demo", version: "1.0.0", runID: sp("run-1")})
		if len(h.deployments("qits-demo")) != 0 {
			t.Fatal("no deployment expected")
		}
		reqs := h.requests("qits-demo")
		if len(reqs) != 1 || reqs[0].QualityGate != "UNMET" || reqs[0].GateSettledAt == nil {
			t.Fatalf("request %+v", reqs)
		}
		mustContain(t, deref(reqs[0].GateDetail), "[deployment spec unreadable:")
		failed := h.events.named("DeploymentFailed")
		if len(failed) != 1 || failed[0].Payload["status"] != "DECLARATION_REFUSED" || failed[0].Payload["runId"] != "run-1" {
			t.Fatalf("failure %v", failed)
		}
	})
	t.Run("a githost refusal that will never answer is refused too", func(t *testing.T) {
		h := newHarness(t)
		h.git.answer("1.0.0", specPath, http.StatusBadRequest, "bad ref")
		h.announce(rel{app: "qits-demo", version: "1.0.0"})
		reqs := h.requests("qits-demo")
		if len(reqs) != 1 {
			t.Fatalf("requests %+v", reqs)
		}
		mustContain(t, deref(reqs[0].GateDetail), "githost answered 400")
		if len(h.holdsOf("qits-demo")) != 0 {
			t.Fatal("a non-retryable failure is never held")
		}
	})
	t.Run("an undeclared repository deploys on defaults through the manual door", func(t *testing.T) {
		h := newHarness(t)
		h.announce(rel{app: "qits-demo", version: "1.0.0"})
		d := h.deployments("qits-demo")
		if len(d) != 1 || d[0].Status != "ACTIVE" {
			t.Fatalf("rows %+v", d)
		}
		if deref(d[0].CommitSha) != "sha-1.0.0" {
			t.Fatal("the commit of the tag is known without a spec")
		}
	})
}

func TestAReleaseOffTheBusThatDeclaresNoSpecIsRefused(t *testing.T) {
	h := newHarness(t)
	h.busRelease(ids.New().String(), bus.SoftwareReleasePayload{RepoID: "repo-demo", Version: "1.0.0", PackageName: "qits/qits-demo"})
	if len(h.deployments("qits-demo")) != 0 {
		t.Fatal("nothing deploys")
	}
	reqs := h.requests("qits-demo")
	if len(reqs) != 1 || deref(reqs[0].GateDetail) != "repository declares no .config/qits/deployments.yml" || deref(reqs[0].PackageName) != "qits/qits-demo" {
		t.Fatalf("requests %+v", reqs)
	}
}

// Whoever waits for a refused release reads why in the log too, once (qits-5531). A repository that
// deploys nothing is refused at every release, which is no warning.
func TestARefusedReleaseIsLoggedOnceWithItsReason(t *testing.T) {
	refusals := func(logs *bytes.Buffer) []string {
		var out []string
		for _, l := range strings.Split(logs.String(), "\n") {
			if strings.Contains(l, "refusing a release") {
				out = append(out, l)
			}
		}
		return out
	}
	for name, tc := range map[string]struct {
		refuse func(h *harness)
		wants  []string
	}{
		"its file cannot be understood": {func(h *harness) {
			h.spec("1.0.0", "replicas: many\n")
			h.announce(rel{app: "qits-demo", version: "1.0.0"})
		}, []string{"level=WARN", "deployment spec unreadable"}},
		"its tag is gone": {func(h *harness) {
			h.git.lose("refs/tags/1.0.0")
			h.announce(rel{app: "qits-demo", version: "1.0.0"})
		}, []string{"level=WARN", "the git host has no tag 1.0.0"}},
		"its request is stored at the second try": {func(h *harness) {
			h.spec("1.0.0", "replicas: many\n")
			repair := h.breaks("pd_deployment_request", "INSERT", "true", "53300")
			h.takeRelease("qits-demo", "1.0.0")
			h.drain()
			repair()
			h.e.RetrySpecReads(h.ctx)
		}, []string{"level=WARN", "deployment spec unreadable"}},
		"it deploys nothing": {func(h *harness) {
			h.takeRelease("qits-demo", "1.0.0")
			h.drain()
		}, []string{"level=INFO", "repository declares no .config/qits/deployments.yml"}},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			logs := h.logs()
			tc.refuse(h)
			got := refusals(logs)
			if len(got) != 1 || len(h.requests("qits-demo")) != 1 {
				t.Fatalf("logged %q, requests %+v", got, h.requests("qits-demo"))
			}
			for _, want := range append(tc.wants, "application=qits-demo", "version=1.0.0") {
				mustContain(t, got[0], want)
			}
		})
	}
}

func TestNoDesignatedTierQueuesNothing(t *testing.T) {
	h := newHarness(t)
	if _, err := h.pool.Exec(h.ctx, "UPDATE pd_environment SET designated = false"); err != nil {
		t.Fatal(err)
	}
	h.spec("1.0.0", "routes: /demo\n")
	h.announce(rel{app: "qits-demo", version: "1.0.0"})
	var n int
	_ = h.pool.QueryRow(h.ctx, "SELECT count(*) FROM pd_deployment_request").Scan(&n)
	if n != 0 || len(h.docker.Calls) != 0 {
		t.Fatalf("nothing expected: %d requests, calls %v", n, h.docker.Calls)
	}
}

func TestPublicCookiesOverTheLimitRefuseTheRelease(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /shop\npublic_name: true\n")
	h.git.file("1.0.0", ".config/qits/public.yml", "version: 1\nclaims:\n  - prefix: /shop\n    cookies: [a, b, c, d, e]\n", "")
	h.announce(rel{app: "qits-shop", version: "1.0.0"})
	if len(h.deployments("qits-shop")) != 0 {
		t.Fatal("nothing deploys")
	}
	reqs := h.requests("qits-shop")
	if len(reqs) != 1 {
		t.Fatalf("requests %+v", reqs)
	}
	mustContain(t, deref(reqs[0].GateDetail), "public cookies over the limit")
	if len(h.events.named("DeploymentFailed")) != 1 {
		t.Fatalf("events %v", h.events.names())
	}
}

func TestRegistration(t *testing.T) {
	t.Run("a release registers the service and links it into the tier it enters at", func(t *testing.T) {
		h := newHarness(t)
		h.spec("1.0.0", "routes: /demo\navailable_on_env: true\n")
		h.announce(rel{app: "qits-demo", version: "1.0.0"})
		svc, err := h.q.GetServiceByName(h.ctx, "qits-demo")
		if err != nil {
			t.Fatal(err)
		}
		if !svc.AvailableOnEnv || deref(svc.HealthPath) != "/demo/q/health/ready" {
			t.Fatalf("service %+v", svc)
		}
		links, _ := h.q.ListServiceLinksByService(h.ctx, svc.ID)
		if len(links) != 1 || links[0].EnvironmentID != h.env.ID {
			t.Fatalf("links %+v", links)
		}
	})
	t.Run("a repository that names no health path gets the convention one", func(t *testing.T) {
		h := newHarness(t)
		h.announce(rel{app: "qits-worker", version: "1.0.0"})
		svc, _ := h.q.GetServiceByName(h.ctx, "qits-worker")
		if deref(svc.HealthPath) != "/worker/q/health/ready" {
			t.Fatalf("service %+v", svc)
		}
	})
	t.Run("the repository's own health path wins and a health cmd reaches the driver", func(t *testing.T) {
		h := newHarness(t)
		h.spec("1.0.0", "routes: /demo\nhealth_path: /healthz\n")
		h.announce(rel{app: "qits-demo", version: "1.0.0"})
		svc, _ := h.q.GetServiceByName(h.ctx, "qits-demo")
		if deref(svc.HealthPath) != "/healthz" {
			t.Fatalf("service %+v", svc)
		}
		h.spec("1.0.1", "health_cmd: pgrep demo\n")
		h.docker.ResetCalls()
		h.announce(rel{app: "qits-worker", version: "1.0.1"})
		create := h.docker.CallsLike("service", "create")[0]
		if argAfter(create, "--health-cmd") == "" {
			t.Fatalf("no health cmd: %v", create)
		}
	})
	t.Run("a build carrying the name pair is read name-addressed and named after the name", func(t *testing.T) {
		h := newHarness(t)
		h.git.file("1.0.0", specPath, "routes: /demo\n", "sha")
		h.announce(rel{app: "qits-demo", version: "1.0.0", repo: "01abc", project: "proj-1", repoName: "qits-demo"})
		addrs := h.git.seenAddresses()
		if len(addrs) == 0 || addrs[0] != "proj-1/qits-demo" {
			t.Fatalf("addresses %v", addrs)
		}
		if len(h.deployments("qits-demo")) != 1 {
			t.Fatal("deployed under the name")
		}
	})
	t.Run("repositories of one name in two projects are each read in their own, by the slug", func(t *testing.T) {
		const one, two = "00000000-0000-4000-8000-0000000000a1", "00000000-0000-4000-8000-0000000000a2"
		h := newHarness(t)
		h.seedProject(one, "one", false)
		h.seedProject(two, "two", false)
		h.git.file("1.0.0", specPath, "health_cmd: 'true'\n", "sha")
		h.git.file("1.0.1", specPath, "health_cmd: 'true'\n", "sha")
		h.announce(rel{app: "app-one", version: "1.0.0", repo: "id-one", project: one, repoName: "demo"})
		h.announce(rel{app: "app-two", version: "1.0.1", repo: "id-two", project: two, repoName: "demo"})
		// A read of what the request stored, which is the project's id.
		row := h.deployments("app-one")
		if len(row) != 1 {
			t.Fatalf("rows %+v", row)
		}
		before := len(h.git.seenAddresses())
		if _, req, _, err := h.e.declaredBy(h.ctx, row[0]); err != nil || deref(req.ProjectID) != one {
			t.Fatalf("project %q, %v", deref(req.ProjectID), err)
		}
		seen := h.git.seenAddresses()
		if seen[0] != "one/demo" || !slices.Contains(seen, "two/demo") || !slices.Equal(seen[before:], []string{"one/demo"}) {
			t.Fatalf("addresses %v", seen)
		}
		for _, a := range seen {
			if a != "one/demo" && a != "two/demo" {
				t.Fatalf("read at %s", a)
			}
		}
	})
}

func TestEachDeploymentCarriesTheCauseThatProducedIt(t *testing.T) {
	// PdCausationTest (deploy half): a bus event leaves its id on every row it caused.
	h := newHarness(t)
	h.spec("1.0.0", "routes: /demo\n")
	eventID := ids.New().String()
	h.busRelease(eventID, bus.SoftwareReleasePayload{RepoID: "repo-demo", Version: "1.0.0", PackageName: "qits/qits-demo"})
	d := h.deployments("qits-demo")
	if len(d) != 1 || deref(d[0].CausationID) != eventID {
		t.Fatalf("rows %+v", d)
	}
	for _, ev := range h.events.all() {
		if ev.Parent != eventID {
			t.Fatalf("every event of one deployment names the same cause: %s has %q", ev.Name, ev.Parent)
		}
	}
	h.events.reset()
	r, _ := h.q.GetDeploymentRequestByID(h.ctx, h.requests("qits-demo")[0].ID)
	if deref(r.CausationID) != eventID {
		t.Fatalf("request causation %v", r.CausationID)
	}
	// The HTTP intake records no cause when none was given: a rootless deployment.
	h.spec("1.0.1", "routes: /demo\n")
	h.announce(rel{app: "qits-demo", version: "1.0.1"})
	if h.deployments("qits-demo")[0].CausationID != nil {
		t.Fatal("manual deployment should be rootless")
	}
	if ev := h.events.named("DeploymentActive"); len(ev) != 1 || ev[0].Parent != "" {
		t.Fatalf("rootless events %+v", ev)
	}
}

func TestResolveHealthPath(t *testing.T) {
	cases := []struct {
		app  string
		s    spec.Spec
		want string
	}{
		{"qits-ci", spec.Spec{}, "/ci/q/health/ready"},
		{"qits-", spec.Spec{}, "/qits-/q/health/ready"},
		{"demo", spec.Spec{}, "/demo/q/health/ready"},
		{"qits-ci", spec.Spec{Routes: []string{"/ci/", "/other"}}, "/ci/q/health/ready"},
		{"qits-ci", spec.Spec{Routes: []string{"/ci"}, HealthPath: "/custom"}, "/custom"},
	}
	for _, c := range cases {
		if got := resolveHealthPath(c.app, c.s); got != c.want {
			t.Errorf("resolveHealthPath(%q, %+v) = %q, want %q", c.app, c.s, got, c.want)
		}
	}
}

func TestBrowserHostOf(t *testing.T) {
	if got := browserHostOf("qits-ci", spec.Spec{Host: "x"}); got != "x" {
		t.Fatal(got)
	}
	if got := browserHostOf("qits-ci", spec.Spec{}); got != "" {
		t.Fatal(got)
	}
	if got := browserHostOf("qits-", spec.Spec{PublicName: true}); got != "qits-" {
		t.Fatal(got)
	}
	if got := browserHostOf("qits-ci", spec.Spec{BrowserHostDeclared: true}); got != "ci" {
		t.Fatal(got)
	}
}

func TestDeploymentRowToDTOSplitsRetiredSettings(t *testing.T) {
	dto := deploymentRowToDTO(store.PdDeployment{ID: "d1", ApplicationName: "qits-a", RetiredSettings: sp("A, ,B"), Status: "ACTIVE"})
	if dto.ApplicationName != "qits-a" || !slices.Equal(dto.RetiredSettings, []string{"A", "B"}) {
		t.Fatalf("%+v", dto)
	}
	raw, _ := json.Marshal(dto)
	mustContain(t, string(raw), `"status":"ACTIVE"`)
}

// A second update of a service finds the first one's terminal status until swarm has taken the
// new one in, while the start-first predecessor still answers as healthy.
func TestAnUpdateIsNotLiveOnThePreviousUpdatesStatus(t *testing.T) {
	for name, old := range map[string]string{"completed": "completed", "rolled back": "rollback_completed", "none": ""} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			for _, v := range []string{"1.0.0", "1.0.1"} {
				h.spec(v, "routes: /demo\n")
			}
			h.ship("qits-demo", "1.0.0")
			svc := h.docker.Service("dev-qits-demo")
			svc.UpdateState, svc.StartedAt = old, "2026-12-21 10:00:00.123456789 +0000 UTC"
			// The update is accepted and its status stays the old one.
			h.docker.Outcome = func(string) (string, string) { return "", "" }
			h.docker.SetScript(func(args []string) (swarmRes, bool) {
				if len(args) > 3 && strings.HasPrefix(args[3], "{{if .UpdateStatus}}") {
					return outRes(old + "|2026-12-21 10:00:00.123456789 +0000 UTC|"), true
				}
				return swarmRes{}, false
			})
			h.ship("qits-demo", "1.0.1")
			rows := h.deployments("qits-demo")
			if rows[0].Status != "FAILED" || rows[1].Status != "ACTIVE" {
				t.Fatalf("new row %s: %s; old row %s", rows[0].Status, deref(rows[0].Detail), rows[1].Status)
			}
			mustContain(t, deref(rows[0].Detail), "did not converge")
		})
	}
}
