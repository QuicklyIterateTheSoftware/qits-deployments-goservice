package deploy

// The resolver's rollback (qits-4310 item 4). Ported from PdResolverRollbackTest and the restore
// cases of PdDirectAccessDeployTest.

import (
	"net/http"
	"slices"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

const (
	resolverApp = "qits-dns"
	resolverSvc = "dev-qits-dns"
	vOld        = "2026.1115.100000"
	vNew        = "2026.1116.100000"
)

// neverHealthy makes an update to an image tagged version stay "updating", the predecessor's task
// Running beside it, and a task of a service created with it stay in Starting. Either has a failed
// task and its log behind it.
func (h *harness) neverHealthy(version string) {
	h.docker.Outcome = func(image string) (string, string) {
		if strings.HasSuffix(image, ":"+version) {
			return "updating", ""
		}
		return "completed", ""
	}
	h.docker.SetScript(func(args []string) (swarm.CmdResult, bool) {
		if len(args) > 2 && args[0] == "service" && args[1] == "ps" {
			svc := h.docker.Service(args[2])
			if svc == nil || !strings.HasSuffix(svc.Image, ":"+version) {
				return swarm.CmdResult{}, false
			}
			if strings.Contains(argAfter(args, "--format"), "{{.Error}}") {
				return outRes("task1|" + svc.Image + "|Shutdown|Failed 1 second ago|task: non-zero exit (1)"), true
			}
			return swarm.CmdResult{}, false
		}
		if len(args) > 1 && args[0] == "service" && args[1] == "logs" && args[len(args)-1] == "task1" {
			return outRes("no upstream"), true
		}
		return swarm.CmdResult{}, false
	})
}

// applied are the creates and updates of svc, in order.
func (h *harness) applied(svc string) [][]string {
	var out [][]string
	for _, c := range h.docker.CallsLike("service") {
		if (c[1] == "create" && argAfter(c, "--name") == svc) || (c[1] == "update" && c[len(c)-1] == svc) {
			out = append(out, c)
		}
	}
	return out
}

func appliedImage(argv []string) string {
	if argv[1] == "update" {
		return argAfter(argv, "--image")
	}
	return argv[len(argv)-1]
}

func (h *harness) ship(app, version string) {
	h.t.Helper()
	h.announce(rel{app: app, version: version})
}

func TestAResolverThatNeverGoesHealthyPutsThePreviousVersionBackAndFailsTheNewOne(t *testing.T) {
	for name, tc := range map[string]struct{ spec, verb string }{
		// The fake attaches a service to qits-net only, so a private one is recreated every time.
		"recreated": {"routes: /dns\nexposure: private\n", "create"},
		"updated":   {"routes: /dns\n", "update"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.spec(vOld, tc.spec)
			h.spec(vNew, "routes: /dns,/new\n"+strings.TrimPrefix(tc.spec, "routes: /dns\n"))
			h.ship(resolverApp, vOld)
			previous := h.deployments(resolverApp)[0]
			if previous.Status != "ACTIVE" {
				t.Fatalf("first %+v", previous)
			}
			h.docker.ResetCalls()
			h.events.reset()
			h.neverHealthy(vNew)
			h.ship(resolverApp, vNew)

			rows := h.deployments(resolverApp)
			failed := rows[0]
			if failed.Status != "FAILED" || deref(failed.Version) != vNew {
				t.Fatalf("failed row %+v", failed)
			}
			if rows[1].ID != previous.ID || rows[1].Status != "ACTIVE" {
				t.Fatalf("the previous deployment is still the live one: %+v", rows[1])
			}
			detail := deref(failed.Detail)
			for _, want := range []string{
				"[rolled back: " + resolverApp + " " + vNew + " failed its health check",
				previous.ID + " (" + vOld + ") was recreated]",
				"did not converge", "task task1: Failed 1 second ago", "no upstream",
			} {
				mustContain(t, detail, want)
			}
			applied := h.applied(resolverSvc)
			if len(applied) != 2 || applied[0][1] != tc.verb || applied[1][1] != tc.verb {
				t.Fatalf("applied %v", applied)
			}
			if !strings.HasSuffix(appliedImage(applied[0]), ":"+vNew) || !strings.HasSuffix(appliedImage(applied[1]), "/qits/"+resolverApp+":"+vOld) {
				t.Fatalf("images %s then %s", appliedImage(applied[0]), appliedImage(applied[1]))
			}
			if got := h.docker.Service(resolverSvc).DeploymentID; got != previous.ID {
				t.Fatalf("the service is labelled %s, not the restored %s", got, previous.ID)
			}
			if got := h.docker.Service(resolverSvc).Labels[domain.LabelRoutes]; got != "/dns" {
				t.Fatalf("the restored service serves its own routes, got %q", got)
			}
			if len(h.events.named("DeploymentFailed")) != 1 || len(h.events.named("DeploymentActive")) != 0 {
				t.Fatalf("events %v", h.events.names())
			}

			// The healthy service proves nothing about the failed row: the next observation leaves both.
			h.e.Observer.ObserveOnce(h.ctx)
			if a, b := h.deployment(failed.ID).Status, h.deployment(previous.ID).Status; a != "FAILED" || b != "ACTIVE" {
				t.Fatalf("after an observation: failed row %s, previous row %s", a, b)
			}
		})
	}
}

func TestAResolverWhoseRecreateIsRefusedIsPutBackToo(t *testing.T) {
	h := newHarness(t)
	h.spec(vOld, "routes: /dns\nexposure: private\n")
	h.spec(vNew, "routes: /dns\nexposure: private\n")
	h.ship(resolverApp, vOld)
	h.docker.SetScript(func(args []string) (swarm.CmdResult, bool) {
		if args[0] == "service" && args[1] == "create" && strings.HasSuffix(args[len(args)-1], ":"+vNew) {
			return failRes("no suitable node"), true
		}
		return swarm.CmdResult{}, false
	})
	h.ship(resolverApp, vNew)
	rows := h.deployments(resolverApp)
	if rows[0].Status != "FAILED" || rows[1].Status != "ACTIVE" {
		t.Fatalf("rows %+v", rows)
	}
	mustContain(t, deref(rows[0].Detail), "[rolled back: ")
	mustContain(t, deref(rows[0].Detail), "no suitable node")
	if svc := h.docker.Service(resolverSvc); svc == nil || !strings.HasSuffix(svc.Image, ":"+vOld) {
		t.Fatalf("service %+v", svc)
	}
}

func TestARollbackThatIsRefusedOrDoesNotConvergeSaysSo(t *testing.T) {
	t.Run("refused", func(t *testing.T) {
		h := newHarness(t)
		h.spec(vOld, "routes: /dns\n")
		h.spec(vNew, "routes: /dns\n")
		h.ship(resolverApp, vOld)
		h.docker.SetScript(func(args []string) (swarm.CmdResult, bool) {
			if args[0] == "service" && args[1] == "update" && strings.HasSuffix(argAfter(args, "--image"), ":"+vOld) {
				return failRes("update out of sequence"), true
			}
			return outRes("Starting 1 second ago"), args[0] == "service" && args[1] == "ps"
		})
		h.ship(resolverApp, vNew)
		detail := deref(h.deployments(resolverApp)[0].Detail)
		mustContain(t, detail, "and rolling back to ")
		mustContain(t, detail, "was refused: ")
		mustContain(t, detail, "update out of sequence")
	})
	t.Run("not converged", func(t *testing.T) {
		h := newHarness(t)
		h.spec(vOld, "routes: /dns\n")
		h.spec(vNew, "routes: /dns\n")
		h.ship(resolverApp, vOld)
		h.docker.SetScript(func(args []string) (swarm.CmdResult, bool) {
			return outRes("Starting 1 second ago"), args[0] == "service" && args[1] == "ps"
		})
		h.ship(resolverApp, vNew)
		mustContain(t, deref(h.deployments(resolverApp)[0].Detail), "was recreated, though it has not converged yet: service "+resolverSvc+" did not converge")
	})
}

func TestTheEdgeVariantsAndOtherApplicationsAreNotRolledBack(t *testing.T) {
	for _, app := range []string{"qits-edge-overlay", "qits-edge-private", "qits-other"} {
		t.Run(app, func(t *testing.T) {
			h := newHarness(t)
			h.spec(vOld, "routes: /other\n")
			h.spec(vNew, "routes: /other\n")
			h.ship(app, vOld)
			h.docker.ResetCalls()
			h.neverHealthy(vNew)
			h.ship(app, vNew)
			failed := h.deployments(app)[0]
			if failed.Status != "FAILED" || strings.Contains(deref(failed.Detail), "rolled back") {
				t.Fatalf("row %+v: %s", failed, deref(failed.Detail))
			}
			if n := len(h.applied("dev-" + app)); n != 1 {
				t.Fatalf("only a resolver is rolled back this way: %d applies", n)
			}
		})
	}
}

func TestAHealthyResolverRestoresNothing(t *testing.T) {
	h := newHarness(t)
	h.spec(vOld, "routes: /dns\nexposure: private\n")
	h.spec(vNew, "routes: /dns\nexposure: private\n")
	h.ship(resolverApp, vOld)
	h.docker.ResetCalls()
	h.ship(resolverApp, vNew)
	rows := h.deployments(resolverApp)
	if rows[0].Status != "ACTIVE" || rows[1].Status != "DECOMMISSIONED" {
		t.Fatalf("rows %+v", rows)
	}
	if applied := h.applied(resolverSvc); len(applied) != 1 || !strings.HasSuffix(appliedImage(applied[0]), ":"+vNew) {
		t.Fatalf("applied %v", applied)
	}
}

func TestAResolverUpdateSwarmRolledBackIsNotRestoredAgain(t *testing.T) {
	h := newHarness(t)
	h.spec(vOld, "routes: /dns\n")
	h.spec(vNew, "routes: /dns\n")
	h.ship(resolverApp, vOld)
	h.docker.Outcome = func(string) (string, string) { return "rollback_completed", "update rolled back" }
	h.docker.ResetCalls()
	h.ship(resolverApp, vNew)
	rows := h.deployments(resolverApp)
	if rows[0].Status != "ROLLED_BACK" || rows[1].Status != "ACTIVE" {
		t.Fatalf("rows %+v", rows)
	}
	if n := len(h.applied(resolverSvc)); n != 1 {
		t.Fatalf("swarm reverted it; the deployer applies nothing more: %d", n)
	}
}

func TestAFirstResolverThatNeverGoesHealthyHasNothingToRollBackTo(t *testing.T) {
	h := newHarness(t)
	h.spec(vNew, "routes: /dns\n")
	h.neverHealthy(vNew)
	h.ship(resolverApp, vNew)
	d := h.deployments(resolverApp)[0]
	if d.Status != "FAILED" {
		t.Fatalf("row %+v", d)
	}
	mustContain(t, deref(d.Detail), "there is no ACTIVE version to roll back to]")
	if n := len(h.applied(resolverSvc)); n != 1 {
		t.Fatalf("%d applies", n)
	}
}

// aResolverRestoreKeepsTheDirectAccessKeys, aRestoreAfterAFailedDeployHandsTheCertificateLikeADeploy
// and aRestoreKeepsTheHeldCertificateWhenTheFetchFails.
func TestAResolverRestoreHandsWhatADeployHands(t *testing.T) {
	h := newHarness(t)
	fetches := 0
	h.certSrv.handle(func(w http.ResponseWriter, r *http.Request) {
		// The two deploys fetch; anything later finds qits-certificates unreachable.
		if fetches++; fetches > 2 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		jsonReply(200, map[string]any{"serial": "0A:0B", "chain": "chain", "key": "certificate-key"})(w, r)
	})
	content := "routes: /dns\nexposure: private\ningress: direct\ntls: wildcard\ncertificate_reload: memory\n" +
		"resources: postgresql:db, postgresql:eventstream:qits_dns_eventstream\n"
	h.spec(vOld, content)
	h.spec(vNew, content)
	h.ship(resolverApp, vOld)
	h.neverHealthy(vNew)
	h.ship(resolverApp, vNew)

	applied := h.applied(resolverSvc)
	if len(applied) != 3 {
		t.Fatalf("first deploy, failed deploy, restore: %v", applied)
	}
	deployed, restored := applied[0], applied[2]
	if !strings.HasSuffix(appliedImage(restored), ":"+vOld) || len(argsAfter(restored, "--secret")) != 2 {
		t.Fatalf("restored %v", restored)
	}
	// The same version from the same claims, settings and certificate: the same service, whole.
	sorted := func(argv []string) []string { return slices.Sorted(slices.Values(argv)) }
	if !slices.Equal(sorted(deployed), sorted(restored)) {
		t.Fatalf("the restore hands what a deploy hands:\n%q\n%q", deployed, restored)
	}
	if fetches != 2 {
		t.Fatalf("the restore asked qits-certificates: %d fetches", fetches)
	}
}

func TestAFailedRowWhoseServiceSwarmRevertedToTheActiveOneIsNotRecovered(t *testing.T) {
	h := newHarness(t)
	active := h.seedDeployment(depSeed{app: "qits-obs", status: "ACTIVE", version: "1.0.0", container: "dev-qits-obs"})
	failed := h.seedDeployment(depSeed{app: "qits-obs", status: "FAILED", version: "1.0.1", container: "dev-qits-obs"})
	h.docker.Put("dev-qits-obs", &fakeSvc{Image: obsImage + "1.0.0", DeploymentID: active.ID, Tasks: "Running"})
	h.e.Observer.ObserveOnce(h.ctx)
	if a, b := h.deployment(active.ID).Status, h.deployment(failed.ID).Status; a != "ACTIVE" || b != "FAILED" {
		t.Fatalf("active row %s, failed row %s", a, b)
	}
}

func TestARolledBackDeploymentRecordsItsFailedTasksWithoutTheSecretsItWasHanded(t *testing.T) {
	h := newHarness(t)
	content := "routes: /demo\nresources: postgresql:db\n"
	h.spec("1.0.0", content)
	h.spec("1.0.1", content)
	h.ship("qits-demo", "1.0.0")
	if _, err := h.pool.Exec(h.ctx, `INSERT INTO pd_setting (id, application_name, environment_name, setting_key, value, secret, updated_at)
		VALUES ('s1', 'qits-demo', 'dev', 'DEMO_PIN', 'pin-4711', true, now())`); err != nil {
		t.Fatal(err)
	}
	var password string
	if err := h.pool.QueryRow(h.ctx, `SELECT password FROM pd_resource WHERE application_name = 'qits-demo'`).Scan(&password); err != nil || password == "" {
		t.Fatalf("password %q: %v", password, err)
	}
	failedImage := ""
	h.docker.Outcome = func(image string) (string, string) {
		failedImage = image
		return "rollback_completed", "update rolled back"
	}
	h.docker.SetScript(func(args []string) (swarm.CmdResult, bool) {
		switch {
		case args[0] == "service" && args[1] == "ps" && strings.Contains(argAfter(args, "--format"), "{{.Error}}"):
			return outRes("t9|" + failedImage + "|Shutdown|Failed 2 seconds ago|exit 1"), true
		case args[0] == "service" && args[1] == "logs":
			return outRes("cannot log in as demo with " + password + ", pin pin-4711"), true
		}
		return swarm.CmdResult{}, false
	})
	h.ship("qits-demo", "1.0.1")
	d := h.deployments("qits-demo")[0]
	detail := deref(d.Detail)
	if d.Status != "ROLLED_BACK" || !strings.HasPrefix(detail, "[update rolled back]\nfailed tasks of ") {
		t.Fatalf("%s: %s", d.Status, detail)
	}
	mustContain(t, detail, "--- task t9: Failed 2 seconds ago — exit 1\ncannot log in as demo with ***, pin ***")
	sent := h.events.named("DeploymentFailed")
	if len(sent) != 1 {
		t.Fatalf("events %+v", sent)
	}
	// The event says what failed, without a line of any log.
	published := sent[0].Payload["detail"].(string)
	mustContain(t, published, "[update rolled back]\nfailed tasks of ")
	mustContain(t, published, "--- task t9: Failed 2 seconds ago — exit 1")
	if strings.Contains(published, "cannot log in") || strings.Contains(published, "service log") {
		t.Fatalf("published a log: %s", published)
	}
	if strings.Contains(detail, password) || strings.Contains(detail, "pin-4711") {
		t.Fatal("a secret was stored")
	}
}

// The release that broke its own health check, health path or memory must not hand them to the
// version that is put back.
func TestARestoredResolverIsConfiguredByItsOwnRelease(t *testing.T) {
	h := newHarness(t)
	h.spec(vOld, "routes: /dns\nhealth_path: /dns/q/health/live\nreplicas: 2\n")
	h.spec(vNew, "routes: /dns\nhealth_cmd: \"false\"\nmemory: 6m\nbinds: /nowhere:/data\n")
	h.ship(resolverApp, vOld)
	h.docker.ResetCalls()
	h.neverHealthy(vNew)
	h.ship(resolverApp, vNew)
	applied := h.applied(resolverSvc)
	if len(applied) != 2 {
		t.Fatalf("applied %v", applied)
	}
	restored := applied[1]
	mustContain(t, argAfter(restored, "--health-cmd"), "/dns/q/health/live")
	if argAfter(restored, "--limit-memory") != "0" || argAfter(restored, "--replicas") != "2" {
		t.Fatalf("restored %v", restored)
	}
	if d := deref(h.deployments(resolverApp)[0].Detail); strings.Contains(d, "configuration") {
		t.Fatalf("detail %s", d)
	}
}

func TestARestoreWhoseOwnConfigurationCannotBeReadSaysWhatItUsed(t *testing.T) {
	for name, tc := range map[string]struct{ exposure, want string }{
		"updated: swarm's own copy":                {"", "was recreated from swarm's copy of it"},
		"recreated: the failed release's settings": {"exposure: private\n", "was recreated with the failed release's configuration"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.spec(vOld, "routes: /dns\n"+tc.exposure)
			h.spec(vNew, "routes: /dns\n"+tc.exposure)
			h.ship(resolverApp, vOld)
			h.neverHealthy(vNew)
			h.git.answer(vOld, specPath, 500, "down")
			h.ship(resolverApp, vNew)
			rows := h.deployments(resolverApp)
			if rows[0].Status != "FAILED" || rows[1].Status != "ACTIVE" {
				t.Fatalf("rows %+v", rows)
			}
			mustContain(t, deref(rows[0].Detail), tc.want)
			mustContain(t, deref(rows[0].Detail), "could not be read (")
			svc := h.docker.Service(resolverSvc)
			if !strings.HasSuffix(svc.Image, ":"+vOld) || svc.TaskDep != rows[1].ID {
				t.Fatalf("service %+v", svc)
			}
		})
	}
}

func TestDockersOwnErrorIsStoredWithoutTheSecretsItRepeats(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /demo\nresources: postgresql:db\n")
	h.docker.SetScript(func(args []string) (swarm.CmdResult, bool) {
		if args[0] == "service" && args[1] == "create" {
			return failRes("invalid argument: " + strings.Join(args, " ")), true
		}
		return swarm.CmdResult{}, false
	})
	h.ship("qits-demo", "1.0.0")
	var password string
	if err := h.pool.QueryRow(h.ctx, `SELECT password FROM pd_resource WHERE application_name = 'qits-demo'`).Scan(&password); err != nil || password == "" {
		t.Fatalf("password %q: %v", password, err)
	}
	detail := deref(h.deployments("qits-demo")[0].Detail)
	mustContain(t, detail, "[apply failed: docker service create")
	if strings.Contains(detail, password) || strings.Contains(h.events.named("DeploymentFailed")[0].Payload["detail"].(string), password) {
		t.Fatal("the password was kept")
	}
}
