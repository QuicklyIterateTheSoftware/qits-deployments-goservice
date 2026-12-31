package deploy

// The resolver's rollback (qits-4310 item 4). Ported from PdResolverRollbackTest and the restore
// cases of PdDirectAccessDeployTest.

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

const (
	resolverApp = "qits-dns"
	resolverSvc = "dev-qits-dns"
	vOld        = "2026.1115.100000"
	vNew        = "2026.1116.100000"
)

// neverHealthy makes an update to an image tagged version fail its health check, with the output of its task. Swarm does
// not put the version before back either.
func (h *harness) neverHealthy(version string) {
	h.docker.Mu.Lock()
	defer h.docker.Mu.Unlock()
	h.docker.Outcome = func(image string) (string, string) {
		if strings.HasSuffix(image, ":"+version) {
			return "paused", ""
		}
		return "completed", ""
	}
	h.nodes.Failed = []nodescontrol.FailedTask{{ID: "task1", State: "failed", Error: sp("task: non-zero exit (1)"), Log: sp("no upstream")}}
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
		"private": {"routes: /dns\nexposure: private\n", "update"},
		"public":  {"routes: /dns\n", "update"},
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
				"the health check said no", "task task1: failed", "no upstream",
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

// A refused definition changed nothing, so nothing is put back.
func TestAResolverWhoseDefinitionIsRefusedRunsOn(t *testing.T) {
	h := newHarness(t)
	h.spec(vOld, "routes: /dns\nexposure: private\n")
	h.spec(vNew, "routes: /dns\nexposure: private\n")
	h.ship(resolverApp, vOld)
	h.docker.SetScript(func(args []string) (swarmRes, bool) {
		if args[0] == "service" && args[1] == "update" && strings.HasSuffix(appliedImage(args), ":"+vNew) {
			return failRes("no suitable node"), true
		}
		return swarmRes{}, false
	})
	h.ship(resolverApp, vNew)
	rows := h.deployments(resolverApp)
	if rows[0].Status != "FAILED" || rows[1].Status != "ACTIVE" {
		t.Fatalf("rows %+v", rows)
	}
	mustContain(t, deref(rows[0].Detail), "no suitable node")
	if n := len(h.docker.CallsLike("service", "update")); n != 1 {
		t.Fatalf("%d updates", n)
	}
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
		h.docker.SetScript(func(args []string) (swarmRes, bool) {
			if args[0] == "service" && args[1] == "update" && strings.HasSuffix(argAfter(args, "--image"), ":"+vOld) {
				return failRes("update out of sequence"), true
			}
			return swarmRes{}, false
		})
		h.neverHealthy(vNew)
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
		h.docker.Outcome = func(image string) (string, string) {
			if strings.HasSuffix(image, ":"+vNew) {
				return "paused", ""
			}
			return "updating", ""
		}
		h.ship(resolverApp, vNew)
		mustContain(t, deref(h.deployments(resolverApp)[0].Detail), "was recreated, though it has not converged yet: nodes-control has no result for "+resolverSvc)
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
	sorted := func(argv []string) []string {
		i := slices.Index(argv, "--replicas")
		return slices.Sorted(slices.Values(slices.DeleteFunc(slices.Clone(argv[i:]), func(a string) bool { return a == "--image" || a == resolverSvc })))
	}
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
	h.docker.Outcome = func(string) (string, string) { return "rollback_completed", "update rolled back" }
	h.nodes.Set(func() {
		h.nodes.Failed = []nodescontrol.FailedTask{{ID: "t9", State: "failed", Error: sp("exit 1"), Log: sp("cannot log in as demo with " + password + ", pin pin-4711")}}
	})
	h.ship("qits-demo", "1.0.1")
	d := h.deployments("qits-demo")[0]
	detail := deref(d.Detail)
	if d.Status != "ROLLED_BACK" || !strings.HasPrefix(detail, "[update rolled back (unhealthy)]\nfailed tasks of ") {
		t.Fatalf("%s: %s", d.Status, detail)
	}
	mustContain(t, detail, "--- task t9: failed — exit 1\ncannot log in as demo with ***, pin ***")
	sent := h.events.named("DeploymentFailed")
	if len(sent) != 1 {
		t.Fatalf("events %+v", sent)
	}
	// The event says what failed, without a line of any log.
	published := sent[0].Payload["detail"].(string)
	mustContain(t, published, "[update rolled back (unhealthy)]\nfailed tasks of ")
	mustContain(t, published, "--- task t9: failed — exit 1")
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
	if argAfter(restored, "--limit-memory") != "" || argAfter(restored, "--replicas") != "2" {
		t.Fatalf("restored %v", restored)
	}
	if d := deref(h.deployments(resolverApp)[0].Detail); strings.Contains(d, "configuration") {
		t.Fatalf("detail %s", d)
	}
}

func TestARestoreWhoseOwnConfigurationCannotBeReadSaysWhatItUsed(t *testing.T) {
	for name, tc := range map[string]struct{ exposure, want string }{
		"swarm's own copy": {"", "was recreated from swarm's copy of it"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.spec(vOld, "routes: /dns\n"+tc.exposure)
			h.spec(vNew, "routes: /dns\n"+tc.exposure)
			h.ship(resolverApp, vOld)
			previous := h.deployments(resolverApp)[0]
			if _, err := h.pool.Exec(h.ctx, "DELETE FROM pd_prepared_spec WHERE deployment_id = $1", previous.ID); err != nil {
				t.Fatal(err)
			}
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

// After a restart, a resolver whose previous version's file is unreadable is put back with the failed release's
// whole definition, or not at all.
func TestAFailedResolverTakenUpAgainIsPutBackWithAWholeDefinitionOrStaysAsItIs(t *testing.T) {
	const (
		definition = "routes: /dns\nimage: dns-image\nvolumes: private:data:/data\nupdate_order: stop-first\npublishes: 5353:53/udp\nhealth_cmd: "
		notBack    = "nodes-control did not put it back, and no configuration for it could be read: "
	)
	for name, tc := range map[string]struct {
		stored, readable, refuses bool   // refuses: nodes-control keeps the version before, and refuses to put it back
		health                    string // of the definition that is sent, "" when none is
	}{
		"stored and readable":               {stored: true, readable: true, health: "stored-check"},
		"only readable":                     {readable: true, health: "file-check"},
		"only stored":                       {stored: true, health: "stored-check"},
		"only readable, a refused rollback": {readable: true, refuses: true, health: "file-check"},
		"only stored, a refused rollback":   {stored: true, refuses: true, health: "stored-check"},
		"neither":                           {},
		"neither, a refused rollback":       {refuses: true},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			stored := ""
			if tc.stored {
				stored = definition + "stored-check\n"
			}
			live, row := h.leftStarting(resolverApp, stored, nodescontrol.OutcomeFailed)
			h.git.answer(vOld, specPath, 500, "down")
			h.git.answer(vNew, specPath, 500, "down")
			if tc.readable {
				h.spec(vNew, definition+"file-check\n")
			}
			if tc.refuses {
				h.docker.SetScript(func(args []string) (swarmRes, bool) {
					return failRes("rollback refused"), len(args) > 1 && args[1] == "rollback"
				})
			} else {
				h.keepsNoVersionBefore(resolverSvc)
			}
			h.e.SweepInFlight(h.ctx)
			got := h.deployment(row.ID)
			if got.Status != "FAILED" {
				t.Fatalf("%s: %s", got.Status, deref(got.Detail))
			}
			if asked := slices.Contains(h.nodes.Called(), "POST rollback"); asked != tc.refuses {
				t.Fatalf("asked for the version before: %v", h.nodes.Called())
			}
			sent := h.nodes.Defined()
			if tc.health == "" {
				if len(sent) != 0 || h.docker.Service(resolverSvc).DeploymentID != row.ID {
					t.Fatalf("sent %+v", sent)
				}
				mustContain(t, deref(got.Detail), "it was not rolled back to "+live.ID+" ("+vOld+"): "+notBack)
				mustContain(t, deref(got.Detail), "; nor that of the failed release: ")
				return
			}
			if len(sent) != 1 {
				t.Fatalf("%d definitions: %s", len(sent), deref(got.Detail))
			}
			req := sent[0]
			if req.Deployment != live.ID || req.Image != "registry.qits.wohlben.eu/qits/dns-image:"+vOld {
				t.Errorf("deployment %s, image %s", req.Deployment, req.Image)
			}
			if req.Health == nil || req.Health.Command != tc.health {
				t.Errorf("health %+v", req.Health)
			}
			if len(req.Networks) != 1 || len(req.Volumes) != 0 || len(req.Directories) != 1 || req.Directories[0].Path != "/data" || len(req.Ports) != 1 || req.Ports[0].Target != 53 {
				t.Errorf("networks %+v, volumes %+v, directories %+v, ports %+v", req.Networks, req.Volumes, req.Directories, req.Ports)
			}
			mustContain(t, deref(got.Detail), "was recreated with the failed release's configuration")
		})
	}
}

func (h *harness) keepsNoVersionBefore(service string) {
	h.nodes.Set(func() {
		s := h.nodes.Services[h.driver.HomeOf(service).ID]
		s.Results = s.Results[:1]
	})
}

// wantLeftAlone checks that a resolver with the deployment live got nothing more than before, and that the failed row is
// settled and announced once, with that in its detail.
func (h *harness) wantLeftAlone(live, row store.PdDeployment, before []string, detail string) {
	h.t.Helper()
	d := h.deployment(row.ID)
	if d.Status != "FAILED" {
		h.t.Fatalf("%s: %s", d.Status, deref(d.Detail))
	}
	if got := h.nodes.Called(); !slices.Equal(got, before) {
		h.t.Errorf("sent over a resolver that is back: %v, before %v", got, before)
	}
	mustContain(h.t, deref(d.Detail), detail)
	if got := h.docker.Service(resolverSvc).DeploymentID; got != live.ID {
		h.t.Errorf("the resolver has the deployment %s, not %s", got, live.ID)
	}
	if got := h.deployment(live.ID).Status; got != "ACTIVE" {
		h.t.Errorf("the version before is %s", got)
	}
	h.wantEvents("DeploymentFailed", 1)
}

const failedDefinition = "routes: /dns\nimage: dns-image\nhealth_cmd: check-of-the-failed-release\n"

// The deployer is stopped once nodes-control was asked to put the resolver back, and before the row is settled. By
// then nodes-control keeps no version before any more.
func TestARestartInTheMiddleOfARestoreSendsNothingOverTheResolver(t *testing.T) {
	for name, tc := range map[string]struct {
		stored, oldReadable, newReadable bool
		put                              bool // nodes-control keeps no version before, so the restore is a definition
		pending                          bool // the restore is still under way when the next process starts
	}{
		"only the failed definition stored": {stored: true},
		"no definition at all":              {},
		"only the failed release's file":    {newReadable: true},
		"stored, still under way":           {stored: true, pending: true},
		"no definition, still under way":    {pending: true},
		"by a definition":                   {stored: true, put: true},
		"by a definition, still under way":  {stored: true, put: true, pending: true},
		"by its own file":                   {stored: true, oldReadable: true},
		"by its own file, still under way":  {stored: true, oldReadable: true, pending: true},
		"by its own file, none kept before": {oldReadable: true, put: true},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.runsAs(selfSvc)
			stored := ""
			if tc.stored {
				stored = failedDefinition
			}
			live, row := h.leftStarting(resolverApp, stored, nodescontrol.OutcomeFailed)
			h.git.answer(vOld, specPath, 500, "down")
			h.git.answer(vNew, specPath, 500, "down")
			if tc.oldReadable {
				h.spec(vOld, "routes: /dns\nimage: dns-image\nhealth_cmd: good-check\n")
			}
			if tc.newReadable {
				h.spec(vNew, failedDefinition)
			}
			if tc.put {
				h.keepsNoVersionBefore(resolverSvc)
			}
			ctx, stop := context.WithCancel(h.ctx)
			defer stop()
			h.docker.SetScript(func(args []string) (swarmRes, bool) {
				if args[0] == "service" && (args[1] == "rollback" || args[1] == "update") {
					stop()
				}
				return swarmRes{}, false
			})
			h.e.SweepInFlight(ctx)
			waitFor(t, func() bool { return h.docker.Service(resolverSvc).DeploymentID == live.ID })
			h.docker.SetScript(nil)
			if d := h.deployment(row.ID); d.Status != "STARTING" {
				t.Fatalf("settled before the restart: %s: %s", d.Status, deref(d.Detail))
			}
			before, id := h.nodes.Called(), h.driver.HomeOf(resolverSvc).ID
			if len(before) != 1 {
				t.Fatalf("the restore called %v", before)
			}
			if tc.pending {
				polls := 0
				h.nodes.Set(func() {
					s := h.nodes.Services[id]
					s.Results[0].Outcome = nodescontrol.OutcomePending
					h.nodes.Before = func(int) {
						if polls++; polls == 20 {
							s.Results[0].Outcome = nodescontrol.OutcomeHealthy
						}
					}
				})
			}
			h.nextProcess()
			h.wantLeftAlone(live, row, before, live.ID+" ("+vOld+") was put back already]")
		})
	}
}

// While it is not known whether nodes-control has taken the request to put the resolver back, no other one follows.
func TestARestoreWhoseAnswerIsLostIsAskedForAndNotFollowedByAnother(t *testing.T) {
	for name, restart := range map[string]bool{"the same process": false, "the next process": true} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.runsAs(selfSvc)
			live, row := h.leftStarting(resolverApp, failedDefinition, nodescontrol.OutcomeFailed)
			h.git.answer(vOld, specPath, 500, "down")
			h.docker.SetScript(func(args []string) (swarmRes, bool) {
				if args[0] == "service" && args[1] == "rollback" {
					h.nodes.Set(func() { h.nodes.Lose, h.nodes.Down = true, true }) // it is done, and nobody hears of it
				}
				return swarmRes{}, false
			})
			h.e.SweepInFlight(h.ctx)
			d := h.deployment(row.ID)
			if d.Status != "STARTING" {
				t.Fatalf("%s: %s", d.Status, deref(d.Detail))
			}
			before := h.nodes.Called()
			h.nodes.Set(func() { h.nodes.Down = false })
			if restart {
				h.nextProcess()
			} else {
				h.goOn()
			}
			h.wantLeftAlone(live, row, before, "was put back already]")
		})
	}
}

// The same without a restart: the deployment itself puts the resolver back, and nodes-control falls silent.
func TestAResolverIsPutBackOnceNodesControlSaysWhatItHas(t *testing.T) {
	h := newHarness(t)
	h.spec(vOld, "routes: /dns\n")
	h.spec(vNew, "routes: /dns\n")
	h.ship(resolverApp, vOld)
	h.events.reset()
	h.neverHealthy(vNew)
	h.nodes.Set(func() {
		h.nodes.After = func(int) {
			for _, s := range h.nodes.Services {
				if s.Name == resolverSvc && s.Results[0].Outcome == nodescontrol.OutcomeFailed && len(h.nodes.Calls) == 2 {
					h.nodes.SwarmAway = true
				}
			}
		}
	})
	h.ship(resolverApp, vNew)
	row := h.deployments(resolverApp)[0]
	if row.Status != "STARTING" || len(h.nodes.Called()) != 2 {
		t.Fatalf("%s after %v: %s", row.Status, h.nodes.Called(), deref(row.Detail))
	}
	h.nodes.Set(func() { h.nodes.After, h.nodes.SwarmAway = nil, false })
	h.goOn()
	row = h.deployment(row.ID)
	if row.Status != "FAILED" || !strings.HasSuffix(h.docker.Service(resolverSvc).Image, ":"+vOld) {
		t.Fatalf("%s: %s", row.Status, deref(row.Detail))
	}
	mustContain(t, deref(row.Detail), "was recreated]")
	h.wantEvents("DeploymentFailed", 1)
}

// A version can fail before the swarm has it, as when its image cannot be pulled. The one before runs on.
func TestAResolverThatTheFailedVersionNeverReachedIsLeftAlone(t *testing.T) {
	h := newHarness(t)
	h.runsAs(selfSvc)
	live, row := h.leftStarting(resolverApp, failedDefinition, nodescontrol.OutcomeFailed)
	h.docker.Mu.Lock()
	h.docker.Revert(h.docker.Services[resolverSvc])
	h.docker.Mu.Unlock()
	h.e.SweepInFlight(h.ctx)
	h.wantLeftAlone(live, row, nil, live.ID+" ("+vOld+") runs on, and nothing was sent]")
}

// Every row of the rule in swarm.StandingOf: what nodes-control says after the failure, and what is sent.
func TestWhatAFailedResolverGetsByWhatNodesControlSays(t *testing.T) {
	const (
		before, failed, older, later = "before", "failed", "older", "later"
		healthy, broke, back, wait   = nodescontrol.OutcomeHealthy, nodescontrol.OutcomeFailed, nodescontrol.OutcomeRolledBack, nodescontrol.OutcomePending
		again                        = "before~failed"
	)
	type result struct{ of, outcome string } // of "" is a restart
	history := func(rs ...result) []result { return rs }
	for name, tc := range map[string]struct {
		results []result // since the deployment before got healthy, the oldest first
		has     string   // the deployment that the service has, "" for no service
		down    bool     // none of its tasks runs
		silent  bool     // no manager of the swarm calls
		sent    string   // the name that a definition is sent by, "" for none
		detail  string   // "" when it is asked again
	}{
		"the failed one is there":                     {results: history(result{failed, broke}), has: failed, down: true, sent: before, detail: "was recreated]"},
		"the failed one is there, with a task":        {results: history(result{failed, broke}), has: failed, sent: before, detail: "was recreated]"},
		"the one before never left":                   {results: history(result{failed, broke}), has: before, detail: "runs on, and nothing was sent]"},
		"Swarm put it back, and it does not run":      {results: history(result{failed, broke}), has: before, down: true, sent: before, detail: "was recreated]"},
		"a broken one of an earlier failure":          {results: history(result{older, broke}, result{failed, broke}), has: older, down: true, sent: before, detail: "was recreated]"},
		"an older one that runs":                      {results: history(result{older, broke}, result{failed, broke}), has: older, detail: "the service runs another version than that one]"},
		"it runs after a restart":                     {results: history(result{failed, broke}, result{"", healthy}), has: failed, detail: "the service runs another version than that one]"},
		"a restart failed":                            {results: history(result{failed, broke}, result{"", broke}), has: failed, down: true, sent: before, detail: "was recreated]"},
		"a restart is under way":                      {results: history(result{failed, broke}, result{"", wait}), has: failed, down: true},
		"nothing runs, and it has not failed":         {results: history(result{failed, broke}, result{"", healthy}), has: failed, down: true},
		"the swarm is silent":                         {results: history(result{failed, broke}), has: failed, down: true, silent: true},
		"there is no service":                         {results: history(result{failed, broke}), sent: before, detail: "was recreated]"},
		"there is no service, and it never failed":    {sent: again, detail: "was recreated]"},
		"a later one has come":                        {results: history(result{failed, broke}, result{later, healthy}), has: later, detail: "the service has another deployment by now]"},
		"a later one is under way":                    {results: history(result{failed, broke}, result{later, wait}), has: failed, down: true, detail: "the service has another deployment by now]"},
		"it was restored":                             {results: history(result{failed, broke}, result{before, healthy}), has: before, detail: "was put back already]"},
		"it was restored, and failed":                 {results: history(result{failed, broke}, result{before, broke}), has: before, down: true, detail: "was put back already, though it has not converged yet: "},
		"it was restored, and rolled back":            {results: history(result{failed, broke}, result{before, back}), has: failed, down: true, detail: "was put back already, though it has not converged yet: "},
		"it was restored by the other name":           {results: history(result{failed, broke}, result{again, healthy}), has: before, detail: "was put back already]"},
		"it was restored so, and failed":              {results: history(result{failed, broke}, result{again, broke}), has: before, down: true, detail: "was put back already, though it has not converged yet: "},
		"an earlier restore failed":                   {results: history(result{older, broke}, result{before, broke}, result{failed, broke}), has: before, down: true, sent: again, detail: "was recreated]"},
		"an earlier restore failed, and it was never": {results: history(result{older, broke}, result{before, broke}), has: before, down: true, sent: again, detail: "was recreated]"},
		"an earlier restore came back late":           {results: history(result{older, broke}, result{before, broke}), has: before, detail: "runs on, and nothing was sent]"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.runsAs(selfSvc)
			oldID := ids.New().String()
			live, row := h.leftStarting(resolverApp, failedDefinition, broke)
			h.spec(vOld, "routes: /dns\nimage: dns-image\nhealth_cmd: good-check\n")
			named := map[string]string{before: live.ID, failed: row.ID, older: oldID, later: ids.New().String(), again: live.ID + "~" + row.ID, "": "a-restart"}
			h.docker.Mu.Lock()
			svc := h.docker.Services[resolverSvc]
			if svc.DeploymentID, svc.TaskDep, svc.Tasks = named[tc.has], named[tc.has], "Running"; tc.down {
				svc.Tasks = "Starting 1 second ago"
			}
			if tc.has == "" {
				delete(h.docker.Services, resolverSvc)
			}
			h.docker.Mu.Unlock()
			h.nodes.Set(func() {
				s := h.nodes.Services[h.driver.HomeOf(resolverSvc).ID]
				s.Results = s.Results[1:]
				for i, r := range tc.results {
					one := nodescontrol.Result{Generation: int64(i + 2), Operation: nodescontrol.OperationDeploy, Deployment: sp(named[r.of]), Outcome: r.outcome}
					if r.of == "" {
						one.Operation = "restart"
					}
					s.Results = append([]nodescontrol.Result{one}, s.Results...)
				}
				h.nodes.SwarmAway = tc.silent
			})
			a := adoptedRow{row: row, tier: h.env, spec: h.e.rowSpec(h.ctx, row).spec}
			detail, known := h.e.restoreResolverOf(h.ctx, a)
			if known != (tc.detail != "") {
				t.Fatalf("known %v: %s", known, detail)
			}
			mustContain(t, detail, tc.detail)
			if tc.down && strings.Contains(detail, "runs on") {
				t.Errorf("it does not run: %s", detail)
			}
			sent := []string{}
			for _, req := range h.nodes.Defined() {
				if sent = append(sent, req.Deployment); req.Labels[domain.LabelDeployment] != live.ID || req.Health == nil || req.Health.Command != "good-check" {
					t.Errorf("not its own definition: %+v", req)
				}
			}
			if want := named[tc.sent]; tc.sent == "" && len(sent) != 0 || tc.sent != "" && !slices.Equal(sent, []string{want}) {
				t.Errorf("sent %v, want %q (%s)", sent, tc.sent, want)
			}
			if tc.detail == "" {
				return
			}
			// Asked again, as by the next process, it sends nothing more.
			if _, known := h.e.restoreResolverOf(h.ctx, a); !known || len(h.nodes.Defined()) != len(sent) {
				t.Errorf("a second restore: known %v, sent %d", known, len(h.nodes.Defined()))
			}
		})
	}
}

// A restore that fails too is not repeated for the same release, also not by the next process.
func TestARestoreThatFailsIsTriedOnceForEachFailedRelease(t *testing.T) {
	h := newHarness(t)
	h.runsAs(selfSvc)
	live, row := h.leftStarting(resolverApp, failedDefinition, nodescontrol.OutcomeFailed)
	h.spec(vOld, "routes: /dns\nimage: dns-image\n")
	h.docker.Mu.Lock()
	h.docker.Outcome = func(string) (string, string) { return "paused", "" }
	h.docker.Mu.Unlock()
	h.e.SweepInFlight(h.ctx)
	h.nextProcess()
	mustContain(t, deref(h.deployment(row.ID).Detail), "was recreated, though it has not converged yet: ")
	if sent := h.nodes.Defined(); len(sent) != 1 || sent[0].Deployment != live.ID {
		t.Fatalf("sent %d for the first one", len(sent))
	}

	const v3 = "2026.1117.100000"
	h.spec(v3, failedDefinition)
	h.neverHealthy(v3) // the one before is good again
	h.ship(resolverApp, v3)
	third := h.deployments(resolverApp)[0]
	sent := h.nodes.Defined()
	if len(sent) != 3 || sent[2].Deployment != live.ID+"~"+third.ID {
		t.Fatalf("sent %d: %s", len(sent), deref(third.Detail))
	}
	if got := h.docker.Service(resolverSvc); third.Status != "FAILED" || got.DeploymentID != live.ID || !strings.HasPrefix(got.Tasks, "Running") {
		t.Fatalf("%s, the resolver has %s: %s", third.Status, got.DeploymentID, deref(third.Detail))
	}
	mustContain(t, deref(third.Detail), "was recreated]")
	h.wantEvents("DeploymentFailed", 2)

	// nodes-control keeps the version before by that other name now, and puts it back when its file cannot be read.
	const v4 = "2026.1118.100000"
	h.spec(v4, failedDefinition)
	h.neverHealthy(v4)
	h.git.answer(vOld, specPath, 500, "down")
	h.git.atCommit("sha-"+vOld, specPath, 500, "down")
	h.ship(resolverApp, v4)
	fourth := h.deployments(resolverApp)[0]
	mustContain(t, deref(fourth.Detail), "was recreated from swarm's copy of it")
	if got := h.docker.Service(resolverSvc).DeploymentID; got != live.ID {
		t.Fatalf("the resolver has %s: %s", got, deref(fourth.Detail))
	}
}

func TestAResolverWithAnotherDeploymentThanTheFailedOneIsLeftAlone(t *testing.T) {
	h := newHarness(t)
	h.runsAs(selfSvc)
	_, row := h.leftStarting(resolverApp, failedDefinition, nodescontrol.OutcomeFailed)
	h.docker.Mu.Lock()
	h.docker.Services[resolverSvc].DeploymentID = "of-somebody-else"
	h.docker.Mu.Unlock()
	h.e.SweepInFlight(h.ctx)
	d := h.deployment(row.ID)
	mustContain(t, deref(d.Detail), "the service has another deployment by now]")
	if got := h.nodes.Called(); d.Status != "FAILED" || len(got) != 0 {
		t.Fatalf("%s, sent %v", d.Status, got)
	}
}

func TestARefusalIsStoredWithoutTheSecretsItRepeats(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /demo\nresources: postgresql:db\n")
	h.docker.SetScript(func(args []string) (swarmRes, bool) {
		if args[0] == "service" && args[1] == "create" {
			return failRes("invalid argument: " + strings.Join(args, " ")), true
		}
		return swarmRes{}, false
	})
	h.ship("qits-demo", "1.0.0")
	var password string
	if err := h.pool.QueryRow(h.ctx, `SELECT password FROM pd_resource WHERE application_name = 'qits-demo'`).Scan(&password); err != nil || password == "" {
		t.Fatalf("password %q: %v", password, err)
	}
	detail := deref(h.deployments("qits-demo")[0].Detail)
	mustContain(t, detail, "[apply failed: nodes-control answered 400 refused: invalid argument: service create")
	if strings.Contains(detail, password) || strings.Contains(h.events.named("DeploymentFailed")[0].Payload["detail"].(string), password) {
		t.Fatal("the password was kept")
	}
}

// Every row of the planResolverRestore state & fallback table (qits-5964).
func TestPlanResolverRestoreReadsStoredSpecBeforeGitHost(t *testing.T) {
	const (
		oldSpec = "routes: /dns\nmemory: 256m\nhealth_path: /dns/q/health/live\nreplicas: 2\n"
		newSpec = "routes: /dns\nmemory: 6m\nhealth_cmd: \"false\"\n"
		tlsSpec = "routes: /dns\nexposure: private\ningress: direct\ntls: wildcard\ncertificate_reload: memory\n"
	)

	t.Run("present and valid, git host down, different memory limit from failed release", func(t *testing.T) {
		h := newHarness(t)
		h.spec(vOld, oldSpec)
		h.spec(vNew, newSpec)
		h.ship(resolverApp, vOld)
		previous := h.deployments(resolverApp)[0]
		hitsBefore := h.git.hitCount(vOld, specPath)
		h.git.answer(vOld, specPath, 500, "down")
		h.docker.ResetCalls()
		h.neverHealthy(vNew)
		h.ship(resolverApp, vNew)

		if got := h.git.hitCount(vOld, specPath); got != hitsBefore {
			t.Fatalf("git host was called %d extra times for %s", got-hitsBefore, vOld)
		}
		rows := h.deployments(resolverApp)
		if rows[0].Status != "FAILED" || rows[1].ID != previous.ID || rows[1].Status != "ACTIVE" {
			t.Fatalf("rows %+v", rows)
		}
		mustContain(t, deref(rows[0].Detail), previous.ID+" ("+vOld+") was recreated]")
		applied := h.applied(resolverSvc)
		if len(applied) != 2 {
			t.Fatalf("applied %v", applied)
		}
		restored := applied[1]
		mustContain(t, argAfter(restored, "--health-cmd"), "/dns/q/health/live")
		if got := argAfter(restored, "--limit-memory"); got != "256m" {
			t.Fatalf("restored memory limit %q, want 256m (268435456)", got)
		}
		if got := argAfter(restored, "--replicas"); got != "2" {
			t.Fatalf("restored replicas %q, want 2", got)
		}
	})

	t.Run("present and valid, TLS projectOfRow fails", func(t *testing.T) {
		h := newHarness(t)
		h.certSrv.handle(jsonReply(200, map[string]any{"serial": "0A:0B", "chain": "chain", "key": "certificate-key"}))
		h.spec(vOld, tlsSpec)
		h.spec(vNew, tlsSpec)
		h.ship(resolverApp, vOld)
		previous := h.deployments(resolverApp)[0]
		hitsBefore := h.git.hitCount(vOld, specPath)
		h.git.answer(vOld, specPath, 500, "down")
		h.projects.handle(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusInternalServerError) })
		if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment_request SET project_id = 'unknown-project' WHERE deployment_id = $1", previous.ID); err != nil {
			t.Fatal(err)
		}

		plan := h.e.planResolverRestore(h.ctx, h.env, resolverApp, "other-dep", nil)
		if plan.declared != nil || plan.unreadable == "" {
			t.Fatalf("expected unreadable plan with nil declared, got %+v", plan)
		}
		if got := h.git.hitCount(vOld, specPath); got != hitsBefore {
			t.Fatalf("git host was called %d extra times for %s", got-hitsBefore, vOld)
		}

		h.neverHealthy(vNew)
		h.ship(resolverApp, vNew)
		if got := h.git.hitCount(vOld, specPath); got != hitsBefore {
			t.Fatalf("git host was called %d extra times for %s during fallback", got-hitsBefore, vOld)
		}
		rows := h.deployments(resolverApp)
		if rows[0].Status != "FAILED" || rows[1].Status != "ACTIVE" {
			t.Fatalf("rows %+v", rows)
		}
		mustContain(t, deref(rows[0].Detail), "was recreated from swarm's copy of it")
	})

	for name, certFails := range map[string]bool{
		"present and valid, TLS differs from current, cert fetch succeeds": false,
		"present and valid, TLS differs from current, cert fetch fails":    true,
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			certCalls := 0
			h.certSrv.handle(func(w http.ResponseWriter, r *http.Request) {
				certCalls++
				if certFails && certCalls > 1 {
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				jsonReply(200, map[string]any{"serial": "0A:0B", "chain": "chain", "key": "certificate-key"})(w, r)
			})
			h.spec(vOld, tlsSpec)
			h.ship(resolverApp, vOld)
			hitsBefore := h.git.hitCount(vOld, specPath)
			h.git.answer(vOld, specPath, 500, "down")

			current := spec.Spec{TLS: spec.TLSNone}
			plan := h.e.planResolverRestore(h.ctx, h.env, resolverApp, "other-dep", &current)
			if got := h.git.hitCount(vOld, specPath); got != hitsBefore {
				t.Fatalf("git host was called %d extra times for %s", got-hitsBefore, vOld)
			}
			if plan.declared == nil || plan.declared.TLS != spec.TLSWildcard {
				t.Fatalf("expected stored TLS spec, got %+v", plan)
			}
			if certCalls != 2 {
				t.Fatalf("expected cert fetch during planResolverRestore, got %d total calls", certCalls)
			}
			if certFails && plan.cert != nil {
				t.Fatalf("expected nil cert when fetch fails, got %+v", plan.cert)
			}
			if !certFails && plan.cert == nil {
				t.Fatal("expected fetched cert when TLS differs from current")
			}
		})
	}

	t.Run("absent stored spec, git host valid", func(t *testing.T) {
		h := newHarness(t)
		h.spec(vOld, oldSpec)
		h.spec(vNew, newSpec)
		h.ship(resolverApp, vOld)
		previous := h.deployments(resolverApp)[0]
		if _, err := h.pool.Exec(h.ctx, "DELETE FROM pd_prepared_spec WHERE deployment_id = $1", previous.ID); err != nil {
			t.Fatal(err)
		}
		hitsBefore := h.git.hitCount(vOld, specPath)
		h.docker.ResetCalls()
		h.neverHealthy(vNew)
		h.ship(resolverApp, vNew)

		if got := h.git.hitCount(vOld, specPath); got != hitsBefore+1 {
			t.Fatalf("expected 1 git host call for %s, got %d", vOld, got-hitsBefore)
		}
		rows := h.deployments(resolverApp)
		if rows[0].Status != "FAILED" || rows[1].Status != "ACTIVE" {
			t.Fatalf("rows %+v", rows)
		}
		mustContain(t, deref(rows[0].Detail), previous.ID+" ("+vOld+") was recreated]")
		applied := h.applied(resolverSvc)
		if len(applied) != 2 || argAfter(applied[1], "--limit-memory") != "256m" {
			t.Fatalf("restored %v", applied)
		}
	})

	t.Run("absent stored spec, git host unreachable", func(t *testing.T) {
		h := newHarness(t)
		h.spec(vOld, oldSpec)
		h.spec(vNew, newSpec)
		h.ship(resolverApp, vOld)
		previous := h.deployments(resolverApp)[0]
		if _, err := h.pool.Exec(h.ctx, "DELETE FROM pd_prepared_spec WHERE deployment_id = $1", previous.ID); err != nil {
			t.Fatal(err)
		}
		hitsBefore := h.git.hitCount(vOld, specPath)
		h.git.answer(vOld, specPath, 500, "down")
		h.neverHealthy(vNew)
		h.ship(resolverApp, vNew)

		if got := h.git.hitCount(vOld, specPath); got != hitsBefore+1 {
			t.Fatalf("expected 1 git host call for %s, got %d", vOld, got-hitsBefore)
		}
		rows := h.deployments(resolverApp)
		if rows[0].Status != "FAILED" || rows[1].Status != "ACTIVE" {
			t.Fatalf("rows %+v", rows)
		}
		mustContain(t, deref(rows[0].Detail), "was recreated from swarm's copy of it")
	})

	for name, tc := range map[string]struct {
		corruptDB bool // true: simulate DB error by renaming pd_prepared_spec; false: corrupt JSON
		gitDown   bool
	}{
		"corrupt JSON, git host valid":       {corruptDB: false, gitDown: false},
		"corrupt JSON, git host unreachable": {corruptDB: false, gitDown: true},
		"DB error, git host valid":           {corruptDB: true, gitDown: false},
		"DB error, git host unreachable":     {corruptDB: true, gitDown: true},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.spec(vOld, oldSpec)
			h.spec(vNew, newSpec)
			h.ship(resolverApp, vOld)
			previous := h.deployments(resolverApp)[0]
			if tc.corruptDB {
				if _, err := h.pool.Exec(h.ctx, "ALTER TABLE pd_prepared_spec RENAME TO pd_prepared_spec_broken"); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					_, _ = h.pool.Exec(h.ctx, "ALTER TABLE pd_prepared_spec_broken RENAME TO pd_prepared_spec")
				})
			} else {
				if _, err := h.pool.Exec(h.ctx, `UPDATE pd_prepared_spec SET spec = '"corrupt"'::jsonb WHERE deployment_id = $1`, previous.ID); err != nil {
					t.Fatal(err)
				}
			}
			hitsBefore := h.git.hitCount(vOld, specPath)
			if tc.gitDown {
				h.git.answer(vOld, specPath, 500, "down")
			}

			// Call planResolverRestore directly when the table is renamed (so shipping vNew does not fail trying to INSERT into pd_prepared_spec).
			if tc.corruptDB {
				plan := h.e.planResolverRestore(h.ctx, h.env, resolverApp, "other-dep", nil)
				if got := h.git.hitCount(vOld, specPath); got != hitsBefore+1 {
					t.Fatalf("expected 1 git host call for %s, got %d", vOld, got-hitsBefore)
				}
				if tc.gitDown {
					if plan.declared != nil || plan.unreadable == "" {
						t.Fatalf("expected unreadable plan when DB and git host fail, got %+v", plan)
					}
				} else {
					if plan.declared == nil || plan.declared.Memory != "256m" {
						t.Fatalf("expected fallback to git host spec, got %+v", plan)
					}
				}
				return
			}

			h.docker.ResetCalls()
			h.neverHealthy(vNew)
			h.ship(resolverApp, vNew)
			if got := h.git.hitCount(vOld, specPath); got != hitsBefore+1 {
				t.Fatalf("expected 1 git host call for %s, got %d", vOld, got-hitsBefore)
			}
			rows := h.deployments(resolverApp)
			if rows[0].Status != "FAILED" || rows[1].Status != "ACTIVE" {
				t.Fatalf("rows %+v", rows)
			}
			if tc.gitDown {
				mustContain(t, deref(rows[0].Detail), "was recreated from swarm's copy of it")
			} else {
				mustContain(t, deref(rows[0].Detail), previous.ID+" ("+vOld+") was recreated]")
				applied := h.applied(resolverSvc)
				if len(applied) != 2 || argAfter(applied[1], "--limit-memory") != "256m" {
					t.Fatalf("restored %v", applied)
				}
			}
		})
	}
}

func TestRestoreMissingResolverReadsStoredSpecWhenGitHostIsDown(t *testing.T) {
	h := newHarness(t)
	h.runsAs(selfSvc)
	h.spec(vOld, "routes: /dns\nmemory: 256m\nhealth_path: /dns/q/health/live\nreplicas: 2\n")
	h.ship(resolverApp, vOld)
	previous := h.deployments(resolverApp)[0]

	row := h.seedDeployment(depSeed{app: resolverApp, status: "STARTING", version: vNew, container: resolverSvc})
	h.docker.Mu.Lock()
	delete(h.docker.Services, resolverSvc)
	h.docker.Mu.Unlock()
	h.nodes.Set(func() {
		delete(h.nodes.Services, h.driver.HomeOf(resolverSvc).ID)
	})

	hitsBefore := h.git.hitCount(vOld, specPath)
	h.git.answer(vOld, specPath, 500, "down")
	h.docker.ResetCalls()
	h.e.SweepInFlight(h.ctx)

	if got := h.git.hitCount(vOld, specPath); got != hitsBefore {
		t.Fatalf("git host was called %d extra times for %s", got-hitsBefore, vOld)
	}
	got := h.deployment(row.ID)
	if got.Status != "FAILED" {
		t.Fatalf("%s: %s", got.Status, deref(got.Detail))
	}
	mustContain(t, deref(got.Detail), previous.ID+" ("+vOld+") was recreated]")
	svc := h.docker.Service(resolverSvc)
	if svc == nil || svc.DeploymentID != previous.ID || !strings.HasSuffix(svc.Image, ":"+vOld) {
		t.Fatalf("restored service %+v", svc)
	}
	applied := h.applied(resolverSvc)
	if len(applied) != 1 || argAfter(applied[0], "--limit-memory") != "256m" {
		t.Fatalf("applied %v", applied)
	}
	mustContain(t, argAfter(applied[0], "--health-cmd"), "/dns/q/health/live")
}
