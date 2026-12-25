package deploy

// qits-5120: what a deployed release declares is public, unless a person has refused it.

import (
	"os"
	"slices"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
)

const (
	portEntry = "  - port: 27812/udp\n"
	opens     = "publishes: 27812:51820/udp\n"
)

func (h *harness) endpoint(app, target string) endpoints.Shown {
	h.t.Helper()
	list := h.listed().Endpoints
	i := slices.IndexFunc(list, func(e endpoints.Shown) bool { return e.ApplicationName == app && e.Target == target })
	if i < 0 {
		h.t.Fatalf("%s has no endpoint %s: %+v", app, target, list)
	}
	return list[i]
}

func (h *harness) wantState(app, target string, state apigen.DeclaredEndpointState) {
	h.t.Helper()
	if e := h.endpoint(app, target); e.State != state {
		h.t.Fatalf("%s %s is %s, want %s", app, target, e.State, state)
	}
}

// answer is a person's answer to an endpoint, as its route gives it, and what the worker makes of it.
func (h *harness) answer(app, target string, approve bool) {
	h.t.Helper()
	if _, err := h.e.Endpoints.Decide(h.ctx, h.endpoint(app, target).ID, approve, "alice"); err != nil {
		h.t.Fatal(err)
	}
	h.e.Enqueue(h.e.SettleAnswer)
	h.drain()
}

func (h *harness) exposable() string {
	h.t.Helper()
	list, err := h.e.Endpoints.Served(h.ctx)
	if err != nil {
		h.t.Fatal(err)
	}
	var out []string
	for _, e := range list {
		out = append(out, e.ApplicationName+" "+e.Target)
	}
	return strings.Join(out, ", ")
}

// opened is how often a service was created or updated with a published port.
func (h *harness) opened(port string) int {
	n := 0
	for _, verb := range []string{"create", "update"} {
		for _, c := range h.docker.CallsLike("service", verb) {
			if strings.Contains(strings.Join(c, " "), "published="+port+",") {
				n++
			}
		}
	}
	return n
}

func TestARefusedPathIsFreeForOthers(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", joinPath)
	h.ships("two", "1.0.1", "proj-1", "", joinPath)
	h.wantHas("one /join")
	if got := h.exposable(); got != "one /join" {
		t.Fatalf("served: %s", got)
	}
	h.answer("one", "/join", false)
	h.wantState("one", "/join", apigen.DeclaredEndpointStateRefused)
	h.wantHas("two /join")
	if got := h.exposable(); got != "two /join" {
		t.Fatalf("served: %s", got)
	}
	// A change of mind does not take it back.
	h.answer("one", "/join", true)
	h.wantHas("two /join")
	// A refusal holds for the next version as well.
	h.answer("one", "/join", false)
	h.ships("one", "1.0.2", "proj-1", "", joinPath)
	h.wantActive("one", "/join was refused by alice")
	h.wantState("one", "/join", apigen.DeclaredEndpointStateRefused)
	h.wantHas("two /join")
	// A path that was approved can be refused later.
	h.answer("two", "/join", false)
	if got := h.exposable() + h.has(); got != "" {
		t.Fatalf("served: %s", got)
	}
}

func TestAFileThatSaysNothingClosesNothing(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", opens, joinPath+portEntry)
	kept := func(what string) {
		t.Helper()
		h.e.Endpoints.Reconcile(h.ctx)
		h.wantHas("one /join, one 27812/udp")
		h.wantState("one", "27812/udp", apigen.DeclaredEndpointStateAllowed)
		if got := h.exposable(); got != "one /join" {
			t.Fatalf("%s: served %q", what, got)
		}
		if files := h.listed().Refused; len(files) != 1 {
			t.Fatalf("%s is not reported: %+v", what, files)
		}
	}
	h.ships("one", "1.0.1", "proj-1", opens, "  - nothing: 1\n")
	h.wantActive("one", "[endpoints refused: ")
	kept("an invalid file")

	h.spec("1.0.2", "routes: /one\n"+opens)
	for _, status := range []int{503, 403} {
		h.git.answer("1.0.2", endpointsPath, status, "")
		h.announce(rel{app: "one", version: "1.0.2", project: "proj-1"})
		h.wantActive("one", "could not be read")
		kept("a file that cannot be read")
	}

	h.ships("one", "1.0.3", "proj-1", opens, "") // a valid release that no longer names the path
	h.wantHas("one 27812/udp")
	h.ships("one", "1.0.4", "proj-1", opens, joinPath)
	h.wantHas("one /join, one 27812/udp")

	if _, err := h.e.Retire(h.ctx, h.env.ID+":one", "somebody"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	h.e.Endpoints.Reconcile(h.ctx)
	if list := h.listed().Endpoints; len(list) != 0 {
		t.Fatalf("%+v", list)
	}
}

// The two services that published a port before, with the deployments.yml they have today.
func TestTheGatewayAndQitsPublicKeepDeploying(t *testing.T) {
	for app, port := range map[string]string{"qits-gateway": "47812/udp", "qits-public": "443/tcp"} {
		t.Run(app, func(t *testing.T) {
			raw, err := os.ReadFile("testdata/" + app + ".deployments.yml")
			if err != nil {
				t.Fatal(err)
			}
			h := newRenameHarness(t) // it has an idp; nothing is stored, as on a new platform
			h.certificates()
			deploys := func(version string) {
				t.Helper()
				h.spec(version, string(raw))
				h.announce(rel{app: app + "-service", version: version})
				d := h.deployments(app)
				if len(d) == 0 || d[0].Status != "ACTIVE" || deref(d[0].Version) != version || d[0].Detail != nil {
					t.Fatalf("%s@%s is not deployed: %+v %+v", app, version, d, h.requests(app))
				}
				if e := h.endpoint(app, port); e.State != apigen.DeclaredEndpointStateAllowed || !e.Deployed {
					t.Fatalf("%+v", e)
				}
			}
			deploys("1.0.0")
			if _, err := h.pool.Exec(h.ctx, "DELETE FROM pd_endpoint"); err != nil { // as an older deployer would
				t.Fatal(err)
			}
			h.e.Endpoints.Reconcile(h.ctx)
			deploys("1.0.1")
			if _, err := h.e.Redeploy(h.ctx, h.env.ID+":"+app); err != nil {
				t.Fatal(err)
			}
			h.drain()
			if d := h.deployments(app)[0]; d.Status != "ACTIVE" {
				t.Fatalf("%s %s", d.Status, deref(d.Detail))
			}
		})
	}
}

func TestAnUnknownRefusalOpensNothing(t *testing.T) {
	h := newHarness(t)
	if _, err := h.pool.Exec(h.ctx, "ALTER TABLE pd_endpoint_decision RENAME TO gone"); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = h.pool.Exec(h.ctx, "ALTER TABLE gone RENAME TO pd_endpoint_decision") }()
	h.ships("one", "1.0.0", "proj-1", opens, "")
	if d := h.deployments("one"); len(d) != 1 || d[0].Status != "FAILED" || !strings.Contains(deref(d[0].Detail), "could not be read") || h.opened("27812") != 0 {
		t.Fatalf("%+v", d)
	}
	h.ships("two", "1.0.1", "proj-1", "", joinPath) // publishes nothing, so nothing stops it
	h.wantActive("two", "")
}

func TestADeclaredPathAndPortAreOpenWithTheirDeployment(t *testing.T) {
	for name, entries := range map[string]string{"declared": portEntry, "left out of the file": joinPath, "without the file": ""} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.ships("one", "1.0.0", "proj-1", "", "")
			h.ships("one", "1.0.1", "proj-1", opens, entries)
			if d := h.deployments("one"); len(d) != 2 || d[0].Status != "ACTIVE" || d[0].Detail != nil {
				t.Fatalf("%+v", d)
			}
			for _, r := range h.requests("one") {
				if r.QualityGate != "MET" || r.DeployHold {
					t.Fatalf("%+v", r)
				}
			}
			h.wantPorts("dev-one", tunnelPort)
			if e := h.endpoint("one", "27812/udp"); e.State != apigen.DeclaredEndpointStateAllowed || e.DecidedBy != nil || e.Refused != nil || !*e.Open {
				t.Fatalf("%+v", e)
			}
			if entries == joinPath && h.exposable() != "one /join" {
				t.Fatalf("served %q", h.exposable())
			}
			// Another path, port and cookies need no answer either.
			h.ships("one", "1.0.2", "proj-1", "publishes: 27812:51820/udp, 27813:1/tcp\n", joinPath+"    cookies: [state]\n  - https: /new\n")
			h.wantActive("one", "")
			h.wantHas("one /join, one /new, one 27812/udp, one 27813/tcp")
			if got := h.exposable(); got != "one /join, one /new" {
				t.Fatalf("served %q", got)
			}
		})
	}
}

// What only a release request, a held or a failed release names is not open.
func TestWhatNoDeployedReleaseDeclaresIsNotOpen(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", opens)
	h.git.file("1.0.0", endpointsPath, "version: 1\nendpoints:\n"+joinPath, "")
	h.announce(rel{app: "held", version: "1.0.0", project: "proj-1", hold: true})
	h.ships("one", "1.0.1", "proj-1", "", "")
	h.wantHas("")
	h.docker.Outcome = func(string) (string, string) { return "rollback_completed", "unhealthy" }
	h.ships("one", "1.0.2", "proj-1", opens, joinPath)
	h.docker.Outcome = nil
	h.e.Endpoints.Reconcile(h.ctx)
	if h.has() != "" || h.exposable() != "" || h.docker.Service("dev-held") != nil {
		t.Fatalf("%q %q", h.has(), h.exposable())
	}
	h.wantPorts("dev-one")
}

// A held release is started by anybody who may, whatever it publishes, and then opens its port.
func TestAHeldReleaseWithAPortIsStartedByAnAgent(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", opens)
	h.announce(rel{app: "one", version: "1.0.0", hold: true, qid: sp("qits-rr-1")})
	r := h.requests("one")[0]
	if deref(r.GateDetail) != "held for manual deployment on qits-rr-1" || !r.DeployHold || len(h.deployments("one")) != 0 {
		t.Fatalf("%+v", r)
	}
	if _, err := h.e.ApproveRequest(h.ctx, r.ID, "an agent"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	h.wantPorts("dev-one", tunnelPort)
}

func TestARefusalOutlivesTheReleasesThatDoNotDeclareIt(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", opens, joinPath)
	h.answer("one", "27812/udp", false)
	h.answer("one", "/join", false)
	refused := func(what string) {
		t.Helper()
		h.e.Endpoints.Reconcile(h.ctx)
		h.wantState("one", "/join", apigen.DeclaredEndpointStateRefused)
		h.wantState("one", "27812/udp", apigen.DeclaredEndpointStateRefused)
		if got := h.exposable(); got != "" {
			t.Fatalf("%s: served %q", what, got)
		}
		if svc := h.docker.Service("dev-one"); svc != nil && len(svc.Ports) != 0 {
			t.Fatalf("%s: open %v", what, svc.Ports)
		}
	}
	refused("now")
	h.ships("one", "1.0.1", "proj-1", "", "")
	refused("a release without them")
	if e := h.endpoint("one", "/join"); e.Deployed {
		t.Fatalf("%+v", e)
	}
	h.ships("one", "1.0.2", "proj-1", "", joinPath)
	h.wantActive("one", "/join was refused by alice")
	refused("declared again")
	h.ships("one", "1.0.3", "proj-1", "", joinPath+"    cookies: [state]\n")
	refused("with other cookies")
	h.ships("one", "1.0.4", "proj-1", opens, "")
	if d := h.deployments("one")[0]; d.Status != "FAILED" || !strings.Contains(deref(d.Detail), "a port that a person refused: 27812/udp was refused by alice") {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
	refused("the port again")
	if _, err := h.e.Retire(h.ctx, h.env.ID+":one", "somebody"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	refused("retired")
	h.ships("one", "1.0.5", "proj-1", "", joinPath)
	refused("deployed after its retirement")

	// The way back.
	h.answer("one", "/join", true)
	if got := h.exposable(); got != "one /join" {
		t.Fatalf("served %q", got)
	}
	h.answer("one", "27812/udp", true)
	h.ships("one", "1.0.6", "proj-1", opens, joinPath+"    cookies: [state]\n")
	h.wantPorts("dev-one", tunnelPort)
	if got := h.exposable(); got != "one /join" {
		t.Fatalf("served %q", got)
	}
}

func TestARefusalOutlivesARename(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", opens, joinPath)
	h.answer("one", "27812/udp", false)
	h.answer("one", "/join", false)
	h.spec("1.0.1", "application: successor\nrenamed_from: one\nroutes: /one\n")
	h.announce(rel{app: "one", version: "1.0.1", project: "proj-1"})
	h.wantActive("successor", "")
	h.wantState("successor", "/join", apigen.DeclaredEndpointStateRefused)
	h.spec("1.0.2", "application: successor\nrenamed_from: one\nroutes: /one\n"+opens)
	h.git.file("1.0.2", endpointsPath, "version: 1\nendpoints:\n"+joinPath+"    cookies: [state]\n", "")
	h.announce(rel{app: "one", version: "1.0.2", project: "proj-1"})
	if d := h.deployments("successor")[0]; d.Status != "FAILED" || h.exposable() != "" || len(h.docker.Service("dev-successor").Ports) != 0 {
		t.Fatalf("%s %s, served %q", d.Status, deref(d.Detail), h.exposable())
	}
	h.answer("successor", "27812/udp", true)
	h.announce(rel{app: "one", version: "1.0.2", project: "proj-1"})
	h.wantPorts("dev-successor", tunnelPort)
	h.wantState("successor", "27812/udp", apigen.DeclaredEndpointStateAllowed)
}

// The rows that V0012 makes of what waited for a port are deployed by the start of the deployer.
func TestWhatWaitedForAPortIsDeployedByTheUpgrade(t *testing.T) {
	h := newHarness(t)
	h.ships("back", "1.0.0", "proj-1", opens, "")
	h.ships("back", "1.0.1", "proj-1", "", "")
	h.spec("2.0.0", "publishes: 27813:1/tcp\n")
	release := h.seedDeployment(depSeed{app: "one", status: "QUEUED", version: "2.0.0"})
	h.seedRequest(reqSeed{app: "one", version: "2.0.0", repo: "repo-one", settled: true, depID: release.ID})
	rollback := h.seedDeployment(depSeed{app: "back", status: "QUEUED", version: "1.0.0"})
	h.e.SweepInFlight(h.ctx)
	h.drain()
	for _, id := range []string{release.ID, rollback.ID} {
		if d := h.deployment(id); d.Status != "ACTIVE" {
			t.Fatalf("%s %s %s", d.ApplicationName, d.Status, deref(d.Detail))
		}
	}
	h.wantPorts("dev-one", "27813:1/tcp/host")
	h.wantPorts("dev-back", tunnelPort)
}
