package deploy

// qits-5002: the endpoints a release declares in .config/qits/endpoints.yml.

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicclaims"
)

const endpointsPath = ".config/qits/endpoints.yml"

// ships announces app@version of project. entries are the lines of endpoints.yml, "" for no file.
func (h *harness) ships(app, version, project, deployment, entries string) {
	h.t.Helper()
	h.spec(version, "routes: /"+app+"\n"+deployment)
	if entries == "" {
		h.git.forget(version, endpointsPath)
	} else {
		h.git.file(version, endpointsPath, "version: 1\nendpoints:\n"+entries, "sha-"+version)
	}
	h.announce(rel{app: app, version: version, project: project})
}

func (h *harness) listed() endpoints.List {
	h.t.Helper()
	list, err := h.e.Endpoints.List(h.ctx)
	if err != nil {
		h.t.Fatal(err)
	}
	return list
}

// has is "application target" of every endpoint that is deployed and not refused.
func (h *harness) has() string {
	var out []string
	for _, e := range h.listed().Endpoints {
		if e.Deployed && e.Refused == nil {
			out = append(out, e.ApplicationName+" "+e.Target)
		}
	}
	slices.Sort(out)
	return strings.Join(out, ", ")
}

func (h *harness) wantHas(want string) {
	h.t.Helper()
	if got := h.has(); got != want {
		h.t.Fatalf("has %q, want %q; %+v", got, want, h.listed())
	}
}

// wantActive wants app live with inDetail reported, or nothing.
func (h *harness) wantActive(app, inDetail string) {
	h.t.Helper()
	d := h.deployments(app)[0]
	if d.Status != "ACTIVE" || inDetail == "" && d.Detail != nil || !strings.Contains(deref(d.Detail), inDetail) {
		h.t.Fatalf("%s: %s %q, want ACTIVE with %q", app, d.Status, deref(d.Detail), inDetail)
	}
}

const joinPath = "  - https: /join\n"

func TestThePathsOfTwoProjectsDoNotClash(t *testing.T) {
	h := newHarness(t)
	h.seedProject("proj-2", "proj-2", false)
	h.ships("one", "1.0.0", "proj-1", "", joinPath)
	h.ships("two", "1.0.1", "proj-2", "", joinPath)
	h.wantActive("one", "")
	h.wantActive("two", "")
	h.wantHas("one /join, two /join")
	for _, e := range h.listed().Endpoints {
		if want := map[string]string{"one": "proj-1", "two": "proj-2"}[e.ApplicationName]; e.ProjectSlug != want || e.EnvironmentName != "dev" {
			t.Fatalf("%+v", e)
		}
	}
}

func TestAPathWithinOneProjectStaysWithTheServiceThatHasIt(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", joinPath)
	h.ships("a-two", "1.0.1", "proj-1", "", "  - https: /join/x\n  - https: /other\n")
	h.wantActive("a-two", "/join/x overlaps /join, which one of the same project proj-1 already has")
	h.wantHas("a-two /other, one /join")

	// Every further release of either changes nothing.
	h.ships("one", "1.0.2", "proj-1", "", joinPath+"    cookies: [state]\n")
	h.ships("a-two", "1.0.3", "proj-1", "", "  - https: /join/x\n  - https: /other\n")
	h.wantHas("a-two /other, one /join")

	// It moves once it is free.
	h.ships("one", "1.0.4", "proj-1", "", "")
	h.wantHas("a-two /join/x, a-two /other")
	h.ships("one", "1.0.5", "proj-1", "", joinPath)
	h.wantActive("one", "a-two of the same project proj-1 already has")
	h.wantHas("a-two /join/x, a-two /other")
}

func TestAServiceMayNarrowAPathThatAnotherWaitsFor(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", joinPath)
	h.ships("two", "1.0.1", "proj-1", "", joinPath)
	h.ships("one", "1.0.2", "proj-1", "", "  - https: /join/x\n")
	h.wantHas("one /join/x")
}

func TestAFreedPathDoesNotReplaceWhatWasGrantedMeanwhile(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", "  - https: /x/y\n")
	h.ships("two", "1.0.1", "proj-1", "", "  - https: /x\n")
	h.ships("three", "1.0.2", "proj-1", "", "  - https: /x/z\n")
	h.wantHas("one /x/y, three /x/z")
	h.ships("one", "1.0.3", "proj-1", "", "")
	h.wantHas("three /x/z")
}

func TestAPortHasOneServiceInAllProjects(t *testing.T) {
	const port, publishes = "  - port: 27812/udp\n", "update_order: stop-first\npublishes: 27812:51820/udp\n"
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", publishes, port)
	h.ships("two", "1.0.1", "qits", publishes, port)
	if d := h.deployments("two")[0]; d.Status != "FAILED" || h.docker.Service("dev-two") != nil ||
		!strings.Contains(deref(d.Detail), "a port that another service has: 27812/udp is already published by one of the project proj-1 in dev, and a port has one service; nothing was changed") {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
	h.wantHas("one 27812/udp")
	h.ships("three", "1.0.2", "qits", "update_order: stop-first\npublishes: 27812:1/tcp\n", "  - port: 27812/tcp\n") // another protocol
	h.wantHas("one 27812/udp, three 27812/tcp")
	h.ships("one", "1.0.3", "proj-1", publishes, port)
	h.wantHas("one 27812/udp, three 27812/tcp")
}

func TestAPortAServicePublishesWithoutDeclaringItIsTaken(t *testing.T) {
	h := newHarness(t)
	h.ships("gateway", "1.0.0", "qits", "update_order: stop-first\npublishes: 47812:47812/udp\n", "")
	h.ships("two", "1.0.1", "proj-1", "update_order: stop-first\npublishes: 47812:1/udp\n", "  - port: 47812/udp\n")
	d := h.deployments("two")[0]
	const reason = "47812/udp is already published by gateway of the project qits in dev, and a port has one service"
	if d.Status != "FAILED" || !strings.Contains(deref(d.Detail), reason) || h.docker.Service("dev-two") != nil {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
	h.e.Endpoints.Reconcile(h.ctx)
	h.wantHas("gateway 47812/udp")
	list := h.listed().Endpoints
	if two := list[slices.IndexFunc(list, func(e endpoints.Shown) bool { return e.ApplicationName == "two" })]; two.Deployed || two.Refused == nil {
		t.Fatalf("%+v", two)
	}
	// The service that publishes it can declare it, which is no other endpoint.
	h.ships("gateway", "1.0.2", "qits", "update_order: stop-first\npublishes: 47812:47812/udp\n", "  - port: 47812/udp\n")
	h.wantHas("gateway 47812/udp")
}

func TestAPortThatIsNotPublishedIsRefusedAlone(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", "update_order: stop-first\npublishes: 27812:1/tcp\n", "  - port: 27812/udp\n"+joinPath)
	h.wantActive("one", "27812/udp matches no `publishes:` entry of the same release's deployments.yml: it publishes 27812/tcp")
	h.wantHas("one /join, one 27812/tcp") // the published port is an endpoint without the file saying so
}

func TestAnInvalidFileIsReportedAndDeploysAllTheSame(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", "  - https: join\n")
	h.wantActive("one", "[endpoints refused: .config/qits/endpoints.yml of one@1.0.0: invalid public prefix")
	files := h.listed().Refused
	if len(files) != 1 || files[0].ApplicationName != "one" || files[0].Version != "1.0.0" || !strings.Contains(files[0].Reason, "invalid public prefix") {
		t.Fatalf("%+v", files)
	}
	h.wantHas("")
	h.ships("one", "1.0.1", "proj-1", "", joinPath)
	h.wantActive("one", "")
	h.wantHas("one /join")
	if files := h.listed().Refused; len(files) != 0 {
		t.Fatalf("%+v", files)
	}
}

func TestAVersionIsNotPartOfAnEndpoint(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", joinPath)
	first := h.listed().Endpoints
	h.ships("one", "1.0.1", "proj-1", "", joinPath)
	if second := h.listed().Endpoints; len(first) != 1 || len(second) != 1 || first[0].ID != second[0].ID || !first[0].DeclaredAt.Equal(*second[0].DeclaredAt) {
		t.Fatalf("%+v, then %+v", first, second)
	}
	h.ships("one", "1.0.2", "proj-1", "", joinPath+"    cookies: [state]\n")
	if third := h.listed().Endpoints; len(third) != 1 || third[0].ID == first[0].ID {
		t.Fatalf("other cookies are another endpoint: %+v", third)
	}
}

// qits-5479: a release that changes only `on_demand` keeps the endpoint, also when its file cannot be read
// afterwards, and a rollback brings the old one back.
func TestOnDemandFollowsTheDeployedRelease(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", joinPath)
	id := h.listed().Endpoints[0].ID
	wants := func(onDemand bool) {
		t.Helper()
		h.wantHas("one /join")
		if list := h.listed().Endpoints; len(list) != 1 || list[0].ID != id || list[0].OnDemand != onDemand {
			t.Fatalf("%+v, want %s on demand %v", list, id, onDemand)
		}
	}
	wants(false)
	h.ships("one", "1.0.1", "proj-1", "", joinPath+"    on_demand: true\n")
	h.wantActive("one", "")
	wants(true)
	h.spec("1.0.2", "routes: /one\n")
	h.git.atCommit("sha-1.0.2", endpointsPath, 503, "")
	h.announce(rel{app: "one", version: "1.0.2", project: "proj-1"})
	wants(true)
	if _, err := h.e.Rollback(h.ctx, h.env.ID+":one", &RollbackRequest{Version: "1.0.0", Reason: "test"}, "somebody"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	h.e.Endpoints.Reconcile(h.ctx)
	wants(false)
}

func TestAFailedReleaseTakesNothingAndLosesNothing(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", joinPath)
	h.docker.Outcome = func(string) (string, string) { return "rollback_completed", "unhealthy" }
	h.ships("one", "1.0.1", "proj-1", "", "  - https: /new\n")
	h.wantHas("one /join")
	h.docker.Outcome = nil
	h.ships("two", "1.0.2", "proj-1", "", "  - https: /new\n") // declared by one, but never deployed
	h.wantHas("one /join, two /new")
}

func TestAFileThatCannotBeReadKeepsWhatIsKnownAndIsReadAgain(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", joinPath)
	h.spec("1.0.1", "routes: /one\n")
	h.git.atCommit("sha-1.0.1", endpointsPath, 503, "")
	h.announce(rel{app: "one", version: "1.0.1", project: "proj-1"})
	h.wantActive("one", "could not be read")
	h.wantHas("one /join")
	h.git.file("1.0.1", endpointsPath, "version: 1\nendpoints:\n  - https: /new\n", "sha-1.0.1")
	h.e.Endpoints.Reconcile(h.ctx)
	h.wantHas("one /new")
	if files := h.listed().Refused; len(files) != 0 {
		t.Fatalf("%+v", files)
	}
}

func TestTheEndpointsOfARetiredServiceAreFree(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", joinPath)
	h.ships("two", "1.0.1", "proj-1", "", joinPath)
	if _, err := h.e.Retire(h.ctx, h.env.ID+":one", nil, "somebody"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	h.e.Endpoints.Reconcile(h.ctx)
	h.wantHas("two /join")
	if list := h.listed().Endpoints; len(list) != 1 {
		t.Fatalf("%+v", list)
	}
}

func TestARenamedServiceKeepsItsEndpoints(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", joinPath)
	h.ships("two", "1.0.1", "proj-1", "", joinPath)
	h.spec("1.0.2", "application: successor\nrenamed_from: one\nroutes: /one\n")
	h.git.file("1.0.2", endpointsPath, "version: 1\nendpoints:\n"+joinPath, "sha-1.0.2")
	h.announce(rel{app: "one", version: "1.0.2", project: "proj-1"})
	h.wantActive("successor", "")
	h.wantHas("successor /join")
}

func TestARollbackAndARedeployDeclareWhatTheirVersionDoes(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", joinPath)
	h.ships("one", "1.0.1", "proj-1", "", "  - https: /new\n")
	if _, err := h.e.Rollback(h.ctx, h.env.ID+":one", &RollbackRequest{Version: "1.0.0", Reason: "test"}, "somebody"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	h.wantHas("one /join")
	// Deployed before the deployer knew the file: the next redeploy reads it.
	if _, err := h.pool.Exec(h.ctx, "DELETE FROM pd_endpoint"); err != nil {
		t.Fatal(err)
	}
	if _, err := h.pool.Exec(h.ctx, "DELETE FROM pd_endpoint_declaration"); err != nil {
		t.Fatal(err)
	}
	h.e.Endpoints.Reconcile(h.ctx)
	h.wantHas("")
	if _, err := h.e.Redeploy(h.ctx, h.env.ID+":one"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	h.wantHas("one /join")
}

// withoutIDs is every docker call that changes a service, with the deployment ids blanked.
func (h *harness) withoutIDs(app string) string {
	h.t.Helper()
	raw, _ := json.Marshal(h.applied("dev-" + app))
	out := string(raw)
	for _, d := range h.deployments(app) {
		out = strings.ReplaceAll(out, d.ID, "ID")
	}
	return strings.ReplaceAll(out, h.env.ID, "ENV")
}

func TestTheFileChangesNothingOfTheDeployedService(t *testing.T) {
	var got []string
	h := newHarness(t)
	for _, entries := range []string{"", joinPath + "  - port: 27812/udp\n"} {
		h.ships("one", "1.0.0", "proj-1", "update_order: stop-first\npublishes: 27812:1/udp\n", entries)
		h.wantActive("one", "")
		got = append(got, h.withoutIDs("one"))
		if entries == "" {
			// The same first deployment again, in the same environment.
			if _, err := h.pool.Exec(h.ctx, "TRUNCATE pd_deployment, pd_deployment_request, pd_auto_resolve, pd_deployment_access"); err != nil {
				t.Fatal(err)
			}
			if err := h.driver.RemoveService(h.ctx, "dev-one"); err != nil {
				t.Fatal(err)
			}
			h.docker.ResetCalls()
		}
	}
	h.wantHas("one /join, one 27812/udp")
	if got[0] != got[1] || got[0] == "null" {
		t.Fatalf("%s\n%s", got[0], got[1])
	}
}

// The table of public.yml, as qits-public is handed it and as GET /public-claims answers it.
func TestTheTableHandedToQitsPublicIsUnchanged(t *testing.T) {
	h := newHarness(t)
	h.certificates()
	h.git.file("1.0.0", ".config/qits/public.yml", "version: 1\nclaims:\n  - prefix: /shop\n    cookies: [cart]\n", "sha-1.0.0")
	h.ships("shop", "1.0.0", "qits", "", "")
	table := func() string {
		tbl, err := h.e.PublicClaims.Current(h.ctx)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := json.Marshal(tbl)
		return string(raw)
	}
	// handed is what a deployment of qits-public gives it: the table and its digest.
	handed := func(version string) string {
		h.spec(version, "exposure: isolated\ntls: wildcard\npublic_name: true\nhost: public\n")
		h.announce(rel{app: "qits-public", version: version})
		all := h.applied("dev-qits-public")
		if len(all) == 0 {
			t.Fatalf("%+v", deref(h.deployments("qits-public")[0].Detail))
		}
		var out []string
		for _, arg := range all[len(all)-1] {
			if strings.HasPrefix(arg, domain.EnvPublicClaimTable+"=") || strings.HasPrefix(arg, domain.LabelPublicClaims+"=") {
				out = append(out, arg)
			}
		}
		if len(out) != 2 {
			t.Fatalf("handed %v", out)
		}
		return strings.Join(out, "\n")
	}
	beforeTable, before := table(), handed("1.0.1")
	mustContain(t, before, `"prefix":"/shop"`)

	// The same path in endpoints.yml, of this project and another, a new one, and an invalid file.
	h.ships("other", "1.0.2", "proj-1", "", "  - https: /shop\n    cookies: [cart]\n")
	h.ships("third", "1.0.3", "qits", "", "  - https: /shop/x\n  - https: /new\n")
	h.ships("fourth", "1.0.4", "qits", "", "  - nothing: 1\n")
	if got := table(); got != beforeTable {
		t.Fatalf("the table was\n%s\nand is\n%s", beforeTable, got)
	}
	if got := handed("1.0.5"); got != before {
		t.Fatalf("qits-public was handed\n%s\nand is now\n%s", before, got)
	}

	// A service with both files has the claims of its public.yml alone.
	tbl, err := h.e.PublicClaims.Current(h.ctx)
	if err != nil {
		t.Fatal(err)
	}
	h.git.file("1.0.6", ".config/qits/public.yml", "version: 1\nclaims:\n  - prefix: /shop\n    cookies: [cart]\n", "sha-1.0.6")
	h.ships("shop", "1.0.6", "qits", "", joinPath)
	both, err := h.e.PublicClaims.Current(h.ctx)
	if err != nil || len(both.Claims) != 1 || publicclaims.Digest(both) != publicclaims.Digest(tbl) {
		t.Fatalf("%+v, %v", both, err)
	}
	h.wantHas("other /shop, shop /join, third /new, third /shop/x")
}
