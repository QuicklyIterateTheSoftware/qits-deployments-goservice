package deploy

// qits-5006: the public ingress, its table, its certificate and its names.

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicingress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

const ingressFile = "application: public-ingress\npublic_ingress: true\nexposure: isolated\ntls: own\ncertificate_reload: restart\n" +
	"publishes: 8443:8443\npublish_mode: host\nhealth_path: /q/health/ready\nupdate_order: stop-first\ncap_add: NET_ADMIN\n"

const (
	ingressApp     = "public-ingress"
	ingressService = "dev-public-ingress"
	joinTable      = `{"version":1,"hosts":[{"host":"proj-1.public.wohlben.eu","project":"proj-1","endpoints":[` +
		`{"path":"/join","principal":"application:one","application":"one","environment":"dev","cookies":["state"]}]}]}`
	emptyTable = `{"version":1,"hosts":[]}`
)

func newIngressHarness(t *testing.T) *harness {
	h := newHarness(t)
	h.certificates()
	t.Setenv(domain.EnvTrustAnchors, "ANCHORS")
	h.seedProject("public-id", "public", false)
	h.e.PublicIngress = &publicingress.Service{
		Pool: h.pool, Served: h.e.Endpoints.Served, Projects: h.e.ProjectDirectory, Domain: "wohlben.eu",
		Driver: h.driver, TrustAnchors: func() string { return "ANCHORS" }, QueueRedeploy: h.e.QueueRedeployLive, Log: discardLog,
	}
	h.e.Endpoints.Handed, h.e.Endpoints.CheckTable = h.e.PublicIngress.HandedPaths, h.e.PublicIngress.CheckServed
	h.e.Endpoints.Domain = "wohlben.eu"
	return h
}

func (h *harness) ingress(version string) {
	h.t.Helper()
	h.spec(version, ingressFile)
	h.announce(rel{app: ingressApp, version: version, project: "public", repoName: "public-ingress-goservice"})
}

// runsIngress deploys the ingress once.
func (h *harness) runsIngress(version string) {
	h.t.Helper()
	h.ingress(version)
	h.ingressIsActive()
}

func (h *harness) ingressIsActive() {
	h.t.Helper()
	if d := h.deployments(ingressApp)[0]; d.Status != "ACTIVE" {
		h.t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
	h.docker.Service(ingressService).Networks = nil
}

// env is a variable of the last command that created or updated svc, "" without it.
func (h *harness) handed(svc, key string) string {
	h.t.Helper()
	all := h.applied(svc)
	if len(all) == 0 {
		h.t.Fatalf("%s was never applied", svc)
	}
	for _, arg := range all[len(all)-1] {
		if v, ok := strings.CutPrefix(arg, key+"="); ok {
			return v
		}
	}
	return ""
}

// hasOldHostCookies makes n of the 31 cookie names that all public hosts may have those of the old one.
func (h *harness) hasOldHostCookies(n int) {
	h.e.Endpoints.OldHostCookies = func(context.Context, string) (int, error) { return n, nil }
}

// closedPath is refused where the old host has 30 cookie names: it would be the 32nd.
const closedPath = "  - https: /closed\n    cookies: [c1, c2]\n"

func TestTheIngressIsHandedItsTableItsCertificateAndTheAnchors(t *testing.T) {
	h := newIngressHarness(t)
	h.hasOldHostCookies(30)
	h.ships("one", "1.0.0", "proj-1", "", joinPath+"    cookies: [state]\n"+closedPath)
	h.wantHas("one /join")
	h.runsIngress("1.0.1")
	if got := h.handed(ingressService, domain.EnvPublicEndpointTable); got != joinTable {
		t.Fatalf("the table is\n%s\nwant\n%s", got, joinTable)
	}
	if got := h.handed(ingressService, domain.EnvTrustAnchors); got != "ANCHORS" {
		t.Fatalf("anchors %q", got)
	}
	argv := strings.Join(h.applied(ingressService)[0], " ")
	mustContain(t, argv, "QITS_TLS_CERT_FILE=/run/secrets/qits-tls.crt")
	mustContain(t, argv, "published=8443,target=8443,protocol=tcp,mode=host")
	mustContain(t, argv, "--health-cmd curl -fsS http://localhost:8080/q/health/ready || exit 1 ")
	if strings.Contains(argv, "--network") || strings.Contains(argv, domain.EnvPublicClaimTable) {
		t.Fatalf("%s", argv)
	}
	calls := h.certSrv.recorded()
	if len(calls) != 1 || calls[0].Method != "PUT" || !strings.HasSuffix(calls[0].Path, "/own-certificates/public-ingress") || calls[0].Body != `{"names":["*.public.wohlben.eu"]}` {
		t.Fatalf("%+v", calls)
	}
}

func TestAnIngressWithoutAnyEndpointIsHandedAnEmptyTable(t *testing.T) {
	h := newIngressHarness(t)
	h.runsIngress("1.0.0")
	if got := h.handed(ingressService, domain.EnvPublicEndpointTable); got != emptyTable {
		t.Fatalf("%s", got)
	}
}

// qits-5261: whom internal/publicedge asks, and what it compares the answer with.
func TestTheRunningIngressIsAskedAtAHostOfItsTable(t *testing.T) {
	h := newIngressHarness(t)
	running := func(host string, deployed bool) {
		t.Helper()
		if got, is, err := h.e.PublicIngress.Running(h.ctx); got != host || is != deployed || err != nil {
			t.Fatalf("%q %v %v", got, is, err)
		}
	}
	running("", false)
	h.runsIngress("1.0.0")
	running("", true)
	h.hasOldHostCookies(30)
	h.ships("one", "1.0.1", "proj-1", "", joinPath+"    cookies: [state]\n"+closedPath)
	h.runsIngress("1.0.2")
	running("proj-1.public.wohlben.eu", true)
	paths, err := h.e.Endpoints.PlatformPaths(h.ctx)
	if err != nil {
		t.Fatal(err)
	}
	served := map[string]bool{}
	for _, p := range paths {
		served[p.Target] = p.IsServed()
	}
	if len(served) != 2 || !served["/join"] || served["/closed"] {
		t.Fatalf("%v", served)
	}
}

func TestAServiceIsToldWhereItRegisters(t *testing.T) {
	h := newIngressHarness(t)
	where := func(app, host, port string) {
		t.Helper()
		if a, b := h.handed("dev-"+app, domain.EnvPublicEndpointHost), h.handed("dev-"+app, domain.EnvPublicEndpointPort); a != host || b != port {
			t.Fatalf("%s: %q %q", app, a, b)
		}
	}
	h.ships("one", "1.0.0", "proj-1", "", joinPath)
	where("one", "proj-1.public.wohlben.eu", "8443")
	h.ships("one", "1.0.1", "proj-1", "", "  - nothing: 1\n") // unknown: it keeps what it has
	where("one", "proj-1.public.wohlben.eu", "8443")
	h.docker.Service("dev-one").Env = []string{domain.EnvPublicEndpointHost + "=proj-1.public.wohlben.eu"}
	h.ships("one", "1.0.2", "proj-1", "", "")
	where("one", "", "")
	all := h.applied("dev-one")
	mustContain(t, strings.Join(all[len(all)-1], " "), "--env-rm "+domain.EnvPublicEndpointHost)
	h.ships("two", "1.0.3", "proj-1", opens, portEntry) // a port is registered nowhere
	where("two", "", "")
}

func TestASettingPutsNothingIntoTheTable(t *testing.T) {
	h := newIngressHarness(t)
	if _, err := h.pool.Exec(h.ctx, `INSERT INTO pd_setting (id, application_name, environment_name, setting_key, value, secret, updated_at) VALUES ('s','public-ingress','dev',$1,'{}',false,now())`, domain.EnvPublicEndpointTable); err != nil {
		t.Fatal(err)
	}
	h.runsIngress("1.0.0")
	if got := h.handed(ingressService, domain.EnvPublicEndpointTable); got != emptyTable {
		t.Fatalf("%s", got)
	}
	if _, err := domain.RequireWritableSettingKey(domain.EnvPublicEndpointTable); err == nil {
		t.Fatal("it can be a setting")
	}
}

func TestOnlyOneServiceCanBeTheIngress(t *testing.T) {
	good := rel{app: ingressApp, version: "1.0.0", project: "public", repoName: "public-ingress-goservice"}
	for name, change := range map[string]func(*rel){
		"another repository":          func(r *rel) { r.repoName = "other-goservice" },
		"another project":             func(r *rel) { r.project = "proj-1" },
		"a repository without a name": func(r *rel) { r.repoName = "" },
		"the platform's own project":  func(r *rel) { r.project = "qits" },
		"another application":         func(r *rel) { r.app = "other" },
	} {
		t.Run(name, func(t *testing.T) {
			h := newIngressHarness(t)
			r := good
			change(&r)
			file := ingressFile
			if r.app == "other" {
				file = strings.Replace(file, "application: public-ingress", "application: other", 1)
			}
			h.spec(r.version, file)
			h.announce(r)
			d := h.deployments(r.app)
			if len(d) != 1 || d[0].Status != "FAILED" || !strings.Contains(deref(d[0].Detail), "public_ingress is for the application public-ingress") {
				t.Fatalf("%+v", d)
			}
			if h.docker.Service("dev-"+r.app) != nil || len(h.certSrv.recorded()) != 0 {
				t.Fatal("something was deployed or ordered")
			}
		})
	}
}

// Whatever let the release in, the deployment itself checks again.
func TestADeploymentChecksTheIngressItself(t *testing.T) {
	h := newIngressHarness(t)
	h.runsIngress("1.0.0")
	if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment_request SET repo_name = 'other'"); err != nil {
		t.Fatal(err)
	}
	if _, err := h.e.Redeploy(h.ctx, h.env.ID+":"+ingressApp); err != nil {
		t.Fatal(err)
	}
	h.drain()
	if d := h.deployments(ingressApp)[0]; d.Status != "FAILED" || !strings.Contains(deref(d.Detail), "public_ingress is for") {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
}

func TestTheIngressWaitsForACertificateThatMayComeLater(t *testing.T) {
	for _, status := range []int{400, 503} {
		h := newIngressHarness(t)
		h.certSrv.handle(jsonReply(status, map[string]any{"error": "not yet"}))
		h.ingress("1.0.0")
		waits := func() {
			t.Helper()
			d := h.deployments(ingressApp)
			if len(d) != 1 || d[0].Status != "QUEUED" || !strings.Contains(deref(d[0].Detail), "waiting for the certificate") || h.docker.Service(ingressService) != nil {
				t.Fatalf("%d: %+v", status, d)
			}
		}
		waits()
		h.e.RetryRedeploys(h.ctx)
		waits()
		h.certificates()
		h.e.RetryRedeploys(h.ctx)
		h.ingressIsActive()
	}
}

func TestTheIngressDoesNotWaitForeverOrForARefusal(t *testing.T) {
	h := newIngressHarness(t)
	h.certSrv.handle(jsonReply(403, map[string]any{"error": "no"}))
	h.ingress("1.0.0")
	if d := h.deployments(ingressApp)[0]; d.Status != "FAILED" || !strings.Contains(deref(d.Detail), "answered 403") {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
	h.certSrv.handle(jsonReply(503, map[string]any{"error": "no"}))
	h.ingress("1.0.1")
	if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment SET created_at = created_at - interval '11 minutes' WHERE status = 'QUEUED'"); err != nil {
		t.Fatal(err)
	}
	h.e.RetryRedeploys(h.ctx)
	if d := h.deployments(ingressApp)[0]; d.Status != "FAILED" || !strings.Contains(deref(d.Detail), "answered 503") {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
	if h.docker.Service(ingressService) != nil {
		t.Fatal("it runs without its certificate")
	}
}

// A newer release that got its certificate is not replaced by the older one that waited.
func TestAWaitingFirstDeploymentGivesWayToALaterOne(t *testing.T) {
	h := newIngressHarness(t)
	h.certSrv.handle(jsonReply(503, map[string]any{"error": "no"}))
	h.ingress("1.0.0")
	h.certificates()
	h.ingress("1.0.1")
	h.ingressIsActive()
	h.e.RetryRedeploys(h.ctx)
	d := h.deployments(ingressApp)
	if deref(d[0].Version) != "1.0.1" || d[0].Status != "ACTIVE" || d[1].Status != "SUPERSEDED" {
		t.Fatalf("%+v", d)
	}
}

// ticks runs the rollout check every 30 s for d and answers how often the ingress was deployed.
func (h *harness) ticks(at *time.Time, d time.Duration) int {
	h.t.Helper()
	before := len(h.deployments(ingressApp))
	for end := at.Add(d); at.Before(end); *at = at.Add(30 * time.Second) {
		h.e.Endpoints.Reconcile(h.ctx)
		h.e.PublicIngress.CheckRollout(h.ctx)
		h.drain()
	}
	return len(h.deployments(ingressApp)) - before
}

func TestTheIngressIsDeployedAgainOnlyWhenAnEndpointChanges(t *testing.T) {
	h := newIngressHarness(t)
	at := time.Now()
	h.e.PublicIngress.SetClock(func() time.Time { return at })
	const entries = joinPath + "    cookies: [state]\n"
	h.runsIngress("1.0.1")
	if n := h.ticks(&at, 10*time.Minute); n != 0 {
		t.Fatalf("%d deployments for nothing", n)
	}

	// Served after its deployment without another answer.
	h.ships("one", "1.0.0", "proj-1", "", entries)
	if n := h.ticks(&at, 10*time.Minute); n != 1 {
		t.Fatalf("%d deployments for a new path", n)
	}
	h.ingressIsActive()
	if got := h.handed(ingressService, domain.EnvPublicEndpointTable); got != joinTable {
		t.Fatalf("%s", got)
	}

	// A release that changes no endpoint, a new service without one, and a file that says nothing.
	h.ships("one", "1.0.2", "proj-1", "", entries)
	h.ships("two", "1.0.3", "proj-1", "", "")
	h.ships("one", "1.0.4", "proj-1", "", "  - nothing: 1\n")
	if n := h.ticks(&at, 10*time.Minute); n != 0 {
		t.Fatalf("%d deployments for releases without a change", n)
	}

	// Several changes close together, one deployment.
	for i, app := range []string{"a", "b", "c"} {
		h.ships(app, "1.1."+string(rune('0'+i)), "proj-1", "", "  - https: /"+app+"\n")
		if n := h.ticks(&at, 30*time.Second); n != 0 {
			t.Fatalf("%s: %d deployments at once", app, n)
		}
	}
	if n := h.ticks(&at, 10*time.Minute); n != 1 {
		t.Fatalf("%d deployments for three changes", n)
	}
	h.ingressIsActive()

	// An endpoint that is gone leaves the table with the deployment that drops it.
	before := len(h.deployments(ingressApp))
	h.ships("a", "1.2.0", "proj-1", "", "")
	if n := len(h.deployments(ingressApp)) - before + h.ticks(&at, 10*time.Minute); n != 1 || strings.Contains(h.handed(ingressService, domain.EnvPublicEndpointTable), `"/a"`) {
		t.Fatalf("%d deployments for a removed endpoint", n)
	}
	h.ingressIsActive()

	// Other anchors.
	t.Setenv(domain.EnvTrustAnchors, "OTHER")
	h.e.PublicIngress.TrustAnchors = func() string { return "OTHER\n" }
	if n := h.ticks(&at, 10*time.Minute); n != 1 {
		t.Fatalf("%d deployments for other anchors", n)
	}
}

func TestChangesThatNeverEndDoNotHoldTheIngressBack(t *testing.T) {
	h := newIngressHarness(t)
	at := time.Now()
	h.e.PublicIngress.SetClock(func() time.Time { return at })
	h.runsIngress("1.0.0")
	before := len(h.deployments(ingressApp))
	for i := range 11 {
		app := "app-" + string(rune('a'+i))
		h.ships(app, "1.1."+string(rune('a'+i)), "proj-1", "", "  - https: /"+app+"\n")
		h.ticks(&at, 30*time.Second)
	}
	if n := len(h.deployments(ingressApp)) - before; n != 1 {
		t.Fatalf("%d deployments in five minutes of changes", n)
	}
}

func TestATableThatCannotBeReadIsNoEmptyTable(t *testing.T) {
	h := newIngressHarness(t)
	h.runsIngress("1.0.0")
	h.e.PublicIngress.Served = func(context.Context) ([]endpoints.Shown, error) { return nil, errors.New("no answer") }
	h.ingress("1.0.1")
	if d := h.deployments(ingressApp)[0]; d.Status != "FAILED" || !strings.Contains(deref(d.Detail), "could not be read: no answer; nothing was changed") {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
	if n := len(h.applied(ingressService)); n != 1 {
		t.Fatalf("applied %d times", n)
	}
	if list, err := h.e.PublicIngress.List(h.ctx, "public"); err == nil {
		t.Fatalf("%+v", list)
	}
}

func (h *harness) publicNames(project string) string {
	h.t.Helper()
	list, err := h.e.PublicIngress.List(h.ctx, project)
	if err != nil {
		h.t.Fatal(err)
	}
	var out []string
	for _, n := range list.Names {
		out = append(out, n.Name+" "+n.Exposure.String()+" "+n.Target.CNAME)
	}
	return strings.Join(out, ", ")
}

func TestAProjectHasAPublicNameWhileItHasAServedEndpoint(t *testing.T) {
	h := newIngressHarness(t)
	h.seedProject("proj-2", "proj-2", false)
	h.ships("one", "1.0.0", "proj-1", "", joinPath+"  - https: /more\n")
	h.ships("three", "1.0.2", "qits", opens, portEntry)
	if got := h.publicNames("public"); got != "proj-1 public node.wohlben.eu" {
		t.Fatalf("%s", got)
	}
	h.ships("two", "1.0.1", "proj-2", "", joinPath)
	if got := h.publicNames("public"); got != "proj-1 public node.wohlben.eu, proj-2 public node.wohlben.eu" {
		t.Fatalf("%s", got)
	}
	if got := h.publicNames("proj-1"); got != "" { // its own domain has none of them
		t.Fatalf("%s", got)
	}
	h.ships("one", "1.0.3", "proj-1", "", "")
	if got := h.publicNames("public"); got != "proj-2 public node.wohlben.eu" {
		t.Fatalf("%s", got)
	}
}

func TestOnlyThePlatformsEnvironmentHasPublicHosts(t *testing.T) {
	h := newIngressHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", joinPath)
	if err := h.q.ClearDesignatedEnvironments(h.ctx, "none"); err != nil {
		t.Fatal(err)
	}
	table, err := h.e.PublicIngress.Table(h.ctx)
	if body, _ := table.Encode(); err != nil || body != emptyTable {
		t.Fatalf("%s %v", body, err)
	}
}

func TestTheCookiesOfTheOldAndTheNewHostsAreCountedTogether(t *testing.T) {
	h := newIngressHarness(t)
	h.e.Endpoints.OldHostCookies, h.e.PublicClaims.NewHostCookies = h.e.PublicClaims.CookieCount, h.e.Endpoints.ServedCookies
	old := func(app, version, cookies string) {
		h.git.file(version, ".config/qits/public.yml", "version: 1\nclaims:\n  - prefix: /"+app+"\n    cookies: ["+cookies+"]\n", "")
		h.ships(app, version, "qits", "", "")
	}
	for _, app := range []string{"a", "b", "c", "d", "e", "f", "g"} { // 28 of 31
		old(app, "1.0."+app, "w, x, y, z")
	}
	h.ships("one", "2.0.0", "proj-1", "", joinPath+"    cookies: [s1, s2]\n  - https: /k\n    cookies: [s3, s4]\n")
	h.wantActive("one", "") // the release is not to blame
	h.wantHas("one /join")  // 30
	if e := h.endpoint("one", "/k"); e.State != apigen.DeclaredEndpointStateAllowed || !strings.Contains(deref(e.Refused), "32 cookie names together, at most 31") {
		t.Fatalf("%+v", e)
	}
	// What is public keeps its place, whoever comes later and is first by name.
	h.ships("a-first", "2.0.1", "proj-1", "", "  - https: /a\n    cookies: [s5, s6]\n  - https: /b\n")
	h.wantHas("a-first /b, one /join")
	// Another set of cookies is counted anew: one more fits, two do not.
	h.ships("one", "2.0.2", "proj-1", "", joinPath+"    cookies: [s1, s2, s3]\n")
	h.wantHas("a-first /b, one /join")
	h.ships("one", "2.0.3", "proj-1", "", joinPath+"    cookies: [s1, s2, s3, s4]\n")
	h.wantHas("a-first /a, a-first /b") // 30, freed by the path that did not fit
	h.ships("one", "2.0.4", "proj-1", "", joinPath)
	h.wantHas("a-first /a, a-first /b, one /join")

	old("i", "1.1.0", "w") // 31
	if d := h.deployments("i"); len(d) != 1 || d[0].Status != "ACTIVE" {
		t.Fatalf("%+v", d)
	}
	old("j", "1.1.1", "w") // 32
	if d := h.deployments("j"); len(d) != 0 {
		t.Fatalf("%+v", d)
	}
	if r := h.requests("j"); len(r) != 1 || !strings.Contains(deref(r[0].GateDetail), "would have 32 cookie names together, at most 31") {
		t.Fatalf("%+v", r)
	}
	h.ships("k", "1.1.2", "qits", "", "") // one that adds no name
	if d := h.deployments("k"); len(d) != 1 || d[0].Status != "ACTIVE" {
		t.Fatalf("%+v", d)
	}
}

// The preview states the same as the deployment (qits-5031).
func TestThePreviewStatesThePublicEndpoints(t *testing.T) {
	h := newIngressHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", joinPath)
	h.runsIngress("1.0.1")
	env := h.env
	for app, want := range map[string]string{"one": domain.EnvPublicEndpointHost + "=proj-1.public.wohlben.eu", ingressApp: domain.EnvPublicEndpointTable + `={"version":1,"hosts":[{`} {
		var row store.PdDeployment = h.deployments(app)[0]
		staged, err := h.e.StagedEnvironment(h.ctx, app, env, &row)
		if err != nil || !strings.Contains(strings.Join(staged, "\n"), want) {
			t.Fatalf("%s: %v %v", app, staged, err)
		}
	}
}

// qits-5197: nested paths of one application with another access each, its `issuer: true`, and a
// release that changes only the access. The endpoint stays the same one, with its id, also where it
// is refused, and the table has the new access.
func TestTheTableHasTheAccessOfEachPathAndTheIssuersOfItsHost(t *testing.T) {
	h := newIngressHarness(t)
	ships := func(version, file string) {
		h.spec(version, "routes: /nodes-control\n")
		h.git.file(version, endpointsPath, file, "")
		h.announce(rel{app: "nodes-control", version: version, project: "proj-1"})
	}
	h.hasOldHostCookies(30)
	ships("1.0.0", "version: 1\nissuer: true\nendpoints:\n  - https: /join\n    access: open\n"+
		"  - https: /join/sh\n    access: key\n  - https: /join/nodes-agent\n    access: key\n"+closedPath)
	h.wantActive("nodes-control", "")
	h.wantHas("nodes-control /join, nodes-control /join/nodes-agent, nodes-control /join/sh")
	h.runsIngress("1.0.1")
	entry := func(path, access string) string {
		if access == "open" {
			return `{"path":"` + path + `","principal":"application:nodes-control","application":"nodes-control","environment":"dev","cookies":[]}`
		}
		return `{"path":"` + path + `","principal":"application:nodes-control","application":"nodes-control","environment":"dev","cookies":[],"access":"` + access + `"}`
	}
	want := `{"version":1,"hosts":[{"host":"proj-1.public.wohlben.eu","project":"proj-1","endpoints":[` +
		entry("/join", "open") + "," + entry("/join/nodes-agent", "key") + "," + entry("/join/sh", "key") +
		`],"issuers":["application:nodes-control"]}]}`
	if got := h.handed(ingressService, domain.EnvPublicEndpointTable); got != want {
		t.Fatalf("the table is\n%s\nwant\n%s", got, want)
	}

	join, closed := h.endpoint("nodes-control", "/join").ID, h.endpoint("nodes-control", "/closed").ID
	ships("1.0.2", "version: 1\nendpoints:\n  - https: /join\n    access: key\n  - https: /join/sh\n    access: key\n"+closedPath+"    access: key\n")
	h.wantActive("nodes-control", "")
	if h.endpoint("nodes-control", "/join").ID != join || h.endpoint("nodes-control", "/closed").ID != closed {
		t.Fatal("a changed access made another endpoint")
	}
	mustContain(t, deref(h.endpoint("nodes-control", "/closed").Refused), "cookie names together, at most 31")
	table, err := h.e.PublicIngress.Table(h.ctx)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := table.Encode()
	want = `{"version":1,"hosts":[{"host":"proj-1.public.wohlben.eu","project":"proj-1","endpoints":[` +
		entry("/join", "key") + "," + entry("/join/sh", "key") + `]}]}`
	if body != want {
		t.Fatalf("the table is\n%s\nwant\n%s", body, want)
	}
}
