package deploy

// qits-5006: the public ingress, its certificate, its names and when it is deployed.

import (
	"context"
	"errors"
	"slices"
	"strconv"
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

func TestTheIngressIsHandedItsCertificateAndTheAnchorsAndNoTable(t *testing.T) {
	h := newIngressHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", joinPath)
	h.wantHas("one /join")
	h.runsIngress("1.0.1")
	if got := h.handed(ingressService, domain.EnvTrustAnchors); got != "ANCHORS" {
		t.Fatalf("anchors %q", got)
	}
	argv := strings.Join(h.applied(ingressService)[0], " ")
	mustContain(t, argv, "QITS_TLS_CERT_FILE=/run/secrets/qits-tls.crt")
	mustContain(t, argv, "published=8443,target=8443,protocol=tcp,mode=host")
	mustContain(t, argv, "--health-cmd curl -fsS http://localhost:8080/q/health/ready || exit 1 ")
	if strings.Contains(argv, "--network") || strings.Contains(argv, domain.EnvPublicClaimTable) ||
		strings.Contains(argv, domain.EnvPublicEndpointTable) || strings.Contains(argv, domain.LabelPublicEndpoints) {
		t.Fatalf("%s", argv)
	}
	calls := h.certSrv.recorded()
	if len(calls) != 1 || calls[0].Method != "PUT" || !strings.HasSuffix(calls[0].Path, "/own-certificates/public-ingress") || calls[0].Body != `{"names":["*.public.wohlben.eu","public.qits.wohlben.eu"]}` {
		t.Fatalf("%+v", calls)
	}
	if got := h.serves(ingressApp); got != "*.public.wohlben.eu,public.qits.wohlben.eu" {
		t.Fatalf("%s", got)
	}
}

// qits-5261: whom internal/publicedge asks, and what it compares the answer with.
func TestTheRunningIngressIsAskedAtADeclaredHost(t *testing.T) {
	h := newIngressHarness(t)
	running := func(host string, deployed bool) {
		t.Helper()
		if got, is, err := h.e.PublicIngress.Running(h.ctx); got != host || is != deployed || err != nil {
			t.Fatalf("%q %v %v", got, is, err)
		}
	}
	h.hasOldHostCookies(30)
	running("", false)
	h.runsIngress("1.0.0")
	running("", true)
	h.ships("one", "1.0.1", "proj-1", "", closedPath)
	running("", true)
	h.ships("one", "1.0.2", "proj-1", "", joinPath+"    cookies: [state]\n"+closedPath)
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

	h.docker.SetScript(func(args []string) (swarmRes, bool) { return failRes("away"), true })
	if _, _, err := h.e.PublicIngress.Running(h.ctx); err == nil {
		t.Fatal("it is known without docker")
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

// qits-5347: 443 is handed out only while the deployed ingress publishes it.
func TestAServiceIsHandedThePortThatTheIngressPublishes(t *testing.T) {
	h := newIngressHarness(t)
	both := strings.Replace(ingressFile, "8443:8443", "443:8444, 8443:8443", 1)
	ingress := func(version, file, status string) {
		t.Helper()
		h.spec(version, file)
		h.announce(rel{app: ingressApp, version: version, project: "public", repoName: "public-ingress-goservice"})
		if d := h.deployments(ingressApp)[0]; d.Status != status {
			t.Fatalf("%s %s", d.Status, deref(d.Detail))
		}
	}
	running := func() string {
		return h.docker.Service("dev-one").Labels[domain.LabelDeployment]
	}
	n := 0
	// ships releases the same content again, and wants the port and whether the task was kept.
	ships := func(port string, kept bool) {
		t.Helper()
		n++
		version := "3.0." + strconv.Itoa(n)
		h.docker.Digests["registry.qits.wohlben.eu/qits/one:"+version] = "registry.qits.wohlben.eu/qits/one@sha256:feed"
		h.ships("one", version, "proj-1", "", joinPath)
		d := h.deployments("one")[0]
		if d.Status != "ACTIVE" || strings.Contains(deref(d.Detail), "task kept") != kept {
			t.Fatalf("%s %q, want kept %v", d.Status, deref(d.Detail), kept)
		}
		env := h.docker.Service("dev-one").Env
		if !slices.Contains(env, domain.EnvPublicEndpointPort+"="+port) || !slices.Contains(env, domain.EnvPublicEndpointHost+"=proj-1.public.wohlben.eu") {
			t.Fatalf("it runs with %v, want %s", env, port)
		}
		staged, _, err := h.e.StagedEnvironment(h.ctx, "one", h.env, &d)
		if err != nil || !strings.Contains(strings.Join(staged, "\n")+"\n", domain.EnvPublicEndpointPort+"="+port+"\n") {
			t.Fatalf("the preview: %v %v", staged, err)
		}
	}
	untouched := func(do func()) {
		t.Helper()
		was, applied := running(), len(h.applied("dev-one"))
		do()
		at := time.Now()
		h.ticks(&at, 10*time.Minute)
		if running() != was || len(h.applied("dev-one")) != applied {
			t.Fatal("the other port deployed the service")
		}
	}

	ships("8443", false) // no ingress yet
	ingress("1.0.0", ingressFile, "ACTIVE")
	ships("8443", true)

	untouched(func() { ingress("1.0.1", both, "ACTIVE") })
	ships("443", false)
	ships("443", true)

	untouched(func() { h.rollsBack(ingressApp, "1.0.0") })
	h.ingressIsActive()
	ships("8443", false)

	// A release that did not come up is not what runs.
	h.docker.Mu.Lock()
	h.docker.Outcome = func(string) (string, string) { return "rollback_completed", "task failed" }
	h.docker.Mu.Unlock()
	h.spec("1.0.2", both)
	h.announce(rel{app: ingressApp, version: "1.0.2", project: "public", repoName: "public-ingress-goservice"})
	if d := h.deployments(ingressApp)[0]; d.Status == "ACTIVE" {
		t.Fatal("it is active")
	}
	h.docker.Mu.Lock()
	h.docker.Outcome = nil
	h.docker.Mu.Unlock()
	ships("8443", true)
}

func TestAnIngressThatCannotBeReadHandsOut8443(t *testing.T) {
	h := newIngressHarness(t)
	h.spec("1.0.0", strings.Replace(ingressFile, "8443:8443", "443:8444, 8443:8443", 1))
	h.announce(rel{app: ingressApp, version: "1.0.0", project: "public", repoName: "public-ingress-goservice"})
	h.ingressIsActive()
	for i, breaks := range []string{
		`UPDATE pd_endpoint_declaration SET endpoints = '{}' WHERE application_name = 'public-ingress'`,
		`DELETE FROM pd_endpoint_declaration WHERE application_name = 'public-ingress'`,
	} {
		h.ships("one", "2."+strconv.Itoa(i)+".0", "proj-1", "", joinPath)
		if got := h.handed("dev-one", domain.EnvPublicEndpointPort); i == 0 && got != "443" {
			t.Fatalf("handed %q", got)
		}
		if _, err := h.pool.Exec(h.ctx, breaks); err != nil {
			t.Fatal(err)
		}
		h.ships("one", "2."+strconv.Itoa(i)+".1", "proj-1", "", joinPath)
		h.wantActive("one", "")
		if got := h.handed("dev-one", domain.EnvPublicEndpointPort); got != "8443" {
			t.Fatalf("%s: handed %q", breaks, got)
		}
	}
}

func TestASettingHandsTheIngressNoTable(t *testing.T) {
	h := newIngressHarness(t)
	if _, err := h.pool.Exec(h.ctx, `INSERT INTO pd_setting (id, application_name, environment_name, setting_key, value, secret, updated_at) VALUES ('s','public-ingress','dev',$1,'{}',false,now())`, domain.EnvPublicEndpointTable); err != nil {
		t.Fatal(err)
	}
	h.runsIngress("1.0.0")
	if got := h.handed(ingressService, domain.EnvPublicEndpointTable); got != "" {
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

// qits-5263: the ingress learns the paths from the certificates.
func TestAPublicPathNeverDeploysTheIngress(t *testing.T) {
	h := newIngressHarness(t)
	at := time.Now()
	h.e.PublicIngress.SetClock(func() time.Time { return at })
	h.runsIngress("1.0.0")
	before := len(h.deployments(ingressApp))
	for i, c := range []struct{ what, entries, has string }{
		{"a new path", joinPath, "one /join, "},
		{"another one within it", joinPath + "  - https: /join/sh\n    access: key\n", "one /join, one /join/sh, "},
		{"other cookies", joinPath + "    cookies: [state]\n", "one /join, "},
		{"key", joinPath + "    cookies: [state]\n    access: key\n", "one /join, "},
		{"none", "", ""},
	} {
		h.ships("one", "1.1."+string(rune('0'+i)), "proj-1", "", c.entries)
		h.wantHas(c.has + "public-ingress 8443/tcp")
		h.ticks(&at, 10*time.Minute)
		if n := len(h.deployments(ingressApp)) - before; n != 0 {
			t.Fatalf("%s: %d deployments", c.what, n)
		}
	}
	h.ships("one", "1.2.0", "proj-1", "", joinPath)
	h.decommissions("one")
	h.ticks(&at, 10*time.Minute)
	if n := len(h.deployments(ingressApp)) - before; n != 0 {
		t.Fatalf("a retired service: %d deployments", n)
	}
}

func (h *harness) hasAnchors(anchors string) {
	h.t.Setenv(domain.EnvTrustAnchors, anchors)
	h.e.PublicIngress.TrustAnchors = func() string { return anchors + "\n" }
}

func TestOtherTrustAnchorsDeployTheIngressAgain(t *testing.T) {
	h := newIngressHarness(t)
	at := time.Now()
	h.e.PublicIngress.SetClock(func() time.Time { return at })
	h.runsIngress("1.0.0")
	h.hasAnchors("OTHER")
	if n := h.ticks(&at, time.Minute); n != 0 {
		t.Fatalf("%d deployments at once", n)
	}
	if n := h.ticks(&at, time.Hour); n != 1 || h.handed(ingressService, domain.EnvTrustAnchors) != "OTHER" {
		t.Fatalf("%d deployments for other anchors", n)
	}
}

func TestAnchorsThatNeverSettleDoNotHoldTheIngressBack(t *testing.T) {
	h := newIngressHarness(t)
	at := time.Now()
	h.e.PublicIngress.SetClock(func() time.Time { return at })
	h.runsIngress("1.0.0")
	n := 0
	for i := range 11 {
		h.hasAnchors("ANCHORS-" + string(rune('a'+i)))
		n += h.ticks(&at, 30*time.Second)
	}
	if n != 1 {
		t.Fatalf("%d deployments in five minutes of changes", n)
	}
}

// An ingress that a deployer from before qits-5263 deployed.
func TestAnIngressThatStillHasItsTableIsDeployedAgainOnce(t *testing.T) {
	h := newIngressHarness(t)
	at := time.Now()
	h.e.PublicIngress.SetClock(func() time.Time { return at })
	h.runsIngress("1.0.0")
	svc := h.docker.Service(ingressService)
	svc.Labels[domain.LabelPublicEndpoints] = "digest"
	svc.Env = append(svc.Env, domain.EnvPublicEndpointTable+`={"version":1,"hosts":[]}`)
	has := func() bool {
		svc := h.docker.Service(ingressService)
		label := svc.Labels[domain.LabelPublicEndpoints] != ""
		if env := strings.Contains(strings.Join(svc.Env, " "), domain.EnvPublicEndpointTable); env != label {
			t.Fatalf("the label %v, the table %v", label, env)
		}
		return label
	}

	h.docker.Mu.Lock()
	h.docker.Outcome = func(string) (string, string) { return "rollback_completed", "task failed" }
	h.docker.Mu.Unlock()
	if n := h.ticks(&at, 30*time.Second); n != 1 || !has() {
		t.Fatalf("%d deployments at once, the table is there: %v", n, has())
	}
	if n := h.ticks(&at, 4*time.Minute); n != 2 { // after one and three minutes
		t.Fatalf("%d more deployments in 4 minutes", n)
	}
	if n := h.ticks(&at, 3*time.Hour); n < 5 || n > 10 {
		t.Fatalf("%d more deployments in 3 hours", n)
	}
	h.docker.Mu.Lock()
	h.docker.Outcome = nil
	h.docker.Mu.Unlock()
	if n := h.ticks(&at, 3*time.Hour); n != 1 || has() {
		t.Fatalf("%d deployments, the table is there: %v", n, has())
	}
	h.ingressIsActive()
}

func TestHostsThatAreNotKnownAreNotNone(t *testing.T) {
	h := newIngressHarness(t)
	h.runsIngress("1.0.0")
	h.e.PublicIngress.Served = func(context.Context) ([]endpoints.Shown, error) { return nil, errors.New("no answer") }
	if list, err := h.e.PublicIngress.List(h.ctx, "public"); err == nil {
		t.Fatalf("%+v", list)
	}
	if _, deployed, err := h.e.PublicIngress.Running(h.ctx); err == nil || !deployed {
		t.Fatalf("%v %v", deployed, err)
	}
	if err := h.e.PublicIngress.CheckTarget(h.ctx); err == nil {
		t.Fatal("the target was checked without a host")
	}
	h.runsIngress("1.0.1") // which needs none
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
	if got := h.publicNames("public"); got != "" {
		t.Fatalf("%s", got)
	}
}

func TestTheCookiesOfTheOldAndTheNewHostsAreCountedTogether(t *testing.T) {
	h := newIngressHarness(t)
	h.e.Endpoints.OldHostCookies, h.e.PublicClaims.NewHostCookies = h.e.PublicClaims.CookieCount, h.e.Endpoints.ServedCookies
	old := func(app, version, cookies string) {
		h.git.file(version, ".config/qits/public.yml", "version: 1\nclaims:\n  - prefix: /"+app+"\n    cookies: ["+cookies+"]\n", "sha-"+version)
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
	ingress := h.deployments(ingressApp)[0]
	if staged, _, err := h.e.StagedEnvironment(h.ctx, ingressApp, h.env, &ingress); err != nil || !strings.Contains(strings.Join(staged, "\n"), domain.EnvServedHosts+"=*.public.wohlben.eu,public.qits.wohlben.eu") {
		t.Fatalf("%v %v", staged, err)
	}
	for app, want := range map[string]bool{"one": true, ingressApp: false} {
		var row store.PdDeployment = h.deployments(app)[0]
		staged, _, err := h.e.StagedEnvironment(h.ctx, app, h.env, &row)
		if got := strings.Join(staged, "\n"); err != nil || strings.Contains(got, domain.EnvPublicEndpointHost+"=proj-1.public.wohlben.eu") != want || strings.Contains(got, domain.EnvPublicEndpointTable) {
			t.Fatalf("%s: %v %v", app, staged, err)
		}
	}
}

// qits-5197: a release that changes only the access keeps the endpoint with its id, also where it is
// refused.
func TestAnEndpointWithAnotherAccessIsTheSameOne(t *testing.T) {
	h := newIngressHarness(t)
	ships := func(version, file string) {
		h.spec(version, "routes: /nodes-control\n")
		h.git.file(version, endpointsPath, file, "sha-"+version)
		h.announce(rel{app: "nodes-control", version: version, project: "proj-1"})
	}
	h.hasOldHostCookies(30)
	ships("1.0.0", "version: 1\nissuer: true\nendpoints:\n  - https: /join\n    access: open\n"+
		"  - https: /join/sh\n    access: key\n  - https: /join/nodes-agent\n    access: key\n"+closedPath)
	h.wantActive("nodes-control", "")
	h.wantHas("nodes-control /join, nodes-control /join/nodes-agent, nodes-control /join/sh")
	join, closed := h.endpoint("nodes-control", "/join").ID, h.endpoint("nodes-control", "/closed").ID
	ships("1.0.2", "version: 1\nendpoints:\n  - https: /join\n    access: key\n  - https: /join/sh\n    access: key\n"+closedPath+"    access: key\n")
	h.wantActive("nodes-control", "")
	if h.endpoint("nodes-control", "/join").ID != join || h.endpoint("nodes-control", "/closed").ID != closed {
		t.Fatal("a changed access made another endpoint")
	}
	mustContain(t, deref(h.endpoint("nodes-control", "/closed").Refused), "cookie names together, at most 31")
}
