package deploy

// qits-5006 / qits-6061: the public ingress on standalone public-endpoint hosts, its certificate,
// its names, daemon-only SoftwareRelease intake, levers, and rollback.

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/bus"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicingress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicmgmt"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
)

const ingressFile = "application: public-ingress\npublic_ingress: true\n"

const legacyIngressFile = "application: public-ingress\npublic_ingress: true\nexposure: isolated\ntls: own\ncertificate_reload: restart\n" +
	"publishes: 443:8444, 8443:8443\npublish_mode: host\nhealth_path: /q/health/ready\nupdate_order: stop-first\ncap_add: NET_ADMIN\n"

const (
	ingressApp     = "public-ingress"
	ingressService = "dev-public-ingress"
)

type ingressTestEnv struct {
	*harness
	ep            *fakeMgmtEndpoint
	cliCert       tls.Certificate
	nodesSrv      *peerServer
	artifactsSrv  *peerServer
	nodesFailOnce bool
	nodesMu       sync.Mutex
	nodesFail     bool
}

func newIngressHarness(t *testing.T) *ingressTestEnv {
	t.Helper()
	ep, cliCert := startTestMgmtEndpoint(t)
	h := newHarness(t)
	h.certificates()
	t.Setenv(domain.EnvTrustAnchors, "ANCHORS")
	h.seedProject("public-id", "public", false)
	if err := store.New(h.pool).SetPublicIngressNode(h.ctx, "edge-eu"); err != nil {
		t.Fatal(err)
	}

	origURL, err := url.Parse(h.e.Driver.Nodes.Client.BaseURL)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(origURL)

	env := &ingressTestEnv{harness: h, ep: ep, cliCert: cliCert}
	fp := ep.fp
	env.nodesSrv = newPeerServer(t)
	env.nodesSrv.handle(func(w http.ResponseWriter, r *http.Request) {
		env.nodesMu.Lock()
		fail := env.nodesFail
		env.nodesMu.Unlock()
		if fail {
			http.Error(w, "nodes-control unavailable", http.StatusServiceUnavailable)
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/nodes/api/nodes" {
			_ = json.NewEncoder(w).Encode([]nodescontrol.Node{
				{
					ID: "pe-edge", Kind: nodescontrol.NodeKindPublicEndpoint, Target: "edge-eu", Name: "edge-eu",
					PublicAddresses: []nodescontrol.PublicAddress{{Address: "127.0.0.1"}},
					PublicEndpoint:  &nodescontrol.PublicEndpointStatus{ManagementPort: ep.port, CertFingerprint: &fp},
				},
			})
			return
		}
		proxy.ServeHTTP(w, r)
	})

	env.artifactsSrv = newPeerServer(t)
	env.artifactsSrv.handle(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, ".sig"):
			_, _ = w.Write([]byte("ZmFrZS1zaWc="))
		default:
			_, _ = w.Write([]byte("fake-public-ingress-binary"))
		}
	})

	h.e.Driver.Nodes.Client = nodescontrol.New(env.nodesSrv.URL, "", staticTokens{})
	h.e.PublicIngress = &publicingress.Service{
		Pool: h.pool, Served: h.e.Endpoints.Served, Projects: h.e.ProjectDirectory, Domain: "wohlben.eu",
		Driver: h.driver, Certs: h.e.Certs,
		Artifacts:    &peers.ArtifactsClient{BaseURL: env.artifactsSrv.URL + "/artifacts/api", Tokens: staticTokens{}},
		Mgmt:         &publicmgmt.Client{Certificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &cliCert, nil }},
		TrustAnchors: func() string { return "ANCHORS" },
		Log:          discardLog,
	}
	h.e.Endpoints.Domain = "wohlben.eu"
	return env
}

func (h *ingressTestEnv) ingress(version string) {
	h.t.Helper()
	h.spec(version, ingressFile)
	h.announce(rel{app: ingressApp, version: version, project: "public", repoName: "public-ingress-goservice"})
}

func (h *ingressTestEnv) runsIngress(version string) {
	h.t.Helper()
	h.ingress(version)
	h.ingressIsActive()
}

func (h *ingressTestEnv) ingressIsActive() {
	h.t.Helper()
	if d := h.deployments(ingressApp)[0]; d.Status != "ACTIVE" {
		h.t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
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

// setCookieLimit lowers the cookie-name budget for a test and restores it on cleanup.
func (h *harness) setCookieLimit(n int) {
	prev := endpoints.MaxCookiesTotal
	endpoints.MaxCookiesTotal = n
	h.t.Cleanup(func() { endpoints.MaxCookiesTotal = prev })
}

// closedPath is refused where the cookie limit is 1: it would be the 2nd.
const closedPath = "  - https: /closed\n    cookies: [c1, c2]\n"

func TestTheIngressPushesSignedBinaryCertAndAnchorsToPublicEndpoint(t *testing.T) {
	h := newIngressHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", joinPath)
	h.wantHas("one /join")
	h.runsIngress("1.0.1")

	h.ep.mu.Lock()
	certPushed, anchorPushed, binaryPushed := h.ep.certPushed, h.ep.anchorPushed, h.ep.binaryPushed
	h.ep.mu.Unlock()
	if !certPushed || !anchorPushed || binaryPushed != "1.0.1" {
		t.Fatalf("expected cert/anchors/binary pushed: cert=%v anchors=%v binary=%q", certPushed, anchorPushed, binaryPushed)
	}
	if h.docker.Service(ingressService) != nil {
		t.Fatal("public-ingress must never create a Swarm service")
	}
	calls := h.certSrv.recorded()
	if len(calls) != 1 || calls[0].Method != "PUT" || !strings.HasSuffix(calls[0].Path, "/own-certificates/public-ingress") || calls[0].Body != `{"names":["*.public.wohlben.eu"]}` {
		t.Fatalf("expected only PUT own-certificates/public-ingress (never DELETE on minimal daemon spec), got: %+v", calls)
	}
}

func TestDaemonSoftwareReleaseIntakeAndDeduplication(t *testing.T) {
	h := newIngressHarness(t)
	h.spec("2026.1231.120000", ingressFile)

	proj, repo := "public-id", "public-ingress-goservice"
	pAMD64 := bus.SoftwareReleasePayload{
		RepoID: "repo-pi", ProjectID: &proj, RepoName: &repo,
		Version: "2026.1231.120000", PackageType: "daemon", PackageName: "public-ingress-linux-amd64",
	}
	pARM64 := bus.SoftwareReleasePayload{
		RepoID: "repo-pi", ProjectID: &proj, RepoName: &repo,
		Version: "2026.1231.120000", PackageType: "daemon", PackageName: "public-ingress-linux-arm64",
	}

	if err := h.e.HandleSoftwareRelease(h.ctx, "01a295e7-0000-7000-8000-000000000011", pAMD64); err != nil {
		t.Fatalf("amd64 HandleSoftwareRelease: %v", err)
	}
	if err := h.e.HandleSoftwareRelease(h.ctx, "01a295e7-0000-7000-8000-000000000012", pARM64); err != nil {
		t.Fatalf("arm64 HandleSoftwareRelease: %v", err)
	}
	h.drain()

	deps := h.deployments(ingressApp)
	if len(deps) != 1 || deps[0].Status != "ACTIVE" || deref(deps[0].Version) != "2026.1231.120000" {
		t.Fatalf("expected single deduplicated ACTIVE deployment, got %+v", deps)
	}
	h.ep.mu.Lock()
	pushed := h.ep.binaryPushed
	h.ep.mu.Unlock()
	if pushed != "2026.1231.120000" {
		t.Fatalf("expected binary 2026.1231.120000 pushed, got %q", pushed)
	}
}

func TestPublicIngressFailsClearlyWithoutActivePublicEndpoint(t *testing.T) {
	h := newIngressHarness(t)
	if err := store.New(h.pool).SetPublicIngressNode(h.ctx, ""); err != nil {
		t.Fatal(err)
	}
	h.ingress("1.0.0")
	d := h.deployments(ingressApp)
	if len(d) != 1 || d[0].Status != "FAILED" || !strings.Contains(deref(d[0].Detail), "requires an active public-endpoint") {
		t.Fatalf("expected clear failure without active public-endpoint, got %+v", d)
	}
	if h.docker.Service(ingressService) != nil {
		t.Fatal("Swarm fallback must not run for public-ingress")
	}
}

func TestPublicIngressLeversScaleRestartRefusedAndRollbackWorks(t *testing.T) {
	h := newIngressHarness(t)
	// Deploy legacy Swarm-era spec first, then minimal daemon-only spec.
	h.spec("1.0.0", legacyIngressFile)
	h.announce(rel{app: ingressApp, version: "1.0.0", project: "public", repoName: "public-ingress-goservice"})
	h.ingressIsActive()
	h.runsIngress("2.0.0")

	zero := 0
	if _, err := h.e.Scale(h.ctx, h.appID(ingressApp), &zero, "admin"); statusOf(t, err) != http.StatusConflict {
		t.Fatalf("expected 409 Conflict for Scale on public-ingress, got %v", err)
	}
	if _, err := h.e.Restart(h.ctx, h.appID(ingressApp), "admin"); statusOf(t, err) != http.StatusConflict {
		t.Fatalf("expected 409 Conflict for Restart on public-ingress, got %v", err)
	}

	// Rollback from 2.0.0 back to 1.0.0 skips Swarm DroppedMounts and pushes 1.0.0 to public-endpoint.
	accept := true
	if _, err := h.e.Rollback(h.ctx, h.appID(ingressApp), &RollbackRequest{Version: "1.0.0", Reason: "regression", AcceptDowntime: &accept}, "admin"); err != nil {
		t.Fatalf("Rollback on public-ingress: %v", err)
	}
	h.drain()
	h.ingressIsActive()
	if deref(h.deployments(ingressApp)[0].Version) != "1.0.0" {
		t.Fatalf("expected active 1.0.0 after rollback, got %+v", h.deployments(ingressApp)[0])
	}
	h.ep.mu.Lock()
	pushed := h.ep.binaryPushed
	h.ep.mu.Unlock()
	if pushed != "1.0.0" {
		t.Fatalf("expected binary 1.0.0 pushed on rollback, got %q", pushed)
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
	h.setCookieLimit(1)

	// Without active public-endpoint node configured -> not deployed.
	if err := store.New(h.pool).SetPublicIngressNode(h.ctx, ""); err != nil {
		t.Fatal(err)
	}
	running("", false)

	// With active public-endpoint node configured -> deployed.
	if err := store.New(h.pool).SetPublicIngressNode(h.ctx, "edge-eu"); err != nil {
		t.Fatal(err)
	}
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

	h.nodesMu.Lock()
	h.nodesFail = true
	h.nodesMu.Unlock()
	if _, _, err := h.e.PublicIngress.Running(h.ctx); err == nil {
		t.Fatal("it is known without nodes-control")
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
	where("one", "proj-1.public.wohlben.eu", "443")
	h.ships("one", "1.0.1", "proj-1", "", "  - nothing: 1\n") // unknown: it keeps what it has
	where("one", "proj-1.public.wohlben.eu", "443")
	h.docker.Service("dev-one").Env = []string{domain.EnvPublicEndpointHost + "=proj-1.public.wohlben.eu"}
	h.ships("one", "1.0.2", "proj-1", "", "")
	where("one", "", "")
	h.ships("two", "1.0.3", "proj-1", opens, portEntry) // a port is registered nowhere
	where("two", "", "")
}

func TestASettingHandsTheIngressNoTable(t *testing.T) {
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
			if len(d) != 1 || d[0].Status != "QUEUED" || !strings.Contains(deref(d[0].Detail), "waiting for the certificate") {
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
		if n.Target.CNAME != "" {
			out = append(out, n.Name+" "+n.Exposure.String()+" "+n.Target.CNAME)
		}
	}
	return strings.Join(out, ", ")
}

func TestAProjectHasAPublicNameWhileItHasAServedEndpoint(t *testing.T) {
	h := newIngressHarness(t)
	h.seedProject("proj-2", "proj-2", false)
	h.ships("one", "1.0.0", "proj-1", "", joinPath+"  - https: /more\n")
	h.ships("three", "1.0.2", "qits", opens, portEntry)
	if got := h.publicNames("public"); got != "proj-1 public public.edge-eu.nodes.wohlben.eu" {
		t.Fatalf("%s", got)
	}
	h.ships("two", "1.0.1", "proj-2", "", joinPath)
	if got := h.publicNames("public"); got != "proj-1 public public.edge-eu.nodes.wohlben.eu, proj-2 public public.edge-eu.nodes.wohlben.eu" {
		t.Fatalf("%s", got)
	}
	if got := h.publicNames("proj-1"); got != "" { // its own domain has none of them
		t.Fatalf("%s", got)
	}
	h.ships("one", "1.0.3", "proj-1", "", "")
	if got := h.publicNames("public"); got != "proj-2 public public.edge-eu.nodes.wohlben.eu" {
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

func TestTheCookiesOfThePublicHostsAreCountedTogether(t *testing.T) {
	h := newIngressHarness(t)
	for _, app := range []string{"a", "b", "c", "d", "e", "f", "g"} { // 28 of 31
		h.ships(app, "1.0."+app, "qits", "", "  - https: /"+app+"\n    cookies: [w, x, y, z]\n")
	}
	h.ships("one", "2.0.0", "proj-1", "", joinPath+"    cookies: [s1, s2]\n  - https: /k\n    cookies: [s3, s4]\n")
	h.wantActive("one", "") // the release is not to blame
	if e := h.endpoint("one", "/join"); e.State != apigen.DeclaredEndpointStateAllowed || e.Refused != nil {
		t.Fatalf("%+v", e)
	}
	if e := h.endpoint("one", "/k"); e.State != apigen.DeclaredEndpointStateAllowed || !strings.Contains(deref(e.Refused), "32 cookie names together, at most 31") {
		t.Fatalf("%+v", e)
	}
	// What is public keeps its place, whoever comes later and is first by name.
	h.ships("a-first", "2.0.1", "proj-1", "", "  - https: /a\n    cookies: [s5, s6]\n  - https: /b\n")
	if e := h.endpoint("a-first", "/a"); e.Refused == nil {
		t.Fatalf("expected /a refused: %+v", e)
	}
	if e := h.endpoint("a-first", "/b"); e.Refused != nil {
		t.Fatalf("expected /b allowed: %+v", e)
	}
	// Another set of cookies is counted anew: one more fits, two do not.
	h.ships("one", "2.0.2", "proj-1", "", joinPath+"    cookies: [s1, s2, s3]\n")
	if e := h.endpoint("one", "/join"); e.Refused != nil {
		t.Fatalf("expected /join allowed at 31: %+v", e)
	}
	h.ships("one", "2.0.3", "proj-1", "", joinPath+"    cookies: [s1, s2, s3, s4]\n")
	if e := h.endpoint("one", "/join"); e.Refused == nil {
		t.Fatalf("expected /join refused at 32: %+v", e)
	}
	if e := h.endpoint("a-first", "/a"); e.Refused != nil {
		t.Fatalf("expected a-first /a allowed after /join freed room: %+v", e)
	}
	h.ships("one", "2.0.4", "proj-1", "", joinPath)
	if e := h.endpoint("one", "/join"); e.Refused != nil {
		t.Fatalf("expected /join allowed with no cookies: %+v", e)
	}
}

// The preview states the same as the deployment (qits-5031).
func TestThePreviewStatesThePublicEndpoints(t *testing.T) {
	h := newIngressHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", joinPath)
	h.runsIngress("1.0.1")
	for app, want := range map[string]bool{"one": true, ingressApp: false} {
		var row store.PdDeployment = h.deployments(app)[0]
		staged, _, err := h.e.StagedEnvironment(h.ctx, app, h.env, &row)
		if got := strings.Join(staged, "\n"); err != nil || strings.Contains(got, domain.EnvPublicEndpointHost+"=proj-1.public.wohlben.eu") != want || strings.Contains(got, domain.EnvPublicEndpointTable) {
			t.Fatalf("%s: %v %v", app, staged, err)
		}
		if want && !strings.Contains(strings.Join(staged, "\n")+"\n", domain.EnvPublicEndpointPort+"=443\n") {
			t.Fatalf("%s: expected port 443 in preview, got %v", app, staged)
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
	h.setCookieLimit(1)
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
	mustContain(t, deref(h.endpoint("nodes-control", "/closed").Refused), "cookie names together, at most 1")
}

func TestMigrationV0034RemovesStalePublicIngressServiceHome(t *testing.T) {
	h := newHarness(t)
	if _, err := h.pool.Exec(h.ctx, `INSERT INTO pd_service_home (service, application, home, nodes_id, changed_at, changed_by) VALUES
		('dev-public-ingress', $1, 'nodes', '01a2cb32-6b58-7248-af5a-7aabd7d4e8ab', now(), 'test'),
		('dev-keep-me', $2, 'nodes', '01a2cb32-6b58-7248-af5a-7aabd7d4e8ac', now(), 'test')`,
		h.env.ID+":public-ingress", h.env.ID+":keep-me"); err != nil {
		t.Fatal(err)
	}
	sqlBytes, err := migrations.FS.ReadFile("V0034__retire_swarm_public_ingress_home.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.pool.Exec(h.ctx, string(sqlBytes)); err != nil {
		t.Fatal(err)
	}
	rows, err := store.New(h.pool).ListServiceHomes(h.ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		if r.Service == "dev-public-ingress" || strings.HasSuffix(r.Application, ":public-ingress") {
			t.Fatalf("stale public-ingress home row survived V0034: %+v", r)
		}
	}
	foundKeep := false
	for _, r := range rows {
		if r.Service == "dev-keep-me" {
			foundKeep = true
		}
	}
	if !foundKeep {
		t.Fatal("V0034 deleted unrelated service home row")
	}
}

func TestPublicIngressHomesRefusedWithConflict(t *testing.T) {
	h := newIngressHarness(t)
	h.runsIngress("1.0.0")

	if _, err := h.e.CompareHome(h.ctx, h.appID(ingressApp)); statusOf(t, err) != http.StatusConflict {
		t.Fatalf("expected 409 Conflict for CompareHome on public-ingress, got %v", err)
	}
	if _, err := h.e.MoveHome(h.ctx, h.appID(ingressApp), homes.Nodes, "admin"); statusOf(t, err) != http.StatusConflict {
		t.Fatalf("expected 409 Conflict for MoveHome on public-ingress, got %v", err)
	}
}

func TestPublicIngressInterruptedStartingDeploymentReRunsWithoutSwarmPolling(t *testing.T) {
	h := newIngressHarness(t)
	h.spec("2.0.0", ingressFile)
	row := h.seedDeployment(depSeed{
		app:       ingressApp,
		status:    "STARTING",
		version:   "2.0.0",
		container: ingressService,
	})
	h.seedRequest(reqSeed{
		app:      ingressApp,
		version:  "2.0.0",
		repo:     "repo-pi",
		repoName: "public-ingress-goservice",
		project:  "public-id",
		depID:    row.ID,
		settled:  true,
	})

	// No Swarm dev-public-ingress exists; SweepInFlight must not block on Swarm askRunning
	// and must re-run public-ingress idempotently to ACTIVE on the public-endpoint host.
	h.e.SweepInFlight(h.ctx)
	got := h.deployment(row.ID)
	if got.Status != "ACTIVE" {
		t.Fatalf("expected interrupted public-ingress deployment to settle ACTIVE, got %s %q", got.Status, deref(got.Detail))
	}
	h.ep.mu.Lock()
	pushed := h.ep.binaryPushed
	h.ep.mu.Unlock()
	if pushed != "2.0.0" {
		t.Fatalf("expected binary 2.0.0 pushed after SweepInFlight, got %q", pushed)
	}
	if h.docker.Service(ingressService) != nil {
		t.Fatal("public-ingress must never create a Swarm service during SweepInFlight")
	}
}
