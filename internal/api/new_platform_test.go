package api

// What the bootstrap of a new platform asks of this service (qits-5899), in its order and with its requests as they are
// on the wire: internal/api/deployments.go in qits-bootstrap-gocli. Nothing is deployed yet, and the services that run
// were started by hand.

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/deploy"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm/swarmtest"
	"qits.wohlben.eu/qits-integrations-golib/auth"
)

type newPlatform struct {
	*waiting
	docker *swarmtest.Docker
	header http.Header
	// silent is that docker does not list the services.
	silent bool
	mu     sync.Mutex
	taken  map[string]string // nodes-control's services: the names by their ids
}

// ServeHTTP is nodes-control, as far as a takeover and an update need it.
func (p *newPlatform) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	id, sub, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/nodes/api/services/"), "/")
	var req nodescontrol.Request
	var takeover struct{ Application string }
	if r.Method == http.MethodPut {
		_ = json.NewDecoder(r.Body).Decode(&req)
	} else if sub == "takeover" {
		_ = json.NewDecoder(r.Body).Decode(&takeover)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.docker.Mu.Lock()
	defer p.docker.Mu.Unlock()
	if sub == "takeover" {
		for name, svc := range p.docker.Services {
			if svc.Labels[domain.LabelApplication] == takeover.Application {
				p.taken[id] = name
				svc.Labels[nodescontrol.LabelID] = id
			}
		}
	}
	name, known := p.taken[id]
	if !known {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"code":"unknown-service","message":"none"}`))
		return
	}
	svc := p.docker.Services[name]
	if r.Method == http.MethodPut {
		svc.Image, svc.DeploymentID, svc.TaskDep = req.Image, req.Deployment, req.Deployment
		svc.Labels = map[string]string{nodescontrol.LabelID: id}
		for k, v := range req.Labels {
			svc.Labels[k] = v
		}
	}
	operation := nodescontrol.OperationDeploy
	if svc.DeploymentID == "" {
		operation = nodescontrol.OperationTakeover
	}
	result := nodescontrol.Result{Generation: 1, Operation: operation, Deployment: &svc.DeploymentID, Outcome: nodescontrol.OutcomeHealthy}
	if sub == "results" {
		_ = json.NewEncoder(w).Encode([]nodescontrol.Result{result})
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"id": id, "name": name, "state": "running", "wanted": "running", "generation": 1, "result": result})
}

// startedAs is the service that the bootstrap starts for app: nodes-control's by a command, and the others' by a stack.
func startedAs(app string) string {
	if app == "nodes-control" {
		return "dev-" + app
	}
	return "qits_dev-" + app
}

func startNewPlatform(t *testing.T) *newPlatform {
	t.Helper()
	p := &newPlatform{waiting: newWaiting(t), docker: swarmtest.New(), taken: map[string]string{}}
	if _, err := p.pool.Exec(t.Context(), "DELETE FROM pd_environment"); err != nil {
		t.Fatal(err)
	}
	for _, app := range []string{"nodes-control", "qits-oci-postgresql-private", "qits-deployments-goservice", "qits-idp-goservice"} {
		p.docker.Put(startedAs(app), &swarmtest.Service{Image: "x/" + app + ":seed", Tasks: "Running", Replicas: 1,
			Labels: map[string]string{domain.LabelApplication: "dev:" + app}})
	}
	// It reads its first certificate there, and its deployments hand it over in another way (qits-5906).
	seed := p.docker.Service("dev-nodes-control")
	seed.Mounts, seed.ReadOnly = []string{"qits-certificates-seed-tls|/run/qits/seed-tls"}, []string{"/run/qits/seed-tls"}
	p.docker.Self = "qits_dev-qits-deployments-goservice"
	p.docker.SetScript(func(args []string) (swarm.CmdResult, bool) {
		return swarmtest.Fail("the manager does not answer"), p.silent && len(args) > 2 && args[1] == "ls"
	})
	nodes := httptest.NewServer(p)
	t.Cleanup(nodes.Close)
	loaded, err := homes.Load(t.Context(), p.pool)
	if err != nil {
		t.Fatal(err)
	}
	o := p.h.Deploy
	driver := swarm.NewDriver(o.Driver.Cfg, p.docker)
	driver.UseNodes(&swarm.NodesHome{Homes: loaded, Client: nodescontrol.New(nodes.URL, "", noToken{}), NewServices: homes.Nodes,
		KeepCopies: []string{"nodes-control", "qits-oci-postgresql-private"}})
	p.h.Driver, p.h.Topology.Driver = driver, driver
	p.h.Deploy = deploy.NewEngine(&deploy.Engine{
		Pool: o.Pool, Driver: driver, Topology: p.h.Topology, Settings: o.Settings, GitHost: o.GitHost, Release: o.Release,
		Toggles: o.Toggles, Announcer: o.Announcer, PlatformDomain: o.PlatformDomain, Log: o.Log, OwedSweepEvery: 5 * time.Millisecond,
	})
	idp := newFakeIdp(t)
	p.h.Validator, p.h.DisableAuth = idp.validator(), false
	p.mux, _ = p.h.RouteSet()
	p.header = bearer(idp.mint(t, "qits-bootstrap", auth.Audience, "qits:system"))
	return p
}

// works lets the deployer do what it answered 202 to.
func (p *newPlatform) works() {
	p.t.Helper()
	p.restart()
}

func (p *newPlatform) sends(method, path, body string, want int) *httptest.ResponseRecorder {
	p.t.Helper()
	var raw []byte
	if body != "" {
		raw = []byte(body)
	}
	rec := call(p.t, p.mux, method, "/deployments"+path, raw, p.header)
	if rec.Code != want {
		p.t.Fatalf("%s %s %s = %d %s, want %d", method, path, body, rec.Code, rec.Body, want)
	}
	return rec
}

type row = map[string]any

// lists is the rows of a listing, which the bootstrap refuses when the field is no array.
func (p *newPlatform) lists(path, field string) []row {
	p.t.Helper()
	rec := p.sends("GET", path, "", 200)
	rows := decode[map[string][]row](p.t, rec)[field]
	if rows == nil {
		p.t.Fatalf("%s has no list %s: %s", path, field, rec.Body)
	}
	return rows
}

func (p *newPlatform) homeOf(app string) row {
	p.t.Helper()
	rows := p.lists("/api/service-homes", "services")
	rows = slices.DeleteFunc(rows, func(r row) bool { return r["applicationName"] != app || r["environmentName"] != "dev" })
	if len(rows) != 1 {
		p.t.Fatalf("%s has %d homes in dev: %v", app, len(rows), rows)
	}
	return rows[0]
}

func (p *newPlatform) until(what string, is func() bool) {
	p.t.Helper()
	for end := time.Now().Add(30 * time.Second); !is(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			p.t.Fatalf("%s: never", what)
		}
	}
}

func (p *newPlatform) hasItsEnvironment() {
	p.t.Helper()
	p.sends("POST", "/api/environments", `{"name":"dev","network":"qits-net","platform":true}`, 201)
}

const toNodes = `{"home":"nodes"}`

func home(app string) string { return "/api/applications/" + app + "/home?environment=dev" }

func TestEveryRequestOfTheBootstrapOnANewPlatform(t *testing.T) {
	p := startNewPlatform(t)

	// Phase seed-health: a bearer that is none.
	junk := call(t, p.mux, "POST", "/deployments/api/events/software-released", []byte(`{}`), bearer("Bearer probe"))
	if junk.Code != 401 {
		t.Fatalf("a junk bearer = %d %s", junk.Code, junk.Body)
	}

	// Phase environment, and the same in a second run.
	if got := p.lists("/api/environments", "environments"); len(got) != 0 {
		t.Fatalf("%v", got)
	}
	p.hasItsEnvironment()
	p.sends("POST", "/api/environments", `{"name":"dev","network":"qits-net","platform":true}`, 409)
	p.sends("PATCH", "/api/environments/dev", `{"platform":true}`, 200)
	if got := p.lists("/api/environments", "environments"); len(got) != 1 || got[0]["name"] != "dev" || got[0]["platform"] != true {
		t.Fatalf("%v", got)
	}

	// Phase deployment-settings, of applications that were never deployed.
	for _, c := range [][3]string{
		{"qits-deployments-goservice", "QITS_DOMAIN", `"example.test"`},
		{"qits-deployments-goservice", "QITS_PLATFORM_DEPLOYMENTS_REGISTRY_AUTH", `"true"`},
		{"qits-deployments-goservice", "QITS_DEPLOYMENTS_NEW_SERVICE_HOME", `"nodes"`},
		{"qits-deployments-goservice", "QITS_PORT", `"9090"`},
		{"qits-certificates-goservice", "QITS_CERTIFICATES_ACME_WRITER", `"true"`},
		{"qits-certificates-goservice", "QITS_CERTIFICATES_ACME_MODE", `"staging"`},
		{"qits-certificates-goservice", "QITS_CERTIFICATES_ACME_EMAIL", `"hostmaster@example.test"`},
		{"qits-certificates-goservice", "QITS_CERTIFICATES_ACME_ADDITIONAL_NAMES", `"status.example.test"`},
		{"qits-dns", "QITS_EDGE_DNS_NODE_ADDRESS", `"203.0.113.7"`},
		{"qits-dns", "QITS_DNS_ZONE_MODE", `"write"`},
		{"qits-artifacts-goservice", "QITS_ARTIFACTS_JAVA_ORIGIN", `"off"`},
		{"qits-projects-goservice", "QITS_EVENTSTREAM_NAME_PREFIX", `" "`},
		{"qits-release", "QITS_RELEASE_STEP_START_TIMEOUT", `"1800s"`},
		{"qits-release", "QITS_RELEASE_DEPLOYMENTS_URL", `"http://dev-qits-deployments-goservice:8080"`},
		{"qits-system-go", "QITS_GO_MODULE_PREFIX", `"qits.example.test"`},
		{"qits-maintenance-goservice", "QITS_MAINTENANCE_INTERNAL_GO_PREFIXES", `"qits.example.test"`},
	} {
		p.sends("PUT", "/api/settings/"+c[0]+"/dev/"+c[1], `{"value":`+c[2]+`,"secret":false}`, 200)
	}
	for _, c := range [][2]string{
		{"qits-deployments-goservice", "QITS_PLATFORM_DEPLOYMENTS_POSTGRES_ADMIN_PASSWORD"},
		{"qits-egress-goservice", "QITS_EGRESS_SECRET_HETZNER_DNS"},
		{"qits-githost-goservice", "QITS_REPOSITORIES_GIT_PUSH_TOKEN"},
		{"qits-release", "QITS_RELEASE_SEALING_KEY"},
	} {
		if rec := p.sends("PUT", "/api/settings/"+c[0]+"/dev/"+c[1], `{"value":"not-to-be-told","secret":true}`, 200); strings.Contains(rec.Body.String(), "not-to-be-told") {
			t.Fatal("a secret came back")
		}
	}
	const settings, quiet = "/api/settings?application=qits-maintenance-goservice&environment=dev", "/api/settings/qits-maintenance-goservice/dev/QITS_MAINTENANCE_BUMP_DISPATCH_QUIET_HOURS"
	held := func() []row {
		return slices.DeleteFunc(p.lists(settings, "settings"), func(r row) bool { return r["key"] != "QITS_MAINTENANCE_BUMP_DISPATCH_QUIET_HOURS" })
	}
	if got := held(); len(got) != 0 {
		t.Fatalf("%v", got)
	}
	for _, value := range []string{"00:00-12:00,12:00-00:00", " "} { // held back, and let go at the end
		p.sends("PUT", quiet, `{"value":"`+value+`","secret":false}`, 200)
		if got := held(); len(got) != 1 || got[0]["value"] != value {
			t.Fatalf("%v", got)
		}
	}

	// The orchestrator deletes nothing until the platform is up.
	const orchestrator = "/api/settings?application=qits-orchestrator-goservice&environment=dev"
	const collects = "/api/settings/qits-orchestrator-goservice/dev/QITS_ORCHESTRATOR_GC_ENABLED"
	is := func(value string) {
		t.Helper()
		got := slices.DeleteFunc(p.lists(orchestrator, "settings"), func(r row) bool { return r["key"] != "QITS_ORCHESTRATOR_GC_ENABLED" })
		if value == "" && len(got) != 0 || value != "" && (len(got) != 1 || got[0]["value"] != value) {
			t.Fatalf("want %q, got %v", value, got)
		}
	}
	is("")
	p.sends("PUT", collects, `{"value":"F","secret":false}`, 200)
	is("F")

	// Phase nodes-takeover: the list, the request by name, asked again before and after it is done.
	p.works()
	for _, app := range []string{"nodes-control", "qits-oci-postgresql-private", "qits-deployments-goservice"} {
		if got := p.homeOf(app); got["home"] != "docker" || got["problem"] != nil {
			t.Fatalf("%v", got)
		}
		for range 2 {
			p.sends("PUT", home(app), toNodes, 202)
		}
		p.until(app+" is nodes-control's", func() bool { return p.homeOf(app)["home"] == "nodes" })
		if got := p.homeOf(app); got["service"] != startedAs(app) || p.docker.Service(startedAs(app)).Labels[nodescontrol.LabelID] != got["nodesId"] {
			t.Fatalf("%v", got)
		}
		p.sends("PUT", home(app), toNodes, 202)
	}

	// The seed deploys. The project is known from the events of qits-projects by now. What was there before, the hand-over, and what became of it.
	if _, err := store.New(p.pool).UpsertProject(t.Context(), store.UpsertProjectParams{
		Slug: "nodes", ProjectID: "project-1", Present: true, SupportsEnvironments: true, EventID: "event-1", OccurredAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	const requests = "/api/deployment-requests?repoId=repo-1&version=1.0.0"
	if got := append(p.lists("/api/deployments?environmentId=dev", "deployments"), p.lists(requests, "deploymentRequests")...); len(got) != 0 {
		t.Fatalf("%v", got)
	}
	p.sends("POST", "/api/events/software-released",
		`{"repoId":"repo-1","projectId":"nodes","repoName":"nodes-control-goservice","application":"nodes-control","version":"1.0.0"}`, 202)
	var newest row
	p.until("nodes-control is deployed", func() bool {
		rows := p.lists("/api/deployments?environmentId=dev", "deployments")
		if len(rows) > 0 {
			newest = rows[0]
		}
		if newest["status"] == "FAILED" {
			t.Fatalf("%v", newest)
		}
		return newest["status"] == "ACTIVE"
	})
	if newest["applicationName"] != "nodes-control" || newest["version"] != "1.0.0" {
		t.Fatalf("%v", newest)
	}
	if got := p.lists(requests, "deploymentRequests"); len(got) != 1 || got[0]["applicationName"] != "nodes-control" || got[0]["qualityGate"] != "MET" {
		t.Fatalf("%v", got)
	}

	// Phases nodes-homes and bumps-on.
	if got := p.homeOf("nodes-control"); got["home"] != "nodes" || got["service"] != "dev-nodes-control" {
		t.Fatalf("%v", got)
	}
	p.sends("DELETE", quiet, "", 204)
	p.sends("DELETE", quiet, "", 404)
	p.sends("PUT", collects, `{"value":"T","secret":false}`, 200)
	is("T")
	p.sends("DELETE", collects, "", 204)
	is("")
	p.sends("DELETE", collects, "", 404)
}

func TestAnUnknownServiceStaysUnknownToAMove(t *testing.T) {
	p := startNewPlatform(t)
	p.hasItsEnvironment()
	p.docker.Put("dev-made", &swarmtest.Service{DeploymentID: "d-1", Labels: map[string]string{
		domain.LabelApplication: "dev:made", domain.LabelDeployment: "d-1"}})
	for _, c := range []struct {
		path string
		want int
	}{
		{home("nodes-contol"), 404},
		{home("made"), 404}, // a deployment made it, and this deployer has none
		{"/api/applications/nodes-control/home?environment=prod", 404},
		{"/api/applications/nodes-control/home?environment=11111111-1111-4111-8111-111111111111", 404},
		{"/api/applications/nodes-control/home", 400},
	} {
		if says := message(t, p.sends("PUT", c.path, toNodes, c.want)); !strings.Contains(says, "the deployer knows it in no environment") {
			t.Errorf("%s: %s", c.path, says)
		}
	}
	if len(p.taken) != 0 {
		t.Fatalf("%v", p.taken)
	}
	// What deletes for good, and every other operation, knows a name only from the deployer's own rows.
	for _, c := range [][2]string{{"retire", `{}`}, {"decommission", `{}`}, {"restart", ""}, {"scale", `{"replicas":0}`}, {"redeploy", ""}} {
		if says := message(t, p.sends("POST", "/api/applications/nodes-control/"+c[0]+"?environment=dev", c[1], 404)); !strings.Contains(says, "knows it in no environment") {
			t.Errorf("%s: %s", c[0], says)
		}
	}
}

// 404 ends the bootstrap, and 502 has it ask again.
func TestAMoveIsAskedAgainWhenDockerIsSilent(t *testing.T) {
	p := startNewPlatform(t)
	p.hasItsEnvironment()
	p.silent = true
	p.sends("PUT", home("nodes-control"), toNodes, 502)
	p.sends("GET", "/api/service-homes", "", 502)
	p.silent = false
	p.sends("PUT", home("nodes-control"), toNodes, 202)
}

func TestTheRoleOfAMoveIsAsBefore(t *testing.T) {
	p := startNewPlatform(t)
	p.hasItsEnvironment()
	idp := newFakeIdp(t)
	p.h.Validator = idp.validator()
	p.mux, _ = p.h.RouteSet()
	p.header = bearer(idp.mint(t, "someone", auth.Audience, "qits:agent"))
	p.sends("PUT", home("nodes-control"), toNodes, 403)
	p.header = nil
	p.sends("PUT", home("nodes-control"), toNodes, 401)
}
