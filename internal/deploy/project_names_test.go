package deploy

// qits-4991: a service serves the names of the project it belongs to.

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
)

const direct = "routes: /x\nexposure: private\ningress: direct\ntls: wildcard\n"

func (h *harness) certificates() {
	h.certSrv.handle(jsonReply(200, map[string]any{"serial": "0A:0B", "chain": "c", "key": "k"}))
}

// releases ships app@version of project with host and answers the row's status and detail.
func (h *harness) releases(app, version, project, host string) (status, detail string) {
	h.t.Helper()
	h.spec(version, direct+"host: "+host+"\n")
	h.announce(rel{app: app, version: version, project: project})
	row := h.deployments(app)[0]
	return row.Status, deref(row.Detail)
}

// serves is what the last apply of app told its service it serves, as label and as environment.
func (h *harness) serves(app string) string {
	h.t.Helper()
	applied := h.applied("dev-" + app)
	if len(applied) == 0 {
		return ""
	}
	argv := strings.Join(applied[len(applied)-1], "\n")
	_, label, _ := strings.Cut(argv, domain.LabelServedHosts+"=")
	label, _, _ = strings.Cut(label, "\n")
	_, env, _ := strings.Cut(argv, domain.EnvServedHosts+"=")
	env, _, _ = strings.Cut(env, "\n")
	if label != env {
		h.t.Fatalf("%s: label %q, environment %q", app, label, env)
	}
	return label
}

// The names of the platform's services on 2026-12-23, as qits-dns lists them (`qits dns records`).
var platformNames = []struct{ app, host, name string }{
	{"qits-artifacts-goservice", "registry", "registry.qits.wohlben.eu"},
	{"qits-certificates-goservice", "certificates", "certificates.qits.wohlben.eu"},
	{"qits-database-service", "database", "database.qits.wohlben.eu"},
	{"qits-deployments-goservice", "deployments", "deployments.qits.wohlben.eu"},
	{"qits-dns", "dns", "dns.qits.wohlben.eu"},
	{"qits-egress-goservice", "egress", "egress.qits.wohlben.eu"},
	{"qits-events-goservice", "events", "events.qits.wohlben.eu"},
	{"qits-githost-goservice", "githost", "githost.qits.wohlben.eu"},
	{"qits-idp-goservice", "idp", "idp.qits.wohlben.eu"},
	{"qits-landing", "landing", "qits.wohlben.eu"},
	{"qits-maintenance-goservice", "maintenance", "maintenance.qits.wohlben.eu"},
	{"qits-network-access-goservice", "network-access", "network-access.qits.wohlben.eu"},
	{"qits-observability-goservice", "observability", "observability.qits.wohlben.eu"},
	{"qits-onboarding", "onboarding", "onboarding.qits.wohlben.eu"},
	{"qits-orchestrator-goservice", "orchestrator", "orchestrator.qits.wohlben.eu"},
	{"qits-platform-access-mcp-service", "mcp", "mcp.qits.wohlben.eu"},
	{"qits-projects-goservice", "projects", "projects.qits.wohlben.eu"},
	{"qits-public", "public", "public.qits.wohlben.eu"},
	{"qits-release", "release", "release.qits.wohlben.eu"},
	{"qits-stt-goservice", "stt", "stt.qits.wohlben.eu"},
	{"qits-system-go", "system", "system.qits.wohlben.eu"},
	{"qits-toggles-goservice", "toggles", "toggles.qits.wohlben.eu"},
	{"qits-workspaces-goservice", "workspaces", "workspaces.qits.wohlben.eu"},
}

// Whatever is known of the project: its event as it is live, none at all, or the event of a
// bootstrap, whose project.yml states nothing yet. Releases name the project by its slug, stored
// requests by its id.
func TestTheNamesOfThePlatformsServicesAreUnchanged(t *testing.T) {
	const id = "8273c743-e0bb-4d93-90d4-391aa10d9151"
	for name, c := range map[string]struct {
		known   func(h *harness)
		project string
	}{
		"by slug":                   {func(h *harness) { h.seedProject(id, "qits", false) }, "qits"},
		"by id":                     {func(h *harness) { h.seedProject(id, "qits", false) }, id},
		"by slug, before any event": {func(h *harness) { h.projects.handle(jsonReply(http.StatusBadGateway, nil)) }, "qits"},
		"by id, before any event":   {func(h *harness) { h.serveProjects(id, "qits") }, id},
		"by id, at the bootstrap":   {func(h *harness) { h.seedProject(id, "qits", true) }, id},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.certificates()
			c.known(h)
			// `registry` is reserved for qits-artifacts, and its successor may only keep it.
			held := h.labels("qits-artifacts-goservice")
			held[domain.LabelHosts] = "registry"
			h.docker.Put("dev-qits-artifacts-goservice", &fakeSvc{Tasks: "Running", Labels: held})
			for i, s := range platformNames {
				if s.app == selfApp {
					// It hands its own update over to its next process, which this harness has not.
					project, err := h.e.projectOf(h.ctx, c.project, s.app, h.env.ID)
					if got := h.e.Certs.ServedHosts(project, "dev", s.host); err != nil || !slices.Equal(got, []string{s.name}) {
						t.Errorf("%s serves %q (%v), want %q", s.app, got, err, s.name)
					}
					continue
				}
				if status, detail := h.releases(s.app, fmt.Sprintf("1.0.%d", i), c.project, s.host); status != "ACTIVE" {
					t.Fatalf("%s is %s: %s", s.app, status, detail)
				}
				if got := h.serves(s.app); got != s.name {
					t.Errorf("%s serves %q, want %q", s.app, got, s.name)
				}
			}
		})
	}
}

func TestAServiceServesTheNamesOfItsOwnProject(t *testing.T) {
	h := newHarness(t)
	h.certificates()
	h.seedProject("p-acme", "acme", true)
	h.seedProject("p-nodes", "nodes", false)
	for i, c := range []struct{ app, project, host, name string }{
		{"acme-api", "acme", "api", "api.dev.acme.wohlben.eu"},
		{"acme-site", "p-acme", "landing", "dev.acme.wohlben.eu"},
		{"nodes-api", "nodes", "api", "api.nodes.wohlben.eu"},
		{"nodes-site", "p-nodes", "landing", "nodes.wohlben.eu"},
		{"qits-landing", "qits", "landing", "qits.wohlben.eu"},
	} {
		version := fmt.Sprintf("1.0.%d", i)
		if status, detail := h.releases(c.app, version, c.project, c.host); status != "ACTIVE" {
			t.Fatalf("%s is %s: %s", c.app, status, detail)
		}
		if got := h.serves(c.app); got != c.name {
			t.Errorf("%s serves %q, want %q", c.app, got, c.name)
		}
	}

	// A redeploy has no request of its own and keeps the project.
	applies := len(h.applied("dev-nodes-api"))
	h.docker.Service("dev-nodes-api").Labels[domain.LabelSpecHash] = "another"
	if _, err := h.e.Redeploy(h.ctx, h.appID("nodes-api")); err != nil {
		t.Fatal(err)
	}
	h.drain()
	if row := h.deployments("nodes-api")[0]; row.Status != "ACTIVE" || len(h.applied("dev-nodes-api")) != applies+1 || h.serves("nodes-api") != "api.nodes.wohlben.eu" {
		t.Fatalf("redeploy %s (%s) serves %q", row.Status, deref(row.Detail), h.serves("nodes-api"))
	}
	if p, err := h.e.projectOfRow(h.ctx, h.deployments("nodes-api")[0]); err != nil || p.Slug != "nodes" {
		t.Fatalf("the project of a redeployed row: %+v, %v", p, err)
	}

	// The same host twice in one project is refused, by whichever name the release gives it.
	status, detail := h.releases("nodes-other", "2.0.0", "p-nodes", "landing")
	if status != "FAILED" || detail != "[the dev host `landing` is claimed by both nodes-other and nodes-site; nothing was changed]" {
		t.Fatalf("%s: %s", status, detail)
	}
	if h.docker.Service("dev-nodes-other") != nil {
		t.Fatal("the refused service runs")
	}
}

func TestAnOwnCertificateIsOrderedForTheProjectsName(t *testing.T) {
	h := newHarness(t)
	h.certificates()
	h.seedProject("p-public", "public", false)
	h.spec("1.0.0", "routes: /x\ningress: direct\ntls: own\nhost: landing\n")
	h.announce(rel{app: "public-ingress", version: "1.0.0", project: "public"})
	calls := h.certSrv.recorded()
	if len(calls) != 1 || !strings.Contains(calls[0].Body, `"public.wohlben.eu"`) || strings.Contains(calls[0].Body, "qits") {
		t.Fatalf("certificate calls %+v", calls)
	}
}

func TestADeploymentWithoutAKnownProjectFailsAndChangesNothing(t *testing.T) {
	for name, c := range map[string]struct{ project, why string }{
		"none named": {why: "its release names no project"},
		"a stranger": {project: "nobody", why: "no project nobody is known"},
		"a new one":  {project: "late", why: "no event of the project late was read yet"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.certificates()
			h.serveProjects(lateID, "late")
			h.spec("1.0.0", direct+"resources: postgresql:db\n")
			h.announce(rel{app: "x-app", version: "1.0.0", project: c.project, noProject: c.project == ""})
			row := h.deployments("x-app")[0]
			want := "[the project of this deployment cannot be determined: " + c.why
			if row.Status != "FAILED" || !strings.HasPrefix(deref(row.Detail), want) || !strings.HasSuffix(deref(row.Detail), "; nothing was changed]") {
				t.Fatalf("%s: %s", row.Status, deref(row.Detail))
			}
			if len(h.pg.calls) != 0 || len(h.certSrv.recorded()) != 0 || len(h.docker.CallsLike("pull")) != 0 || len(h.applied("dev-x-app")) != 0 {
				t.Fatalf("databases %v, certificates %v, docker %v", h.pg.calls, h.certSrv.recorded(), h.docker.Calls)
			}
			if !slices.Contains(h.events.names(), "DeploymentFailed") {
				t.Fatalf("events %v", h.events.names())
			}
		})
	}
}

func TestAReleaseThatNamesNoProjectKeepsTheOneItsApplicationHas(t *testing.T) {
	h := newHarness(t)
	h.certificates()
	h.seedProject("p-nodes", "nodes", false)
	h.releases("nodes-api", "1.0.0", "nodes", "api")
	h.spec("1.0.1", direct+"host: api\n")
	h.announce(rel{app: "nodes-api", version: "1.0.1", noProject: true})
	if row := h.deployments("nodes-api")[0]; row.Status != "ACTIVE" || h.serves("nodes-api") != "api.nodes.wohlben.eu" {
		t.Fatalf("%s (%s) serves %q", row.Status, deref(row.Detail), h.serves("nodes-api"))
	}
}
