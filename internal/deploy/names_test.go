package deploy

// qits-4992: the deployer as a name source. The names are read after real deployments.

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/names"
	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
)

func (h *harness) source() *names.Deployed {
	return &names.Deployed{Pool: h.pool, Projects: h.e.ProjectDirectory, Domain: "wohlben.eu"}
}

// names are the names of project as "<name> <exposure> <target>".
func (h *harness) names(project string) []string {
	h.t.Helper()
	l, err := h.source().List(h.ctx, project)
	if err != nil {
		h.t.Fatal(err)
	}
	if l.Project != project || l.Names == nil {
		h.t.Fatalf("list %+v", l)
	}
	out := []string{}
	for _, n := range l.Names {
		out = append(out, strings.TrimSpace(fmt.Sprintf("%s %s %s%s%s", n.Name, n.Exposure, n.Target.Service, n.Target.CNAME, strings.Join(n.Target.Addresses, ","))))
	}
	return out
}

func (h *harness) wantNames(when, project string, want ...string) {
	h.t.Helper()
	if got := h.names(project); !slices.Equal(got, want) {
		h.t.Fatalf("%s: %q, want %q", when, got, want)
	}
}

func (h *harness) namesError(project string, code apigen.NameSourceErrorCode, says string) {
	h.t.Helper()
	l, err := h.source().List(h.ctx, project)
	var e *names.Error
	if !errors.As(err, &e) || e.Code != code || !strings.Contains(e.Message, says) || len(l.Names) != 0 {
		h.t.Fatalf("%q: %+v, %v", project, l, err)
	}
}

const private = "routes: /x\nexposure: private\n"

// Every name qits-dns composes from deployments today, with its exposure and target.
func TestThePlatformsNamesAreListedAsQitsDnsComposesThem(t *testing.T) {
	h := newHarness(t)
	h.seedProject("p-qits", "qits", false)
	h.seedProject("p-acme", "acme", false)
	var want []string
	for i, s := range platformNames {
		content, version := private+"host: "+s.host+"\n", fmt.Sprintf("1.0.%d", i)
		target := "private dev-" + s.app
		if s.app == "qits-public" {
			content, target = "host: public\npublic_name: true\nexposure: isolated\n", "public node.wohlben.eu"
		}
		name := s.host
		if s.host == "landing" {
			name = "@"
		}
		want = append(want, name+" "+target)
		if s.app == selfApp || s.host == "registry" {
			// The harness cannot replace the deployer's own service, and the clash rule keeps
			// `registry` for the service that holds it already.
			d := h.seedDeployment(depSeed{app: s.app, status: "ACTIVE", version: version, container: "dev-" + s.app, routes: "/x", browserHost: s.host})
			h.seedRequest(reqSeed{app: s.app, version: version, settled: true, depID: d.ID, project: "p-qits"})
			labels := h.labels(s.app)
			labels[domain.LabelDeployment] = d.ID
			h.docker.Put("dev-"+s.app, &fakeSvc{Tasks: "Running", Labels: labels})
			continue
		}
		h.spec(version, content)
		h.announce(rel{app: s.app, version: version})
		if row := h.deployments(s.app)[0]; row.Status != "ACTIVE" {
			t.Fatalf("%s is %s: %s", s.app, row.Status, deref(row.Detail))
		}
	}
	// Neither has a name: one serves nothing, the other nothing under a host.
	h.spec("2.0.0", "exposure: private\n")
	h.announce(rel{app: "qits-gateway", version: "2.0.0"})
	h.spec("2.0.1", "exposure: private\nhost: silent\n")
	h.announce(rel{app: "qits-silent", version: "2.0.1"})

	h.e.RecordMissingAccess(h.ctx)
	slices.Sort(want)
	h.wantNames("the platform", "qits", want...)
	h.wantNames("another project", "acme")
}

func TestAProjectsNamesAreItsOwnAndCarryItsEnvironment(t *testing.T) {
	h := newHarness(t)
	h.seedProject("p-acme", "acme", true)
	h.seedProject("p-nodes", "nodes", false)
	for i, c := range []struct{ app, project, spec string }{
		{"acme-api", "acme", private + "host: api\n"},
		{"acme-site", "p-acme", private + "host: landing\n"},
		{"nodes-site", "nodes", "routes: /x\nexposure: public\nhost: landing\n"},
	} {
		version := fmt.Sprintf("1.0.%d", i)
		h.spec(version, c.spec)
		h.announce(rel{app: c.app, version: version, project: c.project})
	}
	h.wantNames("with environments", "acme", "api.dev private dev-acme-api", "dev private dev-acme-site")
	h.wantNames("without", "nodes", "@ public node.wohlben.eu")
	h.wantNames("the platform", "qits")

	// Only the platform environment gives names without an environment.
	other := h.seedEnv("test", false).ID
	for app, project := range map[string]string{"acme-late": "acme", "nodes-late": "nodes"} {
		d := h.seedDeployment(depSeed{app: app, env: &other, status: "ACTIVE", container: "test-" + app, routes: "/x", browserHost: "late"})
		h.seedRequest(reqSeed{app: app, env: &other, project: project, settled: true, depID: d.ID})
		if err := (liveAccess{exposure: "private"}).record(h.ctx, h.q, d.ID); err != nil {
			t.Fatal(err)
		}
	}
	h.wantNames("with environments", "acme", "api.dev private dev-acme-api", "dev private dev-acme-site", "late.test private test-acme-late")
	h.wantNames("without", "nodes", "@ public node.wohlben.eu")
}

func TestANameOutlivesFailureAndStopAndEndsWithItsApplication(t *testing.T) {
	h := newHarness(t)
	const name = "x private dev-qits-x"
	h.spec("1.0.0", private)
	h.ship("qits-x", "1.0.0")
	h.wantNames("deployed", "qits", name)

	h.spec("1.0.1", private+"tls: nonsense\n")
	h.announce(rel{app: "qits-x", version: "1.0.1"})
	h.spec("1.0.2", private+"host: y\n")
	h.neverHealthy("1.0.2")
	h.announce(rel{app: "qits-x", version: "1.0.2"})
	if s := h.deployments("qits-x")[0].Status; s == "ACTIVE" {
		t.Fatalf("1.0.2 is %s", s)
	}
	h.wantNames("after a failed release of another host", "qits", name)

	for _, status := range []string{"SCALED_TO_ZERO", "GONE"} {
		if _, err := h.pool.Exec(h.ctx, `UPDATE pd_deployment SET status = $1 WHERE version = '1.0.0'`, status); err != nil {
			t.Fatal(err)
		}
		h.wantNames(status, "qits", name)
	}
	if _, err := h.pool.Exec(h.ctx, `UPDATE pd_deployment SET status = 'ACTIVE' WHERE version = '1.0.0'`); err != nil {
		t.Fatal(err)
	}

	heard := []string{"no event"}
	h.events.heard = func(e sentEvent) {
		if e.Name == "DeploymentActive" {
			heard = h.names("qits")
		}
	}
	if _, err := h.e.Retire(h.ctx, h.appID("qits-x"), nil, "a"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	if len(heard) != 0 {
		t.Fatalf("the list when the retirement was announced: %q", heard)
	}
	h.wantNames("retired", "qits")
}

// qits-dns reads again on the event, which is before the predecessor's rows are settled.
func TestARenameIsListedAlreadyWhenItIsAnnounced(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", private+"host: x\n")
	h.ship("qits-old", "1.0.0")
	h.wantNames("before", "qits", "x private dev-qits-old")
	var heard [][]string
	h.events.heard = func(e sentEvent) {
		if e.Name == "DeploymentActive" {
			heard = append(heard, h.names("qits"))
		}
	}
	h.spec("1.0.1", "application: qits-xnew\nrenamed_from: qits-old\n"+private+"host: x\n")
	h.announce(rel{app: "qits-xnew", version: "1.0.1"})
	want := []string{"x private dev-qits-xnew"}
	if !reflect.DeepEqual(heard, [][]string{want, want}) {
		t.Fatalf("heard %q, row %+v", heard, h.deployments("qits-xnew")[0])
	}
	h.wantNames("after", "qits", want...)
}

func TestAnIncompleteListIsNoList(t *testing.T) {
	h := newHarness(t)
	h.seedProject("p-acme", "acme", false)
	h.spec("1.0.0", private)
	h.ship("qits-x", "1.0.0")
	d := h.seedDeployment(depSeed{app: "qits-old", status: "ACTIVE", version: "1", container: "dev-qits-old", routes: "/old", browserHost: "old"})

	// Whose is it?
	h.namesError("qits", apigen.NameSourceErrorCodeUnavailable, "the project of qits-old in dev")
	h.namesError("acme", apigen.NameSourceErrorCodeUnavailable, "the project of qits-old in dev")
	h.seedRequest(reqSeed{app: "qits-old", version: "1", settled: true, depID: d.ID})
	h.wantNames("another project is complete", "acme")

	// Who may reach it? A service that names another deployment does not say.
	h.namesError("qits", apigen.NameSourceErrorCodeUnavailable, "the exposure of qits-old in dev")
	labels := h.labels("qits-old")
	labels[domain.LabelDeployment] = "another"
	h.docker.Put("dev-qits-old", &fakeSvc{Tasks: "Running", Labels: labels})
	h.e.Observer.ObserveOnce(h.ctx)
	h.namesError("qits", apigen.NameSourceErrorCodeUnavailable, "the exposure of qits-old in dev")
	labels[domain.LabelDeployment] = d.ID
	h.docker.Put("dev-qits-old", &fakeSvc{Tasks: "Running", Labels: labels})
	h.e.Observer.ObserveOnce(h.ctx)
	h.wantNames("complete", "qits", "old private dev-qits-old", "x private dev-qits-x")
}

func TestAnUnknownProjectIsNotAnEmptyOne(t *testing.T) {
	h := newHarness(t)
	h.serveProjects(lateID, "late")
	h.namesError("late", apigen.NameSourceErrorCodeUnavailable, "is not known yet") // listed, but its events were not read
	h.namesError("nobody", apigen.NameSourceErrorCodeUnknownProject, "no project nobody")
	h.seedProject("p-acme", "acme", false)
	h.wantNames("without deployments", "acme")
	h.namesError("p-acme", apigen.NameSourceErrorCodeUnknownProject, "no project p-acme") // an id is no slug
	h.namesError("", apigen.NameSourceErrorCodeInvalidRequest, "slug")
	h.namesError("A.b", apigen.NameSourceErrorCodeInvalidRequest, "slug")

	// The listing cannot be read: nobody knows.
	h = newHarness(t)
	h.namesError("nobody", apigen.NameSourceErrorCodeUnavailable, "is not known yet")
	h.pool.Close()
	if _, err := h.source().List(h.ctx, "qits"); err == nil || errors.As(err, new(*names.Error)) {
		t.Fatalf("a failed read: %v", err)
	}
}

// qits-5946: Postgres has a private name in the platform project with the service as its target.
func TestPostgresHasAPrivateNameInThePlatformProject(t *testing.T) {
	h := newHarness(t)
	h.seedProject("p-qits", "qits", false)
	h.seedProject("p-acme", "acme", true)
	h.seedDeployment(depSeed{app: resources.PrivatePostgresApp, status: "ACTIVE", version: "1.0.0", container: "dev-" + resources.PrivatePostgresApp})
	h.wantNames("designated", "qits", "postgres private dev-"+resources.PrivatePostgresApp)
	h.wantNames("another project", "acme")

	// A non-designated environment does not add a postgres name to the platform project.
	h = newHarness(t)
	h.seedProject("p-qits", "qits", false)
	other := h.seedEnv("test", false).ID
	h.seedDeployment(depSeed{app: resources.PrivatePostgresApp, env: &other, status: "ACTIVE", version: "1.0.0", container: "test-" + resources.PrivatePostgresApp})
	h.wantNames("non-designated", "qits")
}
