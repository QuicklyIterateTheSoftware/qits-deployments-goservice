package deploy

// What an independent security review of the public endpoints found (qits-4985). Each test failed
// before its fix.

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicingress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

// M1: a refusal during the image pull.
func TestARefusalDuringADeploymentIsHonoured(t *testing.T) {
	h := newHarness(t)
	refused := false
	h.docker.SetScript(func(args []string) (swarmRes, bool) {
		if args[0] == "pull" && !refused {
			refused = true
			if _, err := h.e.Endpoints.Decide(h.ctx, h.endpoint("one", "27812/udp").ID, false, "alice"); err != nil {
				t.Error(err)
			}
		}
		return swarmRes{}, false
	})
	h.ships("one", "1.0.0", "proj-1", opens, "")
	d := h.deployments("one")[0]
	if !refused || h.docker.Service("dev-one") != nil || d.Status != "FAILED" || !strings.Contains(deref(d.Detail), "a person refused: 27812/udp was refused by alice") ||
		!strings.Contains(deref(d.Detail), "no service was changed") {
		t.Fatalf("%v %s %s", h.docker.Service("dev-one"), d.Status, deref(d.Detail))
	}
}

// The predecessor of a rename keeps running when its successor's port is refused meanwhile.
func TestARefusalDuringARenameLeavesThePredecessor(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", opens, "")
	h.spec("1.0.1", "application: successor\nrenamed_from: one\n"+opens)
	refused := false
	h.docker.SetScript(func(args []string) (swarmRes, bool) {
		if args[0] == "pull" && !refused {
			refused = true
			if _, err := h.e.Endpoints.Decide(h.ctx, h.endpoint("successor", "27812/udp").ID, false, "alice"); err != nil {
				t.Error(err)
			}
		}
		return swarmRes{}, false
	})
	h.docker.ResetCalls()
	h.announce(rel{app: "one", version: "1.0.1", project: "proj-1"})
	if h.docker.Service("dev-successor") != nil || h.docker.Service("dev-one").Replicas != 1 || len(h.docker.CallsLike("service", "scale")) != 0 || len(h.docker.CallsLike("service", "update")) != 0 {
		t.Fatalf("%+v %v", h.docker.Service("dev-one"), h.docker.Calls)
	}
}

// decommissions retires app as an operator does.
func (h *harness) decommissions(app string) {
	h.t.Helper()
	if _, err := h.e.Retire(h.ctx, h.env.ID+":"+app, "alice"); err != nil {
		h.t.Fatal(err)
	}
	h.drain()
	h.e.Artifacts = nil
	if _, err := h.e.Decommission(h.ctx, h.env.ID+":"+app, nil, nil, "alice"); err != nil {
		h.t.Fatal(err)
	}
}

// L1: the ingress admits application:one on the first project's host until it has the new table.
func TestTheNameOfARetiredApplicationIsNotReusedWhileTheIngressServesIt(t *testing.T) {
	h := newIngressHarness(t)
	h.seedProject("proj-2", "proj-2", false)
	h.ships("one", "1.0.0", "proj-1", "", joinPath)
	h.runsIngress("1.0.1")
	rollsBack := func(on bool) {
		h.docker.Mu.Lock()
		defer h.docker.Mu.Unlock()
		h.docker.Outcome = nil
		if on {
			h.docker.Outcome = func(image string) (string, string) {
				if strings.Contains(image, ingressApp) {
					return "rollback_completed", "task failed"
				}
				return "completed", ""
			}
		}
	}
	rollsBack(true)
	h.decommissions("one")

	other := func(version string) {
		h.spec(version, "routes: /one\n")
		h.announce(rel{app: "one", version: version, project: "proj-2", repo: "repo-other", repoName: "taken"})
	}
	other("2.0.0")
	d := h.deployments("one")[0]
	if h.docker.Service("dev-one") != nil || d.Status != "QUEUED" || !strings.Contains(deref(d.Detail), "the public ingress still serves the application one of the project proj-1") {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
	h.e.RetryRedeploys(h.ctx)
	h.drain()
	if h.docker.Service("dev-one") != nil {
		t.Fatal("deployed while the ingress still names it")
	}
	// Once the ingress has the new table, it goes on by itself.
	rollsBack(false)
	at := time.Now().Add(time.Hour)
	h.e.PublicIngress.SetClock(func() time.Time { return at })
	h.ticks(&at, 2*time.Minute)
	h.e.RetryRedeploys(h.ctx)
	h.drain()
	if d := h.deployments("one")[0]; d.Status != "ACTIVE" {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
}

func TestTheOwnRepositoryDeploysANameTheIngressServes(t *testing.T) {
	h := newIngressHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", joinPath)
	h.runsIngress("1.0.1")
	h.ships("one", "1.0.2", "proj-1", "", joinPath)
	if d := h.deployments("one")[0]; d.Status != "ACTIVE" {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
	// An ingress that cannot be read holds up only a name that another repository had.
	h.docker.SetScript(func(args []string) (swarmRes, bool) {
		return failRes("away"), len(args) > 4 && args[1] == "inspect" && strings.Contains(args[3], "ContainerSpec.Env") && args[4] == ingressService
	})
	h.ships("one", "1.0.3", "proj-1", "", joinPath)
	if d := h.deployments("one")[0]; d.Status != "ACTIVE" {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
	h.decommissions("one")
	h.spec("2.0.0", "routes: /one\n")
	h.announce(rel{app: "one", version: "2.0.0", project: "proj-1", repo: "repo-other", repoName: "taken"})
	if d := h.deployments("one")[0]; d.Status != "QUEUED" || !strings.Contains(deref(d.Detail), "is not known") || h.docker.Service("dev-one") != nil {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
}

// L2: what is taken away is taken away at once.
func TestARemovalIsRolledOutAtOnceAndRetriedSoon(t *testing.T) {
	h := newIngressHarness(t)
	at := time.Now()
	h.e.PublicIngress.SetClock(func() time.Time { return at })
	h.ships("one", "1.0.0", "proj-1", "", joinPath+"  - https: /more\n")
	h.runsIngress("1.0.1")
	still := func(target string) bool {
		t.Helper()
		e := h.endpoint("one", target)
		return e.StillServed != nil && *e.StillServed
	}
	if still("/join") || still("/more") {
		t.Fatal("an approved endpoint is still served")
	}

	n := len(h.deployments(ingressApp))
	e, err := h.e.Endpoints.Decide(h.ctx, h.endpoint("one", "/join").ID, false, "alice")
	if err != nil || e.StillServed == nil || !*e.StillServed || still("/more") {
		t.Fatalf("%+v %v", h.listed(), err)
	}
	h.e.Enqueue(h.e.SettleAnswer)
	h.drain()
	if n = len(h.deployments(ingressApp)) - n; n != 1 {
		t.Fatalf("%d deployments at once", n)
	}
	h.ingressIsActive()
	if still("/join") || strings.Contains(h.handed(ingressService, domain.EnvPublicEndpointTable), `"/join"`) {
		t.Fatal("still served")
	}

	// A rollout that fails is tried again soon, and less and less often. A retired application has no
	// endpoint any more, and is listed all the same while its path is served.
	h.docker.Mu.Lock()
	h.docker.Outcome = func(string) (string, string) { return "rollback_completed", "task failed" }
	h.docker.Mu.Unlock()
	h.decommissions("one")
	if n := h.ticks(&at, 4*time.Minute); n != 2 { // after one and three minutes, beside the first one
		t.Fatalf("%d deployments in 4 minutes", n)
	}
	if e := h.endpoint("one", "/more"); !still("/more") || e.ProjectSlug != "proj-1" || e.Deployed || !strings.Contains(deref(e.Refused), "still served") {
		t.Fatalf("%+v", e)
	}
	if n := h.ticks(&at, 3*time.Hour); n > 10 {
		t.Fatalf("%d more deployments in 3 hours", n)
	}
	h.docker.Mu.Lock()
	h.docker.Outcome = nil
	h.docker.Mu.Unlock()
	h.ticks(&at, time.Hour)
	for _, e := range h.listed().Endpoints {
		if e.ApplicationName == "one" && (e.Target != "/join" || still("/join")) { // the refusal is kept
			t.Fatalf("%+v", e)
		}
	}
}

// L3: a parent path serves what is below it.
func TestAnAnswerSaysWhenAParentServesThePath(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", "  - https: /a\n")
	h.ships("one", "1.0.1", "proj-1", "", "  - https: /a\n  - https: /a/b\n    cookies: [state]\n")
	e, err := h.e.Endpoints.Decide(h.ctx, h.endpoint("one", "/a/b").ID, false, "alice")
	if err != nil || !strings.Contains(deref(e.Note), "/a is public and serves /a/b too") {
		t.Fatalf("%+v %v", e, err)
	}
	// The other way round: the parent is approved after the refusal.
	if e, err = h.e.Endpoints.Decide(h.ctx, h.endpoint("one", "/a").ID, false, "alice"); err != nil || e.Note != nil {
		t.Fatalf("%+v %v", e, err)
	}
	if e := h.endpoint("one", "/a/b"); e.Note != nil {
		t.Fatalf("%s", *e.Note)
	}
	e, err = h.e.Endpoints.Decide(h.ctx, h.endpoint("one", "/a").ID, true, "alice")
	if err != nil || !strings.Contains(deref(e.Note), "it serves /a/b too, which is refused") {
		t.Fatalf("%+v %v", e, err)
	}
}

// L6: the list shows where a port leads.
func TestTheContainerPortIsShown(t *testing.T) {
	h := newHarness(t)
	shows := func(want int) {
		t.Helper()
		if e := h.endpoint("one", "27812/udp"); e.ContainerPort == nil || *e.ContainerPort != want {
			t.Fatalf("%+v", e)
		}
	}
	h.ships("one", "1.0.0", "proj-1", opens, "")
	shows(51820)
	// Another container port is the same endpoint.
	h.ships("one", "1.0.1", "proj-1", "publishes: 27812:51821/udp\n", portEntry)
	if d := h.deployments("one")[0]; d.Status != "ACTIVE" {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
	shows(51821)
}

// One environment string has a limit, and an ingress that cannot be started serves nobody.
func TestAPathThatMakesTheTableTooLargeIsNotServed(t *testing.T) {
	h := newIngressHarness(t)
	h.runsIngress("1.0.0")
	for i := range 16 {
		app := fmt.Sprintf("app-%02d", 15-i) // the first ones by name come last
		var entries strings.Builder
		for j := range 32 {
			fmt.Fprintf(&entries, "  - https: /%s/%02d/%s\n", app, j, strings.Repeat("x", 180))
		}
		h.ships(app, "1.1."+fmt.Sprint(i), "proj-1", "", entries.String())
		h.wantActive(app, "")
	}
	left := func() (out []endpoints.Shown) {
		for _, e := range h.listed().Endpoints {
			if e.Kind == apigen.DeclaredEndpointKindHttps.String() && e.Refused != nil {
				if !strings.Contains(*e.Refused, "too large") || e.State != apigen.DeclaredEndpointStateAllowed {
					t.Fatalf("%+v", e)
				}
				out = append(out, e)
			}
		}
		return out
	}
	first := left()
	if len(first) == 0 {
		t.Fatal("all of them fit")
	}
	for _, e := range first {
		if e.ApplicationName > "app-03" {
			t.Fatalf("%s %s was public before the others", e.ApplicationName, e.Target)
		}
	}
	h.e.Endpoints.Reconcile(h.ctx)
	if again := left(); len(again) != len(first) || again[0].ID != first[0].ID {
		t.Fatalf("%d, then %d do not fit", len(first), len(again))
	}
	h.ingress("1.0.1")
	h.ingressIsActive()
	if got := len(domain.EnvPublicEndpointTable + "=" + h.handed(ingressService, domain.EnvPublicEndpointTable)); got >= 128<<10 || got < 127<<10 {
		t.Fatalf("%d bytes, %d do not fit", got, len(first))
	}

	// However it came to be, a table that is too large is handed to nobody.
	many := make([]endpoints.Shown, 700)
	for i := range many {
		many[i] = endpoints.Shown{EnvironmentName: "dev", ProjectSlug: "proj-1", ApplicationName: "one", Target: fmt.Sprintf("/%03d%s", i, strings.Repeat("x", 190))}
	}
	h.e.PublicIngress = &publicingress.Service{Pool: h.pool, Projects: h.e.ProjectDirectory, Domain: "wohlben.eu", Driver: h.driver, Log: discardLog,
		Served: servedOf(many), QueueRedeploy: h.e.QueueRedeployLive}
	before := len(h.applied(ingressService))
	h.ingress("1.0.2")
	if d := h.deployments(ingressApp)[0]; d.Status != "FAILED" || !strings.Contains(deref(d.Detail), "too large") || len(h.applied(ingressService)) != before {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
	at := time.Now()
	if n := h.ticks(&at, time.Hour); n != 0 {
		t.Fatalf("%d deployments with a table that cannot be handed", n)
	}
}

// L5: 0443 is 443, and was another port to every check.
func TestAnOddlySpelledPortIsRefused(t *testing.T) {
	for _, odd := range []string{"0443:8443", "+443:8443", "443:08443", "443:+8443"} {
		h := newHarness(t)
		h.ships("one", "1.0.0", "proj-1", "publishes: "+odd+"\n", "")
		if h.docker.Service("dev-one") != nil || len(h.listed().Endpoints) != 0 {
			t.Fatalf("%s: %+v", odd, h.listed())
		}
		if _, err := spec.Parse("application: one\npublishes: "+odd+"\n", "deployments.yml"); err == nil {
			t.Fatalf("%s is accepted", odd)
		}
	}
}

func servedOf(list []endpoints.Shown) func(context.Context) ([]endpoints.Shown, error) {
	return func(context.Context) ([]endpoints.Shown, error) { return list, nil }
}
