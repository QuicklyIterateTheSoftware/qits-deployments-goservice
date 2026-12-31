package deploy

// What an independent security review of the public endpoints found (qits-4985). Each test failed
// before its fix.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicedge"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

// M1: a port that another service gets during the image pull. The second check, right before a service
// is changed, is what sees it.
func (h *harness) takesThePortDuringThePull() {
	h.docker.SetScript(func(args []string) (swarmRes, bool) {
		if args[0] == "pull" {
			h.docker.Put("elsewhere", &fakeSvc{Ports: []string{tunnelPort}})
		}
		return swarmRes{}, false
	})
}

func TestAPortTakenDuringADeploymentIsNotOpened(t *testing.T) {
	h := newHarness(t)
	h.takesThePortDuringThePull()
	h.ships("one", "1.0.0", "proj-1", opens, "")
	d := h.deployments("one")[0]
	if h.docker.Service("dev-one") != nil || d.Status != "FAILED" || !strings.Contains(deref(d.Detail), "27812/udp is already published by the service elsewhere") ||
		!strings.Contains(deref(d.Detail), "no service was changed") {
		t.Fatalf("%v %s %s", h.docker.Service("dev-one"), d.Status, deref(d.Detail))
	}
}

// The predecessor of a rename keeps running when its successor cannot have its port.
func TestAPortTakenDuringARenameLeavesThePredecessor(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", "")
	h.spec("1.0.1", "application: successor\nrenamed_from: one\n"+opens)
	h.takesThePortDuringThePull()
	h.docker.ResetCalls()
	h.announce(rel{app: "one", version: "1.0.1", project: "proj-1"})
	mustContain(t, deref(h.deployments("successor")[0].Detail), "no service was changed")
	if h.docker.Service("dev-successor") != nil || h.docker.Service("dev-one").Replicas != 1 || len(h.docker.CallsLike("service", "scale")) != 0 || len(h.docker.CallsLike("service", "update")) != 0 {
		t.Fatalf("%+v %v", h.docker.Service("dev-one"), h.docker.Calls)
	}
}

// decommissions retires app as an operator does.
func (h *harness) decommissions(app string) {
	h.t.Helper()
	if _, err := h.e.Retire(h.ctx, h.env.ID+":"+app, nil, "alice"); err != nil {
		h.t.Fatal(err)
	}
	h.drain()
	h.e.Artifacts = nil
	if _, err := h.e.Decommission(h.ctx, h.env.ID+":"+app, nil, nil, "alice"); err != nil {
		h.t.Fatal(err)
	}
}

// L1: the ingress admits a service by its certificate, so a name that another repository had is free.
func TestTheNameOfARetiredApplicationIsReusedWithoutWaiting(t *testing.T) {
	h := newIngressHarness(t)
	h.seedProject("proj-2", "proj-2", false)
	h.ships("one", "1.0.0", "proj-1", "", joinPath)
	h.runsIngress("1.0.1")
	h.decommissions("one")
	h.spec("2.0.0", "routes: /one\n")
	h.announce(rel{app: "one", version: "2.0.0", project: "proj-2", repo: "repo-other", repoName: "taken"})
	if d := h.deployments("one")[0]; d.Status != "ACTIVE" || deref(d.Version) != "2.0.0" {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
}

// L2: the list says what the ingress still serves, by its own answer.
func TestTheListSaysWhichPathsAreStillLive(t *testing.T) {
	h := newIngressHarness(t)
	var live []string // "<application> <path>" on the host of proj-1
	var away error
	edge := &publicedge.Service{Declared: h.e.Endpoints.PlatformPaths, Running: h.e.PublicIngress.Running, Domain: "wohlben.eu", Log: discardLog}
	edge.SetAsk(func(context.Context, string) ([]byte, error) {
		paths := []map[string]any{{"host": "proj-1.public.wohlben.eu", "path": "/remembered", "principal": "application:one", "live": false}}
		for _, l := range live {
			app, path, _ := strings.Cut(l, " ")
			paths = append(paths, map[string]any{"host": "proj-1.public.wohlben.eu", "path": path, "principal": "application:" + app, "live": true})
		}
		raw, err := json.Marshal(map[string]any{"startedAt": time.Now(), "paths": paths})
		return raw, errors.Join(err, away)
	})
	h.e.Endpoints.Live = edge.Live
	// wants is the paths of the list, each with what stillServed is.
	wants := func(want string) {
		t.Helper()
		edge.Poll(h.ctx)
		var got []string
		for _, e := range h.listed().Endpoints {
			still := "unknown"
			if e.StillServed != nil {
				still = fmt.Sprint(*e.StillServed)
			}
			if e.Kind == apigen.DeclaredEndpointKindHttps.String() {
				got = append(got, e.ApplicationName+" "+e.Target+" "+still)
			} else if e.StillServed != nil {
				t.Fatalf("a port is %s", still)
			}
		}
		if got := strings.Join(got, ", "); got != want {
			t.Fatalf("%s, want %s", got, want)
		}
	}
	h.setCookieLimit(1)
	if err := store.New(h.pool).SetPublicIngressNode(h.ctx, ""); err != nil {
		t.Fatal(err)
	}
	h.ships("one", "1.0.0", "proj-1", "", joinPath+"  - https: /more\n"+closedPath)
	wants("one /closed unknown, one /join unknown, one /more unknown") // no ingress
	if err := store.New(h.pool).SetPublicIngressNode(h.ctx, "edge-eu"); err != nil {
		t.Fatal(err)
	}
	h.runsIngress("1.0.1")
	live = []string{"one /join", "one /more"}
	wants("one /closed false, one /join false, one /more false")
	live = append(live, "one /closed") // refused, and live all the same
	wants("one /closed true, one /join false, one /more false")

	// The path with other cookies is another endpoint, and served.
	h.ships("one", "1.0.2", "proj-1", "", "  - https: /more\n    cookies: [state]\n")
	live = []string{"one /join", "one /more"}
	wants("one /more false, one /join true")
	if e := h.endpoint("one", "/join"); e.State != apigen.DeclaredEndpointStateUndeclared || e.ID != "served:proj-1:/join" || e.EnvironmentName != "dev" || e.ProjectSlug != "proj-1" ||
		e.Deployed || e.DeclaredAt != nil || !strings.Contains(deref(e.Refused), "still live") {
		t.Fatalf("%+v", e)
	}
	live = []string{"two /more"} // another application's
	wants("one /more false, two /more true")

	away = errors.New("no route")
	wants("one /more unknown")
	away, live = nil, nil
	wants("one /more false")
}

// L3: a parent path serves what is below it.
func TestTheListSaysWhenAParentServesThePath(t *testing.T) {
	h := newHarness(t)
	h.setCookieLimit(0)
	h.ships("one", "1.0.0", "proj-1", "", "  - https: /a\n  - https: /a/b\n    cookies: [state]\n")
	h.wantHas("one /a")
	mustContain(t, deref(h.endpoint("one", "/a/b").Note), "/a is public and serves /a/b too")
	mustContain(t, deref(h.endpoint("one", "/a").Note), "it serves /a/b too, which is refused")
	// Once there is room, there is nothing to say.
	h.setCookieLimit(31)
	h.e.Endpoints.Reconcile(h.ctx)
	h.wantHas("one /a, one /a/b")
	for _, target := range []string{"/a", "/a/b"} {
		if e := h.endpoint("one", target); e.Note != nil {
			t.Fatalf("%s", *e.Note)
		}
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
	h.ships("one", "1.0.1", "proj-1", "update_order: stop-first\npublishes: 27812:51821/udp\n", portEntry)
	if d := h.deployments("one")[0]; d.Status != "ACTIVE" {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
	shows(51821)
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
