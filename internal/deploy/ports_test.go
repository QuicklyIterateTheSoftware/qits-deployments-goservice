package deploy

// qits-5069: the published ports of a running service follow its deployed release.

import (
	"slices"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
)

const tunnelPort = "27812:51820/udp/host"

func (h *harness) wantPorts(service string, want ...string) {
	h.t.Helper()
	if got := h.docker.Service(service).Ports; !slices.Equal(got, want) {
		h.t.Fatalf("%s publishes %v, want %v", service, got, want)
	}
}

// opensPort deploys one 1.0.0 with the port 27812/udp.
func opensPort(t *testing.T) *harness {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", opens, "")
	h.wantPorts("dev-one", tunnelPort)
	return h
}

func TestAReleaseThatDropsAPortClosesIt(t *testing.T) {
	h := opensPort(t)
	h.ships("one", "1.0.1", "proj-1", "", "")
	if d := h.deployments("one")[0]; d.Status != "ACTIVE" {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
	h.wantPorts("dev-one")
	if len(h.listed().Endpoints) != 0 {
		t.Fatalf("%+v", h.listed().Endpoints)
	}
	if n := len(h.docker.CallsLike("service", "create")); n != 1 {
		t.Fatalf("created %d times", n)
	}
}

func TestAReleaseThatAddsAPortOpensIt(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", "")
	h.ships("one", "1.0.1", "proj-1", opens, "")
	h.wantPorts("dev-one", tunnelPort)

	// Another port beside it leaves it alone, and another container port moves it.
	h.ships("one", "1.0.2", "proj-1", "update_order: stop-first\npublishes: 27812:51820/udp, 27813:1/tcp\n", "")
	h.wantPorts("dev-one", tunnelPort, "27813:1/tcp/host")
	last := h.applied("dev-one")
	if got := argsAfter(last[len(last)-1], "--publish"); !slices.Equal(got, []string{"published=27812,target=51820,protocol=udp,mode=host", "published=27813,target=1,protocol=tcp,mode=host"}) {
		t.Fatalf("%v", got)
	}
	h.ships("one", "1.0.3", "proj-1", "update_order: stop-first\npublishes: 27812:51821/udp\n", "")
	h.wantPorts("dev-one", "27812:51821/udp/host")
	h.ships("one", "1.0.4", "proj-1", "publishes: 27812:51821/udp\npublish_mode: ingress\n", "")
	h.wantPorts("dev-one", "27812:51821/udp/ingress")
}

func TestOneOfTwoPortsOfAContainerPortIsClosed(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", "update_order: stop-first\npublishes: 27812:1/tcp, 27813:1/tcp\n", "")
	h.wantPorts("dev-one", "27812:1/tcp/host", "27813:1/tcp/host")
	h.ships("one", "1.0.1", "proj-1", "update_order: stop-first\npublishes: 27813:1/tcp\n", "")
	h.wantPorts("dev-one", "27813:1/tcp/host")
}

// A port that swarm rolls back to stays: it is that of the release that runs.
func TestAFailedReleaseLeavesThePortsOfTheRunningOne(t *testing.T) {
	h := opensPort(t)
	h.docker.Mu.Lock()
	h.docker.Outcome = func(string) (string, string) { return "rollback_completed", "task failed" }
	h.docker.Mu.Unlock()
	h.ships("one", "1.0.1", "proj-1", "", "")
	h.wantPorts("dev-one", tunnelPort)
	h.wantState("one", "27812/udp", apigen.DeclaredEndpointStateAllowed)
}

func TestNoPortIsTakenWhileItIsNotKnownWhoHasIt(t *testing.T) {
	h := opensPort(t)
	h.nodes.Set(func() { h.nodes.Stale = true })
	h.docker.ResetCalls()
	h.ships("one", "1.0.1", "proj-1", opens, "")
	if d := h.deployments("one")[0]; d.Status == "ACTIVE" {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
	if got := h.applied("dev-one"); len(got) != 0 {
		t.Fatalf("%v", got)
	}
}

// A service that the deployer left open before qits-5069 carries the fingerprint of the release that
// dropped the port, and is applied all the same.
func TestAPortLeftOpenBeforeIsShownAndClosedByTheNextDeployment(t *testing.T) {
	h := newHarness(t)
	h.docker.Mu.Lock()
	h.docker.Digests["registry.qits.wohlben.eu/qits/one:1.0.0"] = "registry.qits.wohlben.eu/qits/one@sha256:1"
	h.docker.Mu.Unlock()
	h.ships("one", "1.0.0", "proj-1", "", "")
	h.docker.Service("dev-one").Ports = []string{tunnelPort}
	h.docker.Put("elsewhere", &fakeSvc{Ports: []string{"9000:9000/tcp/ingress"}})

	list := h.listed()
	if len(list.Endpoints) != 2 || !list.OpenPortsKnown {
		t.Fatalf("%+v", list)
	}
	one, other := h.endpoint("one", "27812/udp"), h.endpoint("elsewhere", "9000/tcp")
	if one.EnvironmentName != "dev" || one.Deployed || one.Open == nil || !*one.Open || one.State != apigen.DeclaredEndpointStateUndeclared || !strings.Contains(deref(one.Refused), "no deployed release publishes it") {
		t.Fatalf("%+v", one)
	}
	if other.EnvironmentName != "" || !*other.Open {
		t.Fatalf("%+v", other)
	}

	if _, err := h.e.Redeploy(h.ctx, h.env.ID+":one"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	h.wantPorts("dev-one")
}

func TestTheListSaysWhenDockerDoesNotAnswer(t *testing.T) {
	h := opensPort(t)
	if e := h.endpoint("one", "27812/udp"); e.Open == nil || !*e.Open {
		t.Fatalf("%+v", e)
	}
	h.docker.SetScript(func(args []string) (swarmRes, bool) { return failRes("away"), args[1] == "ls" })
	if list := h.listed(); list.OpenPortsKnown || len(list.Endpoints) != 1 || list.Endpoints[0].Open != nil {
		t.Fatalf("%+v", list)
	}
}

// The deployer's own update follows its release too.
func TestTheDeployersOwnPortsFollowItsRelease(t *testing.T) {
	h := newHarness(t)
	h.docker.Put(h.docker.Self, &fakeSvc{Ports: []string{tunnelPort}, Labels: map[string]string{domain.LabelAppName: "qits-deployments-goservice", domain.LabelEnvironment: h.env.ID}})
	h.spec("1.0.1", "")
	h.announce(rel{app: "qits-deployments-goservice", version: "1.0.1"})
	h.wantPorts(h.docker.Self)
}

func TestOnlyThePortsOfTheServiceThatIsNotKnownAreNot(t *testing.T) {
	h := opensPort(t)
	h.docker.Put("dev-dark", &fakeSvc{Tasks: "Running", Unknown: true, Labels: map[string]string{domain.LabelApplication: h.env.ID + ":dark"}})
	if list := h.listed(); list.OpenPortsKnown || len(list.Endpoints) != 1 || list.Endpoints[0].Open == nil || !*list.Endpoints[0].Open {
		t.Fatalf("%+v", list)
	}
	h.docker.Mu.Lock()
	h.docker.Services["dev-one"].Unknown = true
	h.docker.Mu.Unlock()
	if list := h.listed(); list.OpenPortsKnown || len(list.Endpoints) != 1 || list.Endpoints[0].Open != nil {
		t.Fatalf("%+v", list)
	}
}
