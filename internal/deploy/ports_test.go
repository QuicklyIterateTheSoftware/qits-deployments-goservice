package deploy

// qits-5069: the published ports of a running service follow its deployed release.

import (
	"slices"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
)

const tunnelPort = "27812:51820/udp/host"

func (h *harness) wantPorts(service string, want ...string) {
	h.t.Helper()
	if got := h.docker.svc(service).Ports; !slices.Equal(got, want) {
		h.t.Fatalf("%s publishes %v, want %v", service, got, want)
	}
}

// opensPort deploys one 1.0.0 with the approved port 27812/udp.
func opensPort(t *testing.T) *harness {
	h := newHarness(t)
	h.declares("one", "1.0.0", "proj-1", opens, "")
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
	if n := len(h.docker.callsLike("service", "create")); n != 1 {
		t.Fatalf("created %d times", n)
	}
}

func TestAReleaseThatAddsAnApprovedPortOpensIt(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", "")
	h.ships("one", "1.0.1", "proj-1", opens, "")
	h.heldRequest("one")
	h.wantPorts("dev-one")
	h.answer("one", "27812/udp", true)
	h.wantPorts("dev-one", tunnelPort)

	// Another port beside it leaves it alone, and another container port moves it.
	h.ships("one", "1.0.2", "proj-1", "publishes: 27812:51820/udp, 27813:1/tcp\n", "")
	h.answer("one", "27813/tcp", true)
	h.wantPorts("dev-one", tunnelPort, "27813:1/tcp/host")
	last := h.applied("dev-one")
	if argv := last[len(last)-1]; slices.Contains(argv, "--publish-rm") || argAfter(argv, "--publish-add") != "published=27813,target=1,protocol=tcp,mode=host" {
		t.Fatalf("%v", argv)
	}
	h.ships("one", "1.0.3", "proj-1", "publishes: 27812:51821/udp\n", "")
	h.wantPorts("dev-one", "27812:51821/udp/host")
	h.ships("one", "1.0.4", "proj-1", "publishes: 27812:51821/udp\npublish_mode: ingress\n", "")
	h.wantPorts("dev-one", "27812:51821/udp/ingress")
}

// docker removes a published port by its container port, so it cannot take one of two that share it.
func TestOneOfTwoPortsOfAContainerPortIsClosed(t *testing.T) {
	h := newHarness(t)
	h.declares("one", "1.0.0", "proj-1", "publishes: 27812:1/tcp, 27813:1/tcp\n", "")
	h.wantPorts("dev-one", "27812:1/tcp/host", "27813:1/tcp/host")
	h.ships("one", "1.0.1", "proj-1", "publishes: 27813:1/tcp\n", "")
	h.wantPorts("dev-one", "27813:1/tcp/host")
}

func TestARefusalClosesAnOpenPort(t *testing.T) {
	h := opensPort(t)
	h.answer("one", "27812/udp", false)
	h.wantPorts("dev-one")
	if e := h.endpoint("one", "27812/udp"); e.State != endpoints.Refused || !e.Deployed || e.Open == nil || *e.Open {
		t.Fatalf("%+v", e)
	}
	if d := h.deployments("one"); len(d) != 1 || d[0].Status != "ACTIVE" {
		t.Fatalf("%+v", d)
	}
	h.docker.resetCalls()
	h.e.SettlePortHolds(h.ctx)
	if got := h.docker.callsLike("service", "update"); len(got) != 0 {
		t.Fatalf("closed again: %v", got)
	}

	// Neither a redeploy nor the next release opens it.
	if _, err := h.e.Redeploy(h.ctx, h.env.ID+":one"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	mustContain(t, deref(h.deployments("one")[0].Detail), "it publishes a port that a person refused: 27812/udp was refused by alice")
	h.ships("one", "1.0.1", "proj-1", opens, "")
	h.wantPorts("dev-one")

	// Approved again it opens with the next deployment, although nothing else has changed.
	h.docker.mu.Lock()
	h.docker.digests["registry.qits.wohlben.eu/qits/one:1.0.0"] = "registry.qits.wohlben.eu/qits/one@sha256:1"
	h.docker.mu.Unlock()
	h.answer("one", "27812/udp", true)
	h.wantPorts("dev-one")
	if _, err := h.e.Redeploy(h.ctx, h.env.ID+":one"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	h.wantPorts("dev-one", tunnelPort)
}

// The close is an update like any other to swarm: with a rollback on failure, a task that does not
// start would open the port again.
func TestSwarmsRollbackDoesNotReopenARefusedPort(t *testing.T) {
	h := opensPort(t)
	rollsBack := func(string) (string, string) { return "rollback_completed", "task failed" }
	h.docker.mu.Lock()
	h.docker.outcome = rollsBack
	h.docker.mu.Unlock()
	h.answer("one", "27812/udp", false)
	h.wantPorts("dev-one")

	// The release after it fails, and swarm puts back the closed service.
	h.ships("one", "1.0.1", "proj-1", "", "")
	if d := h.deployments("one")[0]; d.Status != "ROLLED_BACK" {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
	h.wantPorts("dev-one")
}

// Refused while a release that drops the port rolls out, the port comes back with swarm's rollback
// and is closed as soon as that is known.
func TestAPortRefusedDuringARolloutThatRollsBackIsClosed(t *testing.T) {
	h := opensPort(t)
	id := h.endpoint("one", "27812/udp").ID
	h.docker.mu.Lock()
	h.docker.outcome = func(string) (string, string) { return "rollback_completed", "task failed" }
	h.docker.mu.Unlock()
	refused := false
	h.docker.setScript(func(args []string) (swarmRes, bool) {
		if !refused && len(args) > 3 && args[1] == "update" && slices.Contains(args, "--image") {
			refused = true
			if _, err := h.e.Endpoints.Decide(h.ctx, id, false, "alice"); err != nil {
				t.Error(err)
			}
		}
		return swarmRes{}, false
	})
	h.ships("one", "1.0.1", "proj-1", "", "")
	if d := h.deployments("one")[0]; d.Status != "ROLLED_BACK" || !refused {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
	h.wantPorts("dev-one")
}

// A port that swarm rolls back to without a refusal stays: it is that of the release that runs.
func TestAFailedReleaseLeavesThePortsOfTheRunningOne(t *testing.T) {
	h := opensPort(t)
	h.docker.mu.Lock()
	h.docker.outcome = func(string) (string, string) { return "rollback_completed", "task failed" }
	h.docker.mu.Unlock()
	h.ships("one", "1.0.1", "proj-1", "", "")
	h.wantPorts("dev-one", tunnelPort)
	h.wantState("one", "27812/udp", endpoints.Approved)
}

func TestAServiceWhosePortsCannotBeReadIsNotChanged(t *testing.T) {
	h := opensPort(t)
	h.docker.setScript(func(args []string) (swarmRes, bool) {
		if len(args) == 5 && strings.Contains(args[3], "EndpointSpec") && args[4] == "dev-one" && !strings.Contains(args[3], ".Spec.Name") {
			return failRes("docker is away"), true
		}
		return swarmRes{}, false
	})
	h.docker.resetCalls()
	h.ships("one", "1.0.1", "proj-1", "", "")
	if d := h.deployments("one")[0]; d.Status != "FAILED" || !strings.Contains(deref(d.Detail), "published ports of the live service dev-one could not be read") {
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
	h.docker.mu.Lock()
	h.docker.digests["registry.qits.wohlben.eu/qits/one:1.0.0"] = "registry.qits.wohlben.eu/qits/one@sha256:1"
	h.docker.mu.Unlock()
	h.ships("one", "1.0.0", "proj-1", "", "")
	h.docker.svc("dev-one").Ports = []string{tunnelPort}
	h.docker.put("elsewhere", &fakeSvc{Ports: []string{"9000:9000/tcp/ingress"}})

	list := h.listed()
	if len(list.Endpoints) != 2 || !list.OpenPortsKnown {
		t.Fatalf("%+v", list)
	}
	one, other := h.endpoint("one", "27812/udp"), h.endpoint("elsewhere", "9000/tcp")
	if one.EnvironmentName != "dev" || one.Deployed || one.Open == nil || !*one.Open || one.State != endpoints.Waiting || !strings.Contains(deref(one.Refused), "no deployed release publishes it") {
		t.Fatalf("%+v", one)
	}
	if other.EnvironmentName != "" || !*other.Open {
		t.Fatalf("%+v", other)
	}
	if _, err := h.e.Endpoints.Decide(h.ctx, one.ID, false, "alice"); statusOf(t, err) != 409 {
		t.Fatal(err)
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
	h.docker.setScript(func(args []string) (swarmRes, bool) { return failRes("away"), args[1] == "ls" })
	if list := h.listed(); list.OpenPortsKnown || len(list.Endpoints) != 1 || list.Endpoints[0].Open != nil {
		t.Fatalf("%+v", list)
	}
}

// The deployer's own update follows its release too.
func TestTheDeployersOwnPortsFollowItsRelease(t *testing.T) {
	h := newHarness(t)
	h.docker.put(h.docker.self, &fakeSvc{Ports: []string{tunnelPort}, Labels: map[string]string{domain.LabelAppName: "qits-deployments-goservice", domain.LabelEnvironment: h.env.ID}})
	h.spec("1.0.1", "")
	h.announce(rel{app: "qits-deployments-goservice", version: "1.0.1"})
	h.wantPorts(h.docker.self)
}

// Refused after the last check, while the service is being created, a port is closed when the
// deployment is done.
func TestAPortRefusedWhileItsServiceIsCreatedIsClosed(t *testing.T) {
	h := newHarness(t)
	h.ships("one", "1.0.0", "proj-1", opens, "")
	id := h.endpoint("one", "27812/udp").ID
	h.docker.setScript(func(args []string) (swarmRes, bool) {
		if len(args) > 1 && args[1] == "create" {
			if _, err := h.e.Endpoints.Decide(h.ctx, id, false, "alice"); err != nil {
				t.Error(err)
			}
		}
		return swarmRes{}, false
	})
	h.answer("one", "27812/udp", true)
	h.wantPorts("dev-one")
}
