package deploy

// nodes-control keeps the host at which this deployer calls it (qits-5916), and what is no answer of it.

import (
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
)

// nodesFile is what the deployments.yml of the real nodes-control says of its names.
const nodesFile = "application: nodes-control\nhost: landing\nroutes: /nodes, /join\nexposure: private\ntls: wildcard\ningress: direct\n"

// nodesControl has nodes-control running at home in state, of a project that has environments or not.
func (h *harness) nodesControl(state homes.State, environments bool) {
	h.t.Helper()
	h.e.NodesControl = domain.Called{Service: "dev-nodes-control", Host: "nodes.wohlben.eu"}
	h.seedProject("p-nodes", "nodes", environments)
	h.certificate("A1", false)
	if state == homes.Nodes {
		h.atNodes("nodes-control")
	} else {
		h.secondHome()
		h.atDocker("nodes-control")
	}
	h.spec("2.0.0", nodesFile)
}

var nodesRelease = rel{app: "nodes-control", version: "2.0.0", project: "p-nodes"}

const saysFalse = "dev-nodes-control would serve dev.nodes.wohlben.eu, but qits-deployments and the agents call it at https://nodes.wohlben.eu: set `supports_environments: false`"

func TestNodesControlIsNotDeployedAwayFromItsHost(t *testing.T) {
	for _, state := range []homes.State{homes.Docker, homes.Nodes} {
		t.Run(string(state), func(t *testing.T) {
			h := newHarness(t)
			h.nodesControl(state, true)
			h.announce(nodesRelease)
			h.isNow("nodes-control", "2.0.0 FAILED")
			mustContain(t, deref(h.deployments("nodes-control")[0].Detail), saysFalse)
			h.nodesCalled()
			if wrote := h.writesOf("dev-nodes-control"); len(wrote) > 0 {
				t.Fatalf("docker was asked %q", wrote)
			}

			h.seedProject("p-nodes", "nodes", false) // as the refusal says
			h.spec("2.0.1", nodesFile)
			h.announce(rel{app: "nodes-control", version: "2.0.1", project: "p-nodes"})
			h.isNow("nodes-control", "2.0.1 ACTIVE")

			h.spec("3.0.0", strings.Replace(nodesFile, "landing", "control", 1))
			h.announce(rel{app: "nodes-control", version: "3.0.0", project: "p-nodes"})
			h.isNow("nodes-control", "3.0.0 FAILED")
			mustContain(t, deref(h.deployments("nodes-control")[0].Detail), "would serve control.nodes.wohlben.eu, but qits-deployments and the agents call it at https://nodes.wohlben.eu: correct `host` in its .config/qits/deployments.yml")

			// Another service of a project with environments has them in its name.
			h.seedProject("p-nodes", "nodes", true)
			h.spec("1.0.0", "host: other\n"+plain)
			h.announce(rel{app: "other", version: "1.0.0", project: "p-nodes"})
			h.isNow("other", "1.0.0 ACTIVE")
		})
	}
}

// The project changes while nodes-control has the request: that one has the right host, and its result counts.
func TestAProjectThatChangesMeanwhileDecidesNoRequest(t *testing.T) {
	h := newHarness(t)
	h.nodesControl(homes.Nodes, false)
	h.nodes.set(func() { h.nodes.outcome = nodescontrol.OutcomePending })
	h.announce(nodesRelease)
	h.isNow("nodes-control", "2.0.0 QUEUED")
	h.seedProject("p-nodes", "nodes", true)
	h.nodes.finish(h.homeOf("nodes-control").ID, nodescontrol.OutcomeHealthy)
	h.goOn()
	h.isNow("nodes-control", "2.0.0 ACTIVE")
	h.nodesCalled("PUT")
}

func TestAProjectEventTakesNoNameFromNodesControl(t *testing.T) {
	h := newHarness(t)
	h.nodesControl(homes.Nodes, false)
	h.announce(nodesRelease)
	h.isNow("nodes-control", "2.0.0 ACTIVE")
	source := h.source()
	source.NodesControl = h.e.NodesControl
	list := func() (string, error) {
		l, err := source.List(h.ctx, "nodes")
		if err != nil {
			return "", err
		}
		return l.Names[0].Name, nil
	}
	if name, err := list(); name != "@" {
		t.Fatalf("%q, %v", name, err)
	}
	h.seedProject("p-nodes", "nodes", true)
	if _, err := list(); err == nil || !strings.Contains(err.Error(), saysFalse) || !strings.Contains(err.Error(), "stay as they were") {
		t.Fatalf("%v", err)
	}
	h.nodesCalled("PUT") // the event itself changes no service
	h.seedProject("p-nodes", "nodes", false)
	if name, err := list(); name != "@" {
		t.Fatalf("%q, %v", name, err)
	}
}

// The results of another deployment are none of this one, also when nodes-control answers them.
func TestTheResultOfAnotherDeploymentIsNoVerdict(t *testing.T) {
	h := newHarness(t)
	h.atNodes("a")
	h.spec("1.0.1", plain)
	h.announce(rel{app: "a", version: "1.0.1"})
	h.nodes.set(func() { h.nodes.allOf = true })
	h.spec("2.0.0", plain)
	h.announce(rel{app: "a", version: "2.0.0"})
	h.isNow("a", "2.0.0 ACTIVE")
	h.nodesCalled("PUT", "PUT")
}

func TestA404ThatIsNotOfNodesControlFailsNothing(t *testing.T) {
	for _, times := range []int{1, 1000} {
		h := newHarness(t)
		h.atNodes("a")
		h.nodes.set(func() { h.nodes.foreign = times })
		h.spec("2.0.0", plain)
		h.announce(rel{app: "a", version: "2.0.0"})
		if times > 1 {
			h.isNow("a", "2.0.0 QUEUED")
			h.nodes.set(func() { h.nodes.foreign = 0 })
			h.goOn()
		}
		h.isNow("a", "2.0.0 ACTIVE")
		h.nodesCalled("PUT")
	}
}
