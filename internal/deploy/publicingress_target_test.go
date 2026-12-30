package deploy

// qits-5017: the public hosts point to the public name of the node that the ingress runs on.

import (
	"slices"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm/swarmtest"
)

const platformHost = "node.wohlben.eu"

func publicName(node string) string { return "public." + node + ".nodes.wohlben.eu" }

func TestThePublicHostsFollowTheIngress(t *testing.T) {
	h := newIngressHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", joinPath)
	h.runsIngress("1.0.1")
	var answering []string
	h.e.PublicIngress.SetDial(func(name, host string) bool {
		if host != "proj-1.public.wohlben.eu" {
			t.Errorf("asked for %s", host)
		}
		return slices.Contains(answering, name)
	})
	tasks := func(lines string) {
		wanted := []swarmtest.Task{}
		for line := range strings.Lines(lines) {
			f := strings.Fields(line)
			wanted = append(wanted, swarmtest.Task{Node: f[0], State: f[1]})
		}
		h.docker.Mu.Lock()
		h.docker.Services[ingressService].Wanted = wanted
		h.docker.Mu.Unlock()
	}
	const first, second = "Host-1 running\n", "host-2 running\n"
	for _, c := range []struct {
		what, tasks string
		answering   []string
		want        string
	}{
		{"the node's name is not there yet", first, []string{platformHost}, platformHost},
		{"the ingress is dark", first, nil, platformHost},
		{"the node's name is there", first, []string{platformHost, publicName("host-1")}, publicName("host-1")},
		{"the ingress is dark again", first, nil, publicName("host-1")},
		{"its task is not known", "", []string{platformHost, publicName("host-1")}, publicName("host-1")},
		{"two tasks", first + second, []string{publicName("host-1"), publicName("host-2")}, publicName("host-1")},
		{"another node, whose name is not there yet", second, []string{publicName("host-1")}, publicName("host-1")},
		{"another node", second, []string{publicName("host-2")}, publicName("host-2")},
		{"the public address was taken away", second, []string{platformHost}, platformHost},
		{"a name that is no label", "host_3 running\n", []string{publicName("host_3")}, platformHost},
		{"a task that starts", "host-2 starting\n", []string{publicName("host-2")}, platformHost},
	} {
		tasks(c.tasks)
		answering = c.answering
		if err := h.e.PublicIngress.CheckTarget(h.ctx); err != nil {
			t.Fatalf("%s: %v", c.what, err)
		}
		if got := h.publicNames("public"); got != "proj-1 public "+c.want {
			t.Fatalf("%s: %s, want %s", c.what, got, c.want)
		}
	}

	// The ingress comes back between two questions: it has not left the name.
	tasks(first)
	answering = []string{publicName("host-1")}
	if err := h.e.PublicIngress.CheckTarget(h.ctx); err != nil {
		t.Fatal(err)
	}
	times := 0
	h.e.PublicIngress.SetDial(func(string, string) bool { times++; return times > 1 })
	if err := h.e.PublicIngress.CheckTarget(h.ctx); err != nil {
		t.Fatal(err)
	}
	if got := h.publicNames("public"); got != "proj-1 public "+publicName("host-1") {
		t.Fatalf("%s", got)
	}
}

func TestAnIngressWithoutHostsIsNotAsked(t *testing.T) {
	h := newIngressHarness(t)
	h.runsIngress("1.0.0")
	h.e.PublicIngress.SetDial(func(name, _ string) bool { t.Errorf("asked at %s", name); return true })
	if err := h.e.PublicIngress.CheckTarget(h.ctx); err != nil {
		t.Fatal(err)
	}
}
