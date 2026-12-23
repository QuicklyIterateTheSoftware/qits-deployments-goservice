package swarm

import (
	"context"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

func portsJSON(ports ...string) scriptResult {
	return ok(`{"Mode":"vip","Ports":[` + strings.Join(ports, ",") + "]}\n")
}

const (
	hostUDP    = `{"Protocol":"udp","TargetPort":51820,"PublishedPort":27812,"PublishMode":"host"}`
	hostUDP2   = `{"Protocol":"udp","TargetPort":51820,"PublishedPort":27813,"PublishMode":"host"}`
	ingressTCP = `{"TargetPort":80,"PublishedPort":8080}`
)

// The mode is what docker removes a host port by: 51820/udp alone names an ingress one.
func TestClosePortStatesTheModeAndNeverRollsBack(t *testing.T) {
	r := newScript().on("service inspect --format "+portsFormat, portsJSON(hostUDP, ingressTCP))
	if err := newTestDriver(t, r).ClosePort(context.Background(), "dev-one", "27812/udp"); err != nil {
		t.Fatal(err)
	}
	want := "service update --detach --no-resolve-image --update-order stop-first --update-failure-action continue --label-rm " + domain.LabelSpecHash +
		" --publish-rm target=51820,protocol=udp,mode=host dev-one"
	if got := strings.Join(r.only(t, "service update"), " "); got != want {
		t.Fatalf("%s", got)
	}
}

func TestClosePortKeepsAnotherOfTheSameContainerPort(t *testing.T) {
	r := newScript().on("service inspect --format "+portsFormat, portsJSON(hostUDP, hostUDP2))
	if err := newTestDriver(t, r).ClosePort(context.Background(), "dev-one", "27812/udp"); err != nil {
		t.Fatal(err)
	}
	got := r.matching("service update")
	if len(got) != 2 || !strings.Contains(strings.Join(got[1], " "), "--publish-add published=27813,target=51820,protocol=udp,mode=host dev-one") {
		t.Fatalf("%v", got)
	}
}

func TestClosePortSaysWhatItCouldNotDo(t *testing.T) {
	for name, r := range map[string]*scriptRunner{
		"unread": newScript().on("service inspect", fail("away")),
		"failed": newScript().on("service inspect", portsJSON(hostUDP)).on("service update", fail("out of sequence")),
	} {
		if err := newTestDriver(t, r).ClosePort(context.Background(), "dev-one", "27812/udp"); err == nil {
			t.Fatal(name)
		}
	}
	r := newScript().on("service inspect", portsJSON(ingressTCP))
	if err := newTestDriver(t, r).ClosePort(context.Background(), "dev-one", "27812/udp"); err != nil || r.count("service update") != 0 {
		t.Fatal(err, r.joined())
	}
}

func TestATaskIsKeptOnlyWithThePortsOfItsRelease(t *testing.T) {
	for name, c := range map[string]struct {
		live scriptResult
		kept bool
	}{
		"the same":    {ok("null\n"), true},
		"one is left": {portsJSON(hostUDP), false},
		"unread":      {fail("away"), false},
	} {
		t.Run(name, func(t *testing.T) {
			r, d, s := keptService(t, runningDigest, "current", "completed", same, same)
			r.rules = append([]*scriptRule{{prefix: "service inspect --format " + portsFormat, results: []scriptResult{c.live}}}, r.rules...)
			if _, kept := d.KeepRunning(context.Background(), s); kept != c.kept {
				t.Fatalf("kept=%v", kept)
			}
		})
	}
}

// The spelling of a port is not a change, so that it does not restart a service.
func TestTheSamePortsAreNoChange(t *testing.T) {
	have, err := parsePorts(`{"Ports":[` + ingressTCP + "," + hostUDP + `]}`)
	if err != nil {
		t.Fatal(err)
	}
	want, err := portsOf(ServiceSpec{PublishMode: spec.PublishModeIngress, Publishes: []spec.PublishSpec{{Published: "8080", Target: 80}}})
	if err != nil {
		t.Fatal(err)
	}
	if args, _ := changePorts(have[:1], want); args != nil {
		t.Fatalf("%v", args)
	}
	want, _ = portsOf(ServiceSpec{Publishes: []spec.PublishSpec{{Published: "27812", Target: 51820, Protocol: "udp"}}})
	if args, _ := changePorts(have[1:], want); args != nil {
		t.Fatalf("%v", args)
	}
}
