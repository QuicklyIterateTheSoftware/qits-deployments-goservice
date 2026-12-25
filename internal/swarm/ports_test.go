package swarm

import (
	"context"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

func portsJSON(ports ...string) scriptResult {
	return ok(`{"Mode":"vip","Ports":[` + strings.Join(ports, ",") + "]}\n")
}

const (
	hostUDP    = `{"Protocol":"udp","TargetPort":51820,"PublishedPort":27812,"PublishMode":"host"}`
	ingressTCP = `{"TargetPort":80,"PublishedPort":8080}`
)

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
