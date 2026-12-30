package deploy

// A recreated qits-dns gets a new address (qits-4356, Java reapplyBehindPrivateEdge, qits-3270).

import (
	"bytes"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
)

// resolverFleet is private services behind qits-dns, which nodes-control has.
type resolverFleet struct {
	*harness
	vip    int               // the last byte of qits-dns's address; 0 is not known
	dns    map[string]string // service -> its first resolver; "?" is not known
	refuse map[string]bool   // services whose alignment is rolled back
	order  map[string]string // services that are not start-first
	moved  []string          // services aligned, in order
	log    bytes.Buffer
}

func newResolverFleet(t *testing.T, services ...string) *resolverFleet {
	f := &resolverFleet{harness: newHarness(t), vip: 5, dns: map[string]string{}, refuse: map[string]bool{}, order: map[string]string{}}
	f.e.Log = slog.New(slog.NewTextHandler(&f.log, nil))
	f.runsAs("dev-self")
	f.spec("1.0.0", "exposure: private\n")
	for _, s := range append([]string{resolverSvc}, services...) {
		f.dns[s] = "10.231.0.5"
		svc := f.running100(strings.TrimPrefix(s, "dev-"))
		svc.Labels[domain.LabelExposure], svc.Networks = "private", []string{"qits-private"}
		f.docker.Put(s, svc)
	}
	delete(f.dns, resolverSvc)
	f.docker.SetScript(func(args []string) (swarmRes, bool) {
		if len(args) > 2 && args[1] == "update" && args[len(args)-1] != resolverSvc {
			service := args[len(args)-1]
			f.moved = append(f.moved, service)
			f.docker.Mu.Lock()
			f.docker.Outcome = nil
			if f.refuse[service] {
				f.docker.Outcome = func(string) (string, string) { return "rollback_completed", "task failed" }
			}
			f.docker.Mu.Unlock()
		}
		return swarmRes{}, false
	})
	return f
}

func (f *resolverFleet) address() string { return fmt.Sprintf("10.231.0.%d", f.vip) }

// observe is n observations, each with what it has the worker do.
func (f *resolverFleet) observe(n int) {
	for range n {
		f.docker.Mu.Lock()
		if r := f.docker.Services[resolverSvc]; r != nil {
			if r.Networks, r.Addresses = []string{"qits-private"}, map[string]string{"qits-private": f.address()}; f.vip == 0 {
				r.Networks = nil
			}
		}
		for s, first := range f.dns {
			if svc := f.docker.Services[s]; first == "?" {
				svc.Unknown = true
			} else {
				svc.Unknown, svc.DNS = false, append([]string{first}, f.docker.Upstream...)
			}
		}
		for s := range f.dns {
			order, special := f.order[s]
			if !special {
				order = "start-first"
			}
			f.docker.Services[s].Order = order
		}
		f.docker.Mu.Unlock()
		f.e.AlignBehindResolver(f.ctx)
		f.drain()
		f.docker.Mu.Lock()
		for s, first := range f.dns {
			if svc := f.docker.Services[s]; first != "?" && len(svc.DNS) > 0 {
				f.dns[s] = svc.DNS[0]
			}
		}
		f.docker.Mu.Unlock()
	}
}

// later is n observations after the pause between two checks.
func (f *resolverFleet) later(n int) {
	f.e.alignment.rest = time.Time{}
	f.observe(n)
}

func (f *resolverFleet) wantMoved(t *testing.T, want ...string) {
	t.Helper()
	if !slices.Equal(f.moved, want) {
		t.Fatalf("moved %v, want %v\n%s", f.moved, want, f.log.String())
	}
}

// settledFleet is a fleet whose deployer knows the current address.
func settledFleet(t *testing.T, services ...string) *resolverFleet {
	f := newResolverFleet(t, services...)
	f.observe(5)
	if len(f.moved) != 0 {
		t.Fatalf("nothing drifted, moved %v", f.moved)
	}
	return f
}

func TestARecreatedResolverMovesTheServicesOnItsOldAddressOneAtATime(t *testing.T) {
	f := settledFleet(t, "dev-a", "dev-b", "dev-c", "dev-other")
	f.dns["dev-other"] = "1.1.1.1" // a drift of another kind: its next deployment's
	f.vip++
	f.observe(1)
	if len(f.moved) != 0 {
		t.Fatal("an address seen once may still change")
	}
	for i, want := range [][]string{{"dev-a"}, {"dev-a", "dev-b"}, {"dev-a", "dev-b", "dev-c"}} {
		f.observe(1)
		if !slices.Equal(f.moved, want) {
			t.Fatalf("observation %d moved %v", i, f.moved)
		}
	}
	f.observe(3)
	if len(f.moved) != 3 || f.dns["dev-c"] != "10.231.0.6" {
		t.Fatalf("moved %v, resolvers %v", f.moved, f.dns)
	}
}

func TestAnUpdatedResolverThatKeepsItsAddressMovesNothing(t *testing.T) {
	f := settledFleet(t, "dev-a")
	f.spec(vNew, "routes: /dns\n") // updated in place
	f.docker.ResetCalls()
	f.ship(resolverApp, vNew)
	f.observe(5)
	if len(f.applied(resolverSvc)) != 1 || f.applied(resolverSvc)[0][1] != "update" || len(f.moved) != 0 {
		t.Fatalf("moved %v", f.moved)
	}
}

func TestAFailingAlignmentGoesOnWithTheOthersAndIsTriedAgainABoundedNumberOfTimes(t *testing.T) {
	f := settledFleet(t, "dev-a", "dev-b", "dev-c")
	f.vip++
	f.refuse["dev-a"] = true
	f.observe(4)
	if !slices.Equal(f.moved, []string{"dev-a", "dev-b", "dev-c"}) {
		t.Fatalf("moved %v", f.moved)
	}
	f.observe(20)
	if !slices.Equal(f.moved, []string{"dev-a", "dev-b", "dev-c", "dev-a", "dev-a"}) {
		t.Fatalf("moved %v", f.moved)
	}

	// One that fails only once is moved by its second try.
	f = settledFleet(t, "dev-a", "dev-b")
	f.vip++
	f.refuse["dev-a"] = true
	f.observe(3)
	delete(f.refuse, "dev-a")
	f.observe(5)
	if !slices.Equal(f.moved, []string{"dev-a", "dev-b", "dev-a"}) || f.dns["dev-a"] != f.address() {
		t.Fatalf("moved %v", f.moved)
	}
}

func TestServicesThatAllFailBehindANewResolverAreNotAllRestarted(t *testing.T) {
	f := settledFleet(t, "dev-a", "dev-b", "dev-c", "dev-d", "dev-e")
	f.vip++
	for s := range f.dns {
		f.refuse[s] = true
	}
	f.observe(20)
	f.wantMoved(t, "dev-a", "dev-b", "dev-c")
	if n := strings.Count(f.log.String(), "level=ERROR"); n != 1 || strings.Contains(f.log.String(), "resolver-drift align") ||
		!strings.Contains(f.log.String(), `services="[dev-a dev-b dev-c dev-d dev-e]"`) || !strings.Contains(f.log.String(), "the next deployment of each") {
		t.Fatalf("%d errors:\n%s", n, f.log.String())
	}
	// A later check tries one, and goes on at the usual pace once one succeeds.
	f.later(20)
	f.wantMoved(t, "dev-a", "dev-b", "dev-c", "dev-d")
	clear(f.refuse)
	f.later(20)
	f.wantMoved(t, "dev-a", "dev-b", "dev-c", "dev-d", "dev-e", "dev-a", "dev-b", "dev-c", "dev-d")
}

func TestNothingMovesWhileTheAddressIsUnreadableOrTheResolverIsNotHealthy(t *testing.T) {
	f := settledFleet(t, "dev-a")
	f.vip = 0
	f.observe(3)
	f.vip = 7
	f.docker.Service(resolverSvc).Tasks = "Starting 1 second ago"
	f.observe(3)
	f.docker.Service(resolverSvc).Tasks = "Running"
	f.docker.Service(resolverSvc).UpdateState = "updating"
	f.observe(3)
	if len(f.moved) != 0 {
		t.Fatalf("moved %v", f.moved)
	}
	f.docker.Service(resolverSvc).UpdateState = "completed"
	f.observe(1)
	if !slices.Equal(f.moved, []string{"dev-a"}) {
		t.Fatalf("moved %v", f.moved)
	}
}

func TestAnAddressThatKeepsChangingStopsTheAlignments(t *testing.T) {
	f := settledFleet(t, "dev-a")
	for range 10 {
		f.vip++
		f.observe(3)
	}
	if len(f.moved) != maxAlignedAddresses {
		t.Fatalf("moved %v", f.moved)
	}
	if strings.Contains(f.log.String(), "resolver-drift align") || !strings.Contains(f.log.String(), "services=[dev-a]") || !strings.Contains(f.log.String(), "the next deployment of each") {
		t.Fatal(f.log.String())
	}
	// One that never stays for two observations moves nothing at all.
	f = settledFleet(t, "dev-a")
	for range 10 {
		f.vip++
		f.observe(1)
	}
	if len(f.moved) != 0 {
		t.Fatalf("moved %v", f.moved)
	}
}

func TestARestartedDeployerFinishesTheAlignment(t *testing.T) {
	f := settledFleet(t, "dev-a", "dev-b")
	f.vip++
	f.observe(2)
	f.e.alignment = resolverAlignment{} // what a restart leaves
	f.observe(5)
	if !slices.Equal(f.moved, []string{"dev-a", "dev-b"}) {
		t.Fatalf("moved %v", f.moved)
	}
}

// An update of the deployer would stop this very process, so its own next deployment moves it.
func TestTheResolverAndTheDeployerAreNotMoved(t *testing.T) {
	f := settledFleet(t, "dev-a", "dev-self")
	f.dns[resolverSvc] = "10.231.0.5"
	f.vip++
	f.observe(10)
	if !slices.Equal(f.moved, []string{"dev-a"}) {
		t.Fatalf("moved %v", f.moved)
	}
	if f.e.alignment.rest.IsZero() {
		t.Fatal("what is left does not keep the alignment open")
	}

	// It moves nothing while it cannot tell which service is its own.
	f = settledFleet(t, "dev-a", "dev-self")
	f.runsAs("")
	f.vip++
	f.observe(10)
	if len(f.moved) != 0 {
		t.Fatalf("moved %v", f.moved)
	}
}

func TestOnlyStartFirstServicesAreMovedAndTheOthersAreNamedOnce(t *testing.T) {
	f := settledFleet(t, "dev-a", "dev-self", "dev-stop", "dev-unset", "dev-z")
	f.order = map[string]string{"dev-stop": "stop-first", "dev-unset": ""}
	f.vip++
	f.observe(10)
	f.later(10)
	f.wantMoved(t, "dev-a", "dev-z")
	if n := strings.Count(f.log.String(), "level=WARN"); n != 1 || !strings.Contains(f.log.String(), `services="[dev-self dev-stop dev-unset]"`) {
		t.Fatalf("%d warnings:\n%s", n, f.log.String())
	}
	f.vip++
	f.observe(10)
	if n := strings.Count(f.log.String(), "level=WARN"); n != 2 {
		t.Fatalf("%d warnings after a second address:\n%s", n, f.log.String())
	}
}

func TestAnAddressThatComesBackMovesTheServicesBack(t *testing.T) {
	f := settledFleet(t, "dev-a", "dev-b", "dev-c")
	f.vip = 6
	f.observe(3)
	f.wantMoved(t, "dev-a", "dev-b")
	f.vip = 5
	f.observe(10)
	f.wantMoved(t, "dev-a", "dev-b", "dev-a", "dev-b")
}

func TestAServiceThatIsStillUpdatingComesLaterAndIsNoFailure(t *testing.T) {
	f := settledFleet(t, "dev-a", "dev-b", "dev-c", "dev-d")
	for _, s := range []string{"dev-a", "dev-b", "dev-c"} {
		f.docker.Service(s).UpdateState = "updating"
	}
	f.vip++
	f.observe(2)
	f.wantMoved(t, "dev-d")
	f.observe(10)
	if a := f.e.alignment; a.failures != 0 || len(a.tries) != 1 {
		t.Fatalf("%+v", a)
	}
	for _, s := range []string{"dev-a", "dev-b", "dev-c"} {
		f.docker.Service(s).UpdateState = "completed"
	}
	f.observe(3)
	f.wantMoved(t, "dev-d", "dev-a", "dev-b", "dev-c")
}

func TestTheAlignmentStaysOpenWhileAServiceIsUpdatingOrUnreadable(t *testing.T) {
	// An alignment that timed out and is rolled back afterwards.
	f := settledFleet(t, "dev-a")
	f.vip++
	f.dns["dev-a"] = f.address()
	f.docker.Service("dev-a").UpdateState = "updating"
	f.observe(5)
	f.dns["dev-a"] = "10.231.0.5"
	f.docker.Service("dev-a").UpdateState = "rollback_completed"
	f.observe(1)
	f.wantMoved(t, "dev-a")

	f = settledFleet(t, "dev-a")
	f.vip++
	f.dns["dev-a"] = "?"
	f.observe(10)
	f.dns["dev-a"] = "10.231.0.5"
	f.observe(1)
	f.wantMoved(t, "dev-a")
}

func TestTheDriftIsCheckedAgainAfterAPause(t *testing.T) {
	f := settledFleet(t, "dev-a", "dev-b")
	f.vip++
	f.observe(5)
	f.wantMoved(t, "dev-a", "dev-b")
	if pause := time.Until(f.e.alignment.rest); pause < 9*time.Minute || pause > 11*time.Minute {
		t.Fatalf("the next check is in %s", pause)
	}
	f.dns["dev-a"], f.dns["dev-b"] = "10.231.0.5", "10.231.0.5" // rolled back by hand
	f.observe(5)
	f.wantMoved(t, "dev-a", "dev-b")
	f.later(1)
	f.wantMoved(t, "dev-a", "dev-b", "dev-a")
	f.observe(5)
	f.wantMoved(t, "dev-a", "dev-b", "dev-a", "dev-b")
}

// A service in another swarm asks at the first address of the shared network, which is in the private one too and is no
// earlier address of qits-dns. Its swarm may be silent, and the others move.
func TestARecreatedResolverMovesNoServiceInAnotherSwarm(t *testing.T) {
	for name, silent := range map[string]bool{"it answers": false, "it is silent": true} {
		t.Run(name, func(t *testing.T) {
			f := newResolverFleet(t, "dev-a")
			other := f.docker.Elsewhere("swarm-2", "workstation")
			there := f.running100("there")
			there.Labels[domain.LabelExposure], there.DNS, there.Order = "private", []string{"10.231.0.1", "192.0.2.99"}, "start-first"
			other.Put("dev-there", there)
			f.observe(5)
			if silent {
				other.Silent(time.Now().Add(-10 * time.Minute))
			}
			f.vip++
			f.observe(6)
			f.wantMoved(t, "dev-a")
			if calls := other.CallsLike("service", "update"); len(calls) != 0 || f.dns["dev-a"] != "10.231.0.6" {
				t.Errorf("%q, %v", calls, f.dns)
			}
		})
	}
}
