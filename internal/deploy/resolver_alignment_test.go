package deploy

// A recreated qits-dns gets a new address (qits-4356, Java reapplyBehindPrivateEdge, qits-3270).

import (
	"bytes"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

const upstream = "185.12.64.1"

// resolverFleet is private services behind qits-dns. A create of qits-dns gives it the next address.
type resolverFleet struct {
	*harness
	vip    int               // the last byte of qits-dns's address; 0 is unreadable
	dns    map[string]string // service -> its first resolver
	refuse map[string]bool   // services whose alignment swarm rolls back
	order  map[string]string // services that are not start-first; "?" is unreadable
	moved  []string          // services aligned, in order
	log    bytes.Buffer
}

func newResolverFleet(t *testing.T, services ...string) *resolverFleet {
	f := &resolverFleet{harness: newHarness(t), vip: 5, dns: map[string]string{}, refuse: map[string]bool{}, order: map[string]string{}}
	f.e.Log = slog.New(slog.NewTextHandler(&f.log, nil))
	f.driver.Cfg.ResolvConfPath = t.TempDir() + "/none"
	f.docker.Self = "dev-self"
	f.docker.Put(resolverSvc, &fakeSvc{Tasks: "Running", Replicas: 2, Labels: map[string]string{domain.LabelAppName: resolverApp, domain.LabelExposure: "private"}})
	for _, s := range services {
		f.dns[s] = "10.231.0.5"
		f.docker.Put(s, &fakeSvc{Image: "x", Tasks: "Running", Replicas: 1, Labels: map[string]string{domain.LabelAppName: strings.TrimPrefix(s, "dev-"), domain.LabelExposure: "private"}})
	}
	f.docker.SetScript(f.answer)
	return f
}

func (f *resolverFleet) address() string { return fmt.Sprintf("10.231.0.%d", f.vip) }

func (f *resolverFleet) answer(args []string) (swarm.CmdResult, bool) {
	line, last := strings.Join(args, " "), args[len(args)-1]
	switch {
	case strings.HasPrefix(line, "service ls -q --filter label="+domain.LabelAppName+"="+resolverApp):
		if f.docker.Service(resolverSvc) == nil {
			return okRes, true
		}
		return outRes(resolverSvc), true
	case strings.Contains(line, "VirtualIPs"):
		if f.vip == 0 {
			return failRes("the daemon does not answer"), true
		}
		return outRes("qits-private " + f.address() + "/20"), true
	case args[0] == "ps":
		return outRes("c1"), slices.Contains(args, "status=running")
	case args[0] == "cp":
		return okRes, writeUpstream(last) == nil
	case strings.Contains(line, "UpdateConfig"):
		order, special := f.order[last]
		if !special {
			order = "start-first"
		}
		if order == "?" {
			return failRes("the daemon does not answer"), true
		}
		return outRes(order + "|10s"), true
	case strings.Contains(line, "DNSConfig") && f.dns[last] == "?":
		return failRes("the daemon does not answer"), true
	case strings.Contains(line, "DNSConfig"):
		if first := f.dns[last]; first != "" {
			return outRes(`{"Nameservers":["` + first + `","` + upstream + `"]}`), true
		}
		return outRes("null"), true
	case strings.HasPrefix(line, "service create") && argAfter(args, "--name") == resolverSvc:
		f.vip++
	case strings.HasPrefix(line, "service update") && argAfter(args, "--dns-add") != "":
		f.moved = append(f.moved, last)
		if f.refuse[last] {
			f.docker.Outcome = func(string) (string, string) { return "rollback_completed", "task failed" }
		} else {
			f.docker.Outcome = nil
			f.dns[last] = argAfter(args, "--dns-add")
		}
	}
	return swarm.CmdResult{}, false
}

func writeUpstream(path string) error {
	return os.WriteFile(path, []byte("nameserver "+upstream+"\n"), 0o600)
}

// observe is n observations.
func (f *resolverFleet) observe(n int) {
	for range n {
		f.e.AlignBehindResolver(f.ctx)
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

const privateDNS = "routes: /dns\nexposure: private\n" // recreated on every deploy by the fake

func TestARecreatedResolverMovesTheServicesOnItsOldAddressOneAtATime(t *testing.T) {
	f := settledFleet(t, "dev-a", "dev-b", "dev-c", "dev-other")
	f.dns["dev-other"] = "1.1.1.1" // a drift of another kind: its next deployment's
	f.spec(vNew, privateDNS)
	f.ship(resolverApp, vNew)
	if f.vip != 6 || len(f.moved) != 0 {
		t.Fatalf("address %s, moved %v", f.address(), f.moved)
	}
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

func TestARollbackThatRecreatedTheResolverMovesTheServicesToo(t *testing.T) {
	f := settledFleet(t, "dev-a")
	f.spec(vOld, privateDNS)
	f.spec(vNew, privateDNS)
	f.ship(resolverApp, vOld)
	f.neverHealthy(vNew)
	unhealthy := f.docker.Script
	f.docker.SetScript(func(args []string) (swarm.CmdResult, bool) {
		if res, ok := unhealthy(args); ok {
			return res, true
		}
		return f.answer(args)
	})
	f.ship(resolverApp, vNew)
	mustContain(t, deref(f.deployments(resolverApp)[0].Detail), "[rolled back: ")
	f.observe(3)
	if !slices.Equal(f.moved, []string{"dev-a"}) || f.dns["dev-a"] != f.address() || f.vip != 8 {
		t.Fatalf("moved %v, resolvers %v, address %s", f.moved, f.dns, f.address())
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
	f := settledFleet(t, "dev-a", "dev-self", "dev-stop", "dev-unreadable", "dev-unset", "dev-z")
	f.order = map[string]string{"dev-stop": "stop-first", "dev-unreadable": "?", "dev-unset": ""}
	f.vip++
	f.observe(10)
	f.later(10)
	f.wantMoved(t, "dev-a", "dev-z")
	if n := strings.Count(f.log.String(), "level=WARN"); n != 1 || !strings.Contains(f.log.String(), `services="[dev-self dev-stop dev-unreadable dev-unset]"`) {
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
