package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
)

const (
	vipFormat    = `service inspect --format {{range .Endpoint.VirtualIPs}}{{.NetworkID}} {{.Addr}}{{"\n"}}{{end}} `
	privNetQuery = "network inspect --format {{.Id}} qits-private"
	dnsLs        = "service ls -q --filter label=" + domain.LabelAppName + "="
	dnsSpecQuery = "service inspect --format {{.Spec.Name}} "
	dnsConfQuery = "service inspect --format {{json .Spec.TaskTemplate.ContainerSpec.DNSConfig}} "
)

// scriptPrivateEdge scripts qits-dns as the one resolver application, on the private network
// "pnet" at vip.
func scriptPrivateEdge(r *scriptRunner, vip string) *scriptRunner {
	return r.on(privNetQuery, ok("pnet\n")).
		on(dnsLs+"qits-dns", ok("dns1\n")).
		on(vipFormat+"dns1", ok("ingressnet 10.0.0.9/24\npnet "+vip+"/20\n"))
}

func writeResolvConf(t *testing.T, d *Driver, content string) {
	t.Helper()
	p := filepath.Join(t.TempDir(), "resolv.conf")
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	d.Cfg.ResolvConfPath = p
}

// --- CanonicalSerial / ParseResolvConf / FilterUpstreams -----------------------------------------

func TestCanonicalSerialIsLowercaseHexWithoutLeadingZeros(t *testing.T) {
	cases := map[string]string{
		"00:AB:cd:01": "abcd01",
		"0A1B":        "a1b",
		"000":         "0",
		"":            "",
		"xyz":         "",
		"  0f-FF ":    "fff",
	}
	for in, want := range cases {
		if got := CanonicalSerial(in); got != want {
			t.Errorf("%q: got %q want %q", in, got, want)
		}
	}
}

func TestTheUpstreamsAreReadFromDockersExtServersFirst(t *testing.T) {
	got := ParseResolvConf("# ExtServers: [host(1.1.1.1) 8.8.8.8 127.0.0.11 1.1.1.1 bogus]\nnameserver 9.9.9.9\n")
	if !slices.Equal(got, []string{"1.1.1.1", "8.8.8.8"}) {
		t.Fatalf("got %v", got)
	}
}

func TestWithoutExtServersTheNameserversAnswer(t *testing.T) {
	got := ParseResolvConf("search x\nnameserver 127.0.0.11\nnameserver 185.12.64.1\nnameserver ::1\nnameserver 2a01:4ff:ff00::add:1\nnameserver\n# ExtServers: [unterminated\n")
	if !slices.Equal(got, []string{"185.12.64.1", "2a01:4ff:ff00::add:1"}) {
		t.Fatalf("got %v", got)
	}
	if got := ParseResolvConf(""); len(got) != 0 {
		t.Fatalf("empty: %v", got)
	}
}

func TestAFormerVipStillInExtServersIsDroppedFromTheUpstreams(t *testing.T) {
	got := FilterUpstreams([]string{"10.231.0.5", "10.231.0.8", "185.12.64.1", "not-an-ip"}, "10.231.0.5", "10.231.0.0/20")
	if !slices.Equal(got, []string{"185.12.64.1"}) {
		t.Fatalf("got %v", got)
	}
}

func TestAnUnparseablePrivateNetworkSubnetFiltersTheVipAloneWithoutThrowing(t *testing.T) {
	got := FilterUpstreams([]string{"10.231.0.5", "10.231.0.8", "185.12.64.1"}, "10.231.0.5", "not-a-cidr")
	if !slices.Equal(got, []string{"10.231.0.8", "185.12.64.1"}) {
		t.Fatalf("got %v", got)
	}
	got = FilterUpstreams([]string{"10.231.0.8"}, "10.231.0.5", "")
	if !slices.Equal(got, []string{"10.231.0.8"}) {
		t.Fatalf("no subnet: %v", got)
	}
}

// --- PlanResolverMove -----------------------------------------------------------------------------

func TestPlanResolverMove(t *testing.T) {
	cases := []struct {
		name          string
		live, wanted  []string
		kind          ResolverMoveKind
		removals, add []string
	}{
		{"nothing wanted, nothing live", nil, nil, ResolverMoveNone, nil, nil},
		{"nothing wanted strips the live list", []string{"1.1.1.1"}, nil, ResolverMoveRolling, []string{"1.1.1.1"}, nil},
		{"the same list is no drift", []string{"10.231.0.5", "1.1.1.1"}, []string{"10.231.0.5", "1.1.1.1"}, ResolverMoveNone, nil, nil},
		{"the same servers with the vip first are no drift", []string{"10.231.0.5", "8.8.8.8", "1.1.1.1"}, []string{"10.231.0.5", "1.1.1.1", "8.8.8.8"}, ResolverMoveNone, nil, nil},
		{"the same set with the vip not first recreates", []string{"1.1.1.1", "10.231.0.5"}, []string{"10.231.0.5", "1.1.1.1"}, ResolverMoveRecreate, nil, nil},
		{"a move the sort keeps in order is a rolling delta", []string{"10.231.0.8", "185.12.64.1"}, []string{"10.231.0.12", "185.12.64.1"}, ResolverMoveRolling, []string{"10.231.0.8"}, []string{"10.231.0.12"}},
		{"a move the sort would reorder still recreates", []string{"10.231.0.5", "1.1.1.1"}, []string{"10.231.0.9", "1.1.1.1"}, ResolverMoveRecreate, []string{"10.231.0.5"}, []string{"10.231.0.9"}},
		{"nothing live is rolled onto when the vip sorts first", nil, []string{"10.231.0.5", "8.8.8.8"}, ResolverMoveRolling, nil, []string{"10.231.0.5", "8.8.8.8"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := PlanResolverMove(c.live, c.wanted)
			if p.Kind != c.kind || !slices.Equal(p.Removals, c.removals) || !slices.Equal(p.Additions, c.add) {
				t.Fatalf("got %+v", p)
			}
		})
	}
}

// --- ResolverVIP ----------------------------------------------------------------------------------

func TestTheResolverVipIsTheFirstResolverApplicationsAddressOnThePrivateNetwork(t *testing.T) {
	r := scriptPrivateEdge(newScript(), "10.231.0.5")
	d := newTestDriver(t, r)
	vip, app, found := d.ResolverVIP(context.Background())
	if !found || vip != "10.231.0.5" || app != "qits-dns" {
		t.Fatalf("got %q %q %v", vip, app, found)
	}
}

func TestTheShippedPreferenceFallsThroughToTheNextResolverApplication(t *testing.T) {
	r := newScript().on(privNetQuery, ok("pnet")).
		on(dnsLs+"qits-dns", ok("")).
		on(dnsLs+"qits-edge-private", ok("edge1")).
		on(vipFormat+"edge1", ok("pnet 10.231.0.7/20\npnet 10.231.0.7/20\n"))
	d := newTestDriver(t, r, func(c *Config) { c.ResolverApplications = []string{"qits-dns", "qits-edge-private"} })
	vip, app, found := d.ResolverVIP(context.Background())
	if !found || vip != "10.231.0.7" || app != "qits-edge-private" {
		t.Fatalf("got %q %q %v", vip, app, found)
	}
}

func TestNoResolverVipWheneverTheAnswerIsAmbiguousOrUnreadable(t *testing.T) {
	cases := map[string]*scriptRunner{
		"private network unreadable": newScript().on(privNetQuery, fail("no such network")),
		"private network has no id":  newScript().on(privNetQuery, ok("\n")),
		"service ls fails":           newScript().on(privNetQuery, ok("pnet")).on(dnsLs, fail("down")),
		"two resolver services":      newScript().on(privNetQuery, ok("pnet")).on(dnsLs, ok("a\nb")),
		"vip inspect fails":          newScript().on(privNetQuery, ok("pnet")).on(dnsLs, ok("a")).on(vipFormat, fail("x")),
		"two different vips":         newScript().on(privNetQuery, ok("pnet")).on(dnsLs, ok("a")).on(vipFormat, ok("pnet 10.231.0.5/20\npnet 10.231.0.6/20")),
		"not on the private network": newScript().on(privNetQuery, ok("pnet")).on(dnsLs, ok("a")).on(vipFormat, ok("other 10.0.0.5/24\nmalformed")),
		"no resolver deployed":       newScript().on(privNetQuery, ok("pnet")).on(dnsLs, ok("")),
	}
	for name, r := range cases {
		d := newTestDriver(t, r)
		if vip, _, found := d.ResolverVIP(context.Background()); found || vip != "" {
			t.Errorf("%s: got %q", name, vip)
		}
	}
}

// --- WantedDNS / derivedUpstreams ----------------------------------------------------------------

func TestAPrivateServiceResolvesAtTheVipFirstAndTheUpstreamsAfterIt(t *testing.T) {
	r := scriptPrivateEdge(newScript(), "10.231.0.5")
	d := newTestDriver(t, r)
	writeResolvConf(t, d, "# ExtServers: [10.231.0.5 185.12.64.1 185.12.64.2]\nnameserver 127.0.0.11\n")
	got, missing := d.WantedDNS(context.Background())
	if missing || !slices.Equal(got, []string{"10.231.0.5", "185.12.64.1", "185.12.64.2"}) {
		t.Fatalf("got %v missing=%v", got, missing)
	}
	if r.count("cp ") != 0 {
		t.Fatal("the edge is not asked when the resolv.conf names an upstream")
	}
}

func TestNoPrivateEdgeGivesNoResolver(t *testing.T) {
	d := newTestDriver(t, newScript().on(privNetQuery, fail("no such network")))
	if got, missing := d.WantedDNS(context.Background()); got != nil || missing {
		t.Fatalf("got %v %v", got, missing)
	}
}

// scriptEdgeTask scripts the resolver task's container whose /etc/resolv.conf `docker cp` copies.
func scriptEdgeTask(r *scriptRunner, resolv string) *scriptRunner {
	return r.on(dnsSpecQuery+"dns1", ok("dev-qits-dns\n")).
		on("ps --filter label=com.docker.swarm.service.name=dev-qits-dns", ok("c1\n")).
		on("cp c1:/etc/resolv.conf", ok("").then(func(args []string) {
			_ = os.WriteFile(args[2], []byte(resolv), 0o600)
		}))
}

func TestAVipOnlyResolvConfDerivesTheUpstreamFromTheEdgesOwnResolvConf(t *testing.T) {
	r := scriptEdgeTask(scriptPrivateEdge(newScript(), "10.231.0.5"), "# ExtServers: [185.12.64.1 10.231.0.9]\n")
	d := newTestDriver(t, r)
	writeResolvConf(t, d, "nameserver 10.231.0.5\n")
	got, missing := d.WantedDNS(context.Background())
	if missing || !slices.Equal(got, []string{"10.231.0.5", "185.12.64.1"}) {
		t.Fatalf("got %v missing=%v", got, missing)
	}
	cp := r.only(t, "cp ")
	if _, err := os.Stat(cp[2]); !os.IsNotExist(err) {
		t.Fatal("the temporary copy is removed")
	}

	// The derivation is cached for the same vip.
	before := len(r.calls)
	got, _ = d.WantedDNS(context.Background())
	if !slices.Equal(got, []string{"10.231.0.5", "185.12.64.1"}) || r.count("cp ") != 1 {
		t.Fatalf("cached: %v, %d cps", got, r.count("cp "))
	}
	if len(r.calls)-before != 3 {
		t.Fatalf("a cached derivation asks only for the vip: %v", r.joined()[before:])
	}
}

func TestTheTruncatedServiceLsIdIsResolvedToTheFullServiceNameBeforeTheTaskIsLookedUp(t *testing.T) {
	r := scriptEdgeTask(scriptPrivateEdge(newScript(), "10.231.0.5"), "nameserver 1.1.1.1\n")
	d := newTestDriver(t, r)
	if got := d.derivedUpstreams(context.Background(), "10.231.0.5", "qits-dns"); !slices.Equal(got, []string{"1.1.1.1"}) {
		t.Fatalf("got %v", got)
	}
	ps := r.only(t, "ps ")
	mustContain(t, ps, "--filter", "label=com.docker.swarm.service.name=dev-qits-dns")
	mustContain(t, ps, "--filter", "status=running")
}

func TestTheUpstreamsAreDerivedFromTheResolverApplicationsInPreferenceOrder(t *testing.T) {
	// The chosen application yields nothing; the next one in the list answers.
	r := newScript().
		on(dnsLs+"qits-edge-private", ok("edge1")).
		on(dnsSpecQuery+"edge1", ok("dev-qits-edge-private")).
		on("ps --filter label=com.docker.swarm.service.name=dev-qits-edge-private", ok("c9")).
		on("cp c9:/etc/resolv.conf", ok("").then(func(args []string) {
			_ = os.WriteFile(args[2], []byte("nameserver 185.12.64.2\n"), 0o600)
		})).
		on(dnsLs+"qits-dns", fail("down"))
	d := newTestDriver(t, r, func(c *Config) { c.ResolverApplications = []string{"qits-dns", "qits-edge-private"} })
	got := d.derivedUpstreams(context.Background(), "10.231.0.5", "qits-dns")
	if !slices.Equal(got, []string{"185.12.64.2"}) {
		t.Fatalf("got %v", got)
	}
	j := r.joined()
	if !strings.HasPrefix(j[0], dnsLs+"qits-dns") {
		t.Fatalf("the chosen application is asked first: %v", j)
	}

	// An empty chosen application is skipped.
	got = NewDriver(d.Cfg, r).derivedUpstreams(context.Background(), "10.231.0.6", "")
	if !slices.Equal(got, []string{"185.12.64.2"}) {
		t.Fatalf("got %v", got)
	}
}

func TestAFailedDerivationAtAnyStepYieldsNoUpstream(t *testing.T) {
	base := func() *scriptRunner { return newScript() }
	cases := map[string]*scriptRunner{
		"two services":      base().on(dnsLs, ok("a b")),
		"name unreadable":   base().on(dnsLs, ok("a")).on(dnsSpecQuery, fail("x")),
		"ps fails":          base().on(dnsLs, ok("a")).on(dnsSpecQuery, ok("dev-qits-dns")).on("ps ", fail("x")),
		"no running task":   base().on(dnsLs, ok("a")).on(dnsSpecQuery, ok("dev-qits-dns")).on("ps ", ok("")),
		"cp fails":          base().on(dnsLs, ok("a")).on(dnsSpecQuery, ok("dev-qits-dns")).on("ps ", ok("c1")).on("cp ", fail("Error: No such container:path")),
		"only the vip":      scriptEdgeTask(base().on(dnsLs, ok("dns1")), "nameserver 10.231.0.5\n"),
		"cp leaves no file": base().on(dnsLs, ok("a")).on(dnsSpecQuery, ok("dev-qits-dns")).on("ps ", ok("c1")).on("cp ", ok("").then(func(args []string) { _ = os.Remove(args[2]) })),
	}
	for name, r := range cases {
		d := newTestDriver(t, r)
		if got := d.derivedUpstreams(context.Background(), "10.231.0.5", "qits-dns"); got != nil {
			t.Errorf("%s: got %v", name, got)
		}
	}
}

func TestADerivationWithoutATemporaryDirectoryYieldsNoUpstream(t *testing.T) {
	r := newScript().on(dnsLs, ok("a")).on(dnsSpecQuery, ok("dev-qits-dns")).on("ps ", ok("c1"))
	d := newTestDriver(t, r)
	t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "absent"))
	if got := d.derivedUpstreams(context.Background(), "10.231.0.5", "qits-dns"); got != nil {
		t.Fatalf("got %v", got)
	}
	if r.count("cp ") != 0 {
		t.Fatal("no copy without somewhere to put it")
	}
}

func TestAVipWithNoUpstreamAnywhereIsReportedMissing(t *testing.T) {
	r := scriptPrivateEdge(newScript(), "10.231.0.5").on("ps ", ok(""))
	d := newTestDriver(t, r)
	got, missing := d.WantedDNS(context.Background())
	if got != nil || !missing {
		t.Fatalf("got %v missing=%v", got, missing)
	}
}

// --- ResolverDrift / AlignResolvers ---------------------------------------------------------------

func labelled(name, app, exposure string) string {
	labels := map[string]string{}
	if app != "" {
		labels[domain.LabelAppName] = app
	}
	if exposure != "" {
		labels[domain.LabelExposure] = exposure
	}
	raw, _ := json.Marshal(labels)
	return name + "\t" + string(raw) + "\n"
}

// scriptPrivateServices scripts a fleet whose private services carry the given live lists.
func scriptPrivateServices(r *scriptRunner) *scriptRunner {
	return r.on("service ls -q", ok("i1 i2 i3 i4 i5 i6 i7 i8 i9\n")).
		on("service inspect --format {{.Spec.Name}}\t{{json .Spec.Labels}}", ok(
			labelled("dev-z-match", "z", "private")+
				labelled("dev-a-rolling", "a", "private")+
				labelled("dev-b-recreate", "b", "")+
				labelled("dev-c-none", "c", "private")+
				labelled("dev-d-unreadable", "d", "private")+
				labelled("dev-public", "p", "public")+
				labelled("dev-isolated", "i", "isolated")+
				labelled("dev-qits-dns", "qits-dns", "private")+
				labelled("dev-unmanaged", "", ""))).
		on(dnsConfQuery+"dev-z-match", ok(`{"Nameservers":["10.231.0.12","185.12.64.1"]}`)).
		on(dnsConfQuery+"dev-a-rolling", ok(`{"Nameservers":["10.231.0.8","185.12.64.1"]}`)).
		on(dnsConfQuery+"dev-b-recreate", ok(`{"Nameservers":["185.12.64.1","10.231.0.12"]}`)).
		on(dnsConfQuery+"dev-c-none", ok("null")).
		on(dnsConfQuery+"dev-d-unreadable", fail("no such service"))
}

func TestTheResolverDriftReportSaysWhatEachPrivateServicesNextDeploymentDoes(t *testing.T) {
	r := scriptPrivateServices(scriptPrivateEdge(newScript(), "10.231.0.12"))
	d := newTestDriver(t, r)
	writeResolvConf(t, d, "nameserver 185.12.64.1\n")
	drift, found := d.ResolverDrift(context.Background())
	if !found {
		t.Fatal("report expected")
	}
	if drift.Why != nil || !slices.Equal(drift.Wanted, []string{"10.231.0.12", "185.12.64.1"}) ||
		!slices.Equal(drift.ResolverApplications, []string{"qits-dns"}) {
		t.Fatalf("header: %+v", drift)
	}
	if _, err := time.Parse(time.RFC3339, drift.CheckedAt); err != nil {
		t.Fatalf("checkedAt: %v", err)
	}
	var got []string
	for _, s := range drift.Services {
		got = append(got, s.Service+"="+s.Verdict)
	}
	want := []string{"dev-a-rolling=rolling", "dev-b-recreate=recreate", "dev-c-none=none", "dev-d-unreadable=unreadable", "dev-z-match=match"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
	for _, s := range drift.Services {
		if s.Live == nil {
			t.Errorf("%s: live must render as [] not null", s.Service)
		}
	}
	raw, _ := json.Marshal(drift)
	if !strings.Contains(string(raw), `"why":null`) || !strings.Contains(string(raw), `"live":[]`) {
		t.Fatalf("wire shape: %s", raw)
	}
}

func TestAServiceCreatedBeforeTheChangeIsUnknownWhileNoResolverIsWanted(t *testing.T) {
	r := scriptPrivateServices(newScript().on(privNetQuery, fail("no such network")))
	d := newTestDriver(t, r)
	drift, found := d.ResolverDrift(context.Background())
	if !found || drift.Why == nil || *drift.Why != "no resolver VIP found on qits-private" || drift.Wanted == nil || len(drift.Wanted) != 0 {
		t.Fatalf("got %+v", drift)
	}
	for _, s := range drift.Services {
		if s.Service == "dev-z-match" && s.Verdict != "unknown" {
			t.Fatalf("got %+v", s)
		}
	}
}

func TestAMissingUpstreamIsSaidInTheReport(t *testing.T) {
	r := scriptPrivateServices(scriptPrivateEdge(newScript(), "10.231.0.12").on("ps ", ok("")))
	d := newTestDriver(t, r)
	drift, _ := d.ResolverDrift(context.Background())
	if drift.Why == nil || *drift.Why != "resolver VIP found, but no upstream DNS servers could be derived" {
		t.Fatalf("got %+v", drift.Why)
	}
}

func TestARuntimeThatCannotListServicesAnswersNoReport(t *testing.T) {
	d := newTestDriver(t, newScript().on("service ls", fail("down")))
	if _, found := d.ResolverDrift(context.Background()); found {
		t.Fatal("no report")
	}
	if n := d.AlignResolvers(context.Background()); n != 0 {
		t.Fatalf("aligned %d", n)
	}
}

func TestAlignMovesOnlyTheRollingServicesAndNeverThisDeployer(t *testing.T) {
	r := scriptPrivateServices(scriptPrivateEdge(newScript(), "10.231.0.12"))
	d := newTestDriver(t, r)
	writeResolvConf(t, d, "nameserver 185.12.64.1\n")
	if n := d.AlignResolvers(context.Background()); n != 1 {
		t.Fatalf("aligned %d: %v", n, r.joined())
	}
	upd := r.only(t, "service update")
	if !slices.Equal(upd, []string{"service", "update", "--detach", "--dns-rm", "10.231.0.8", "--dns-add", "10.231.0.12", "dev-a-rolling"}) {
		t.Fatalf("argv %v", upd)
	}

	// The same drift, with this process running as the rolling service, moves nothing.
	for _, own := range []string{"dev-a-rolling", "qits_dev-a-rolling"} {
		r = scriptPrivateServices(scriptPrivateEdge(newScript().on(selfInspect+"me", ok(own)), "10.231.0.12"))
		d = newTestDriver(t, r)
		writeResolvConf(t, d, "nameserver 185.12.64.1\n")
		asSelf(t, "me")
		if n := d.AlignResolvers(context.Background()); n != 0 || r.count("service update") != 0 {
			t.Fatalf("%s: aligned %d", own, n)
		}
	}

	// Nor does it while docker does not say which service this process runs as.
	r = scriptPrivateServices(scriptPrivateEdge(newScript().on(selfInspect+"me", fail("no such object")), "10.231.0.12"))
	d = newTestDriver(t, r)
	writeResolvConf(t, d, "nameserver 185.12.64.1\n")
	asSelf(t, "me")
	if n := d.AlignResolvers(context.Background()); n != 0 || r.count("service update") != 0 {
		t.Fatalf("aligned %d", n)
	}
}

func TestAlignWithNoResolverMovesNothing(t *testing.T) {
	r := scriptPrivateServices(newScript().on(privNetQuery, fail("no such network")))
	d := newTestDriver(t, r)
	if n := d.AlignResolvers(context.Background()); n != 0 || r.count("service update") != 0 {
		t.Fatalf("aligned %d", n)
	}
}

func TestARefusedAlignmentIsNotCounted(t *testing.T) {
	r := scriptPrivateServices(scriptPrivateEdge(newScript().on("service update", fail("rpc error")), "10.231.0.12"))
	d := newTestDriver(t, r)
	writeResolvConf(t, d, "nameserver 185.12.64.1\n")
	if n := d.AlignResolvers(context.Background()); n != 0 || r.count("service update") != 1 {
		t.Fatalf("aligned %d", n)
	}
}

func TestAlignResolverWaitsForThisUpdatesVerdict(t *testing.T) {
	item := ResolverServiceItem{Service: "dev-a", Live: []string{"10.231.0.8", "185.12.64.1"}}
	wanted := []string{"10.231.0.12", "185.12.64.1"}
	earlierDone := ok("completed|" + earlier + "|")
	for name, c := range map[string]struct {
		statuses []scriptResult // before the update, then as it is waited for
		replicas string
		update   scriptResult
		want     string // "" is a success
		updates  int
	}{
		"completed":               {[]scriptResult{earlierDone, earlierDone, ok("updating|" + later + "|"), ok("completed|" + later + "|")}, "1", ok(""), "", 1},
		"rolled back":             {[]scriptResult{earlierDone, ok("rollback_started|" + later + "|"), ok("rollback_completed|" + later + "|task failed")}, "1", ok(""), "rollback_completed: task failed", 1},
		"only the earlier status": {[]scriptResult{earlierDone}, "1", ok(""), "did not finish", 1},
		"no tasks":                {[]scriptResult{earlierDone}, "0", ok(""), "", 1},
		"refused":                 {[]scriptResult{earlierDone}, "1", fail("rpc error"), "rpc error", 1},
		"another update runs":     {[]scriptResult{ok("updating|" + earlier + "|")}, "1", ok(""), "in progress", 0},
	} {
		t.Run(name, func(t *testing.T) {
			r := newScript().on(statusQuery, c.statuses...).on(replicasQuery, ok(c.replicas)).on("service update", c.update)
			err := newTestDriver(t, r).AlignResolver(context.Background(), item, wanted, 20*time.Millisecond)
			if (err == nil) != (c.want == "") || (err != nil && !strings.Contains(err.Error(), c.want)) {
				t.Fatalf("got %v", err)
			}
			if r.count("service update") != c.updates || errors.Is(err, ErrUpdateInProgress) != (c.updates == 0) {
				t.Fatalf("got %v, calls %v", err, r.joined())
			}
		})
	}
}

func TestOnlyAnAddressOfThePrivateNetworkIsAnOldResolver(t *testing.T) {
	d := newTestDriver(t, newScript())
	for live, want := range map[string]bool{
		"10.231.0.8 185.12.64.1": true, "185.12.64.1 10.231.0.8": true,
		"10.231.0.12 185.12.64.1": false, "185.12.64.1 2a01:4ff:ff00::add:1": false, "": false,
	} {
		if got := d.HoldsOldResolver(strings.Fields(live), "10.231.0.12"); got != want {
			t.Errorf("%q: %v", live, got)
		}
	}
}
