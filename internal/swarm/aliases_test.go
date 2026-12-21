package swarm

// Ported from SwarmDeploymentDriverTest's alias cases (qits-4310, item 10d): a declared alias the
// live service lacks recreates it, a renamed service answers on its predecessor's wire address
// too, and the seed stack's twin goes before its successor is created.

import (
	"context"
	"slices"
	"strings"
	"testing"
)

const aliasQuery = "service inspect --format " + aliasesQuery + " "

func withAliases(s ServiceSpec, declared ...string) ServiceSpec {
	s.Aliases = append([]string{s.ServiceName}, declared...)
	return s
}

func aliasRenamedSpec(from string, live bool) ServiceSpec {
	s := withAliases(baseSpec())
	s.RenamedFrom = from
	s.TakesOverPredecessor = live
	return s
}

func networkArgs(argv []string) []string {
	var out []string
	for i := 0; i < len(argv)-1; i++ {
		if argv[i] == "--network" {
			out = append(out, "--network", argv[i+1])
		}
	}
	return out
}

func TestADeclaredAliasMissingFromTheLiveServiceIsRemovedAndCreatedAgain(t *testing.T) {
	r := liveService(newScript(), "dev-qits-gateway", "", "", "", "qits-net").on(aliasQuery+"dev-qits-gateway", ok(""))
	d := newTestDriver(t, r)
	out, err := d.Apply(context.Background(), withAliases(baseSpec(), "registry.dev.localhost"))
	if err != nil || out != ApplyApplied {
		t.Fatalf("%v %v", out, err)
	}
	if r.count("service update") != 0 {
		t.Fatal("an update could never carry the alias")
	}
	if rm := r.only(t, "service rm"); !slices.Equal(rm, []string{"service", "rm", "dev-qits-gateway"}) {
		t.Fatalf("rm %q", rm)
	}
	create := r.only(t, "service create")
	if !contains(create, "--name", "dev-qits-gateway") || !contains(create, "--network", "name=qits-net,alias=dev-qits-gateway,alias=registry.dev.localhost") {
		t.Fatalf("create %q", create)
	}
	if r.count(drainQuery) == 0 {
		t.Fatal("the task is waited out before the successor starts")
	}
}

func TestADeclaredAliasTheLiveServiceAlreadyAnswersToIsAnOrdinaryUpdate(t *testing.T) {
	r := liveService(newScript(), "dev-qits-gateway", "", "", "", "qits-net").
		on(aliasQuery+"dev-qits-gateway", ok("dev-qits-gateway\nregistry.dev.localhost\n"))
	d := newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), withAliases(baseSpec(), "registry.dev.localhost")); err != nil {
		t.Fatal(err)
	}
	if r.count("service rm") != 0 || r.count("service update") != 1 {
		t.Fatalf("it recreates once, not every time: %v", r.joined())
	}
}

func TestALiveServiceWithAliasesAndNoDeclarationsIsUpdatedAndNotRecreated(t *testing.T) {
	// The rule is one-directional: only a declared alias that is missing recreates. An alias the
	// live service carries that nothing declares is none.
	r := liveService(newScript(), "dev-qits-gateway", "", "", "", "qits-net").
		on(aliasQuery+"dev-qits-gateway", ok("registry.dev.localhost\nan-alias-an-operator-added-by-hand\n"))
	d := newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), withAliases(baseSpec(), "registry.dev.localhost")); err != nil {
		t.Fatal(err)
	}
	if r.count("service rm") != 0 || r.count("service update") != 1 {
		t.Fatalf("nothing is ever recreated to remove an alias: %v", r.joined())
	}
}

func TestAnApplicationThatDeclaresNoAliasIsNotEvenAskedAboutThem(t *testing.T) {
	r := liveService(newScript(), "dev-qits-gateway", "", "", "", "qits-net")
	d := newTestDriver(t, r)
	// Its own wire alias is no declaration: every service answers to it.
	if _, err := d.Apply(context.Background(), withAliases(baseSpec())); err != nil {
		t.Fatal(err)
	}
	if r.count(aliasQuery) != 0 || r.count("service rm") != 0 || r.count("service update") != 1 {
		t.Fatalf("calls %v", r.joined())
	}
}

func TestAnAliasInspectThatCannotAnswerRecreatesNothing(t *testing.T) {
	r := liveService(newScript(), "dev-qits-gateway", "", "", "", "qits-net").
		on(aliasQuery+"dev-qits-gateway", fail("Error: No such service"))
	d := newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), withAliases(baseSpec(), "registry.dev.localhost")); err != nil {
		t.Fatal(err)
	}
	if r.count("service rm") != 0 || r.count("service update") != 1 {
		t.Fatalf("a failed inspect is never a reason to remove: %v", r.joined())
	}
}

func TestTheDeployersOwnServiceIsNeverRemovedToGiveItAnAlias(t *testing.T) {
	r := liveService(selfScript("dev-qits-gateway"), "dev-qits-gateway", "", "", "", "qits-net").
		on(aliasQuery+"dev-qits-gateway", ok(""))
	d := newTestDriver(t, r)
	asSelf(t, "me")
	out, err := d.Apply(context.Background(), withAliases(baseSpec(), "registry.dev.localhost"))
	if err != nil || out != ApplyHandedOff {
		t.Fatalf("%v %v", out, err)
	}
	if r.count("service rm") != 0 || r.count(aliasQuery) != 0 {
		t.Fatalf("a self-update does not even ask: %v", r.joined())
	}
}

func TestTheSeedTwinIsRemovedBeforeTheSuccessorTakesItsAliasAndPorts(t *testing.T) {
	r := absentService(newScript(), "dev-qits-gateway").on(idQuery+"qits_dev-qits-gateway", ok("twin123\n"))
	d := newTestDriver(t, r)
	out, err := d.Apply(context.Background(), baseSpec())
	if err != nil || out != ApplyApplied {
		t.Fatalf("%v %v", out, err)
	}
	if rm := r.only(t, "service rm"); !slices.Equal(rm, []string{"service", "rm", "qits_dev-qits-gateway"}) {
		t.Fatalf("rm %q", rm)
	}
	calls := r.joined()
	rmAt := slices.Index(calls, "service rm qits_dev-qits-gateway")
	createAt := slices.IndexFunc(calls, func(c string) bool { return strings.HasPrefix(c, "service create") })
	if rmAt < 0 || createAt < 0 || rmAt > createAt {
		t.Fatalf("the twin goes before the successor is created: %v", calls)
	}
}

func TestNoTwinMeansNoRemoval(t *testing.T) {
	r := absentService(newScript(), "dev-qits-gateway")
	d := newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), baseSpec()); err != nil {
		t.Fatal(err)
	}
	if r.count("service rm") != 0 || r.count("service create") != 1 {
		t.Fatalf("calls %v", r.joined())
	}
}

func TestARenamedServiceAnswersOnItsPredecessorsWireAddressToo(t *testing.T) {
	d := newTestDriver(t, newScript())
	argv := createArgv(d, aliasRenamedSpec("qits-platform-gateway", false))
	if got := networkArgs(argv); !slices.Equal(got, []string{"--network", "name=qits-net,alias=dev-qits-gateway,alias=dev-qits-platform-gateway"}) {
		t.Fatalf("networks %q", got)
	}
}

func TestTheDerivedAliasFollowsWhatTheSpecDeclares(t *testing.T) {
	d := newTestDriver(t, newScript())
	s := aliasRenamedSpec("qits-platform-gateway", false)
	s.Aliases = append(s.Aliases, "registry.dev.localhost")
	if got := networkArgs(createArgv(d, s)); !slices.Equal(got, []string{"--network", "name=qits-net,alias=dev-qits-gateway,alias=registry.dev.localhost,alias=dev-qits-platform-gateway"}) {
		t.Fatalf("networks %q", got)
	}
}

func TestNoRenamedFromIsTheArgvItAlwaysWas(t *testing.T) {
	d := newTestDriver(t, newScript())
	plain := createArgv(d, withAliases(baseSpec()))
	s := withAliases(baseSpec())
	s.RenamedFrom = ""
	if !slices.Equal(plain, createArgv(d, s)) {
		t.Fatal("argv changed")
	}
	// renamed_from naming the application itself derives nothing either.
	s.RenamedFrom = s.ApplicationName
	if got := networkArgs(createArgv(d, s)); !slices.Equal(got, []string{"--network", "name=qits-net,alias=dev-qits-gateway"}) {
		t.Fatalf("networks %q", got)
	}
}

func TestASuccessorTakingOverAServingPredecessorIsRecreatedOnceForTheOldAddress(t *testing.T) {
	r := liveService(newScript(), "dev-qits-gateway", "", "", "", "qits-net").
		on(aliasQuery+"dev-qits-gateway", ok("dev-qits-gateway\n"))
	d := newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), aliasRenamedSpec("qits-platform-gateway", true)); err != nil {
		t.Fatal(err)
	}
	r.only(t, "service rm dev-qits-gateway")
	if !strings.Contains(strings.Join(r.only(t, "service create"), " "), "alias=dev-qits-platform-gateway") {
		t.Fatalf("calls %v", r.joined())
	}
}

func TestASuccessorWhoseAliasIsLiveIsUpdatedInPlaceRatherThanRecreatedAgain(t *testing.T) {
	r := liveService(newScript(), "dev-qits-gateway", "", "", "", "qits-net").
		on(aliasQuery+"dev-qits-gateway", ok("dev-qits-gateway\ndev-qits-platform-gateway\n"))
	d := newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), aliasRenamedSpec("qits-platform-gateway", true)); err != nil {
		t.Fatal(err)
	}
	if r.count("service rm") != 0 || r.count("service update") != 1 {
		t.Fatalf("calls %v", r.joined())
	}
}

func TestASuccessorOfAScaledDownShellIsNeverRecreatedForTheOldAddress(t *testing.T) {
	// The old address answers nothing today, and a recreate would take the service down for it:
	// the alias rides the next create, and this is the ordinary update without an inspect.
	r := liveService(newScript(), "dev-qits-gateway", "", "", "", "qits-net").on(aliasQuery+"dev-qits-gateway", ok(""))
	d := newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), aliasRenamedSpec("qits-platform-gateway", false)); err != nil {
		t.Fatal(err)
	}
	if r.count("service rm") != 0 || r.count("service update") != 1 || r.count(aliasQuery) != 0 {
		t.Fatalf("calls %v", r.joined())
	}
}
