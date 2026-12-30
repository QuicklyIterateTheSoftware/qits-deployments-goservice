package swarm_test

// Services in two swarms (qits-5935): one that says nothing makes only its own services unknown.

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm/swarmtest"
)

// twoSwarms has dev-a in the platform's own swarm and dev-b on workstation.
func twoSwarms(t *testing.T) (d *swarm.Driver, own, other *swarmtest.Docker, logs interface{ String() string }) {
	d, own, buf := newDriver(t)
	other = own.Elsewhere("swarm-2", "workstation")
	own.Put("dev-a", live("a"))
	b := live("b")
	b.Labels[domain.LabelHosts] = "b"
	other.Put("dev-b", b)
	if home := d.HomeOf("dev-b"); home.Swarm != "swarm-2" || d.HomeOf("dev-a").Swarm != "" {
		t.Fatalf("%+v", home)
	}
	return d, own, other, buf
}

func names(services []domain.LabelledService) (out []string) {
	for _, s := range services {
		out = append(out, s.Service)
	}
	return out
}

func TestTheServicesOfTwoSwarmsAreKnown(t *testing.T) {
	d, own, _, _ := twoSwarms(t)
	ctx := context.Background()
	own.Put("dev-b", &swarmtest.Service{Image: "x/other:1", Tasks: "Running", ByHand: true}) // a namesake of the one elsewhere
	if all, ok := d.LabelledServices(ctx); !ok || !slices.Equal(names(all), []string{"dev-a", "dev-b"}) || all[1].Label(domain.LabelHosts) != "b" {
		t.Fatalf("%v, %v", all, ok)
	}
	for service, node := range map[string]string{"dev-a": "n1", "dev-b": "workstation"} {
		if got := d.NodesOf(ctx)(service); got != node || !d.Observe(ctx, service).Healthy() {
			t.Errorf("%s runs on %q", service, got)
		}
	}
	for _, app := range []string{"a", "b"} {
		if _, err := d.Apply(ctx, specOf(app)); err != nil {
			t.Fatal(err)
		}
	}
	if sent := own.Control.Defined(); len(sent) != 2 || sent[0].Swarm != swarmtest.SwarmID || sent[1].Swarm != "swarm-2" {
		t.Fatalf("%+v", sent)
	}
	if err := d.RemoveService(ctx, "dev-b"); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Apply(ctx, specOf("a")); err != nil || own.Service("dev-b") == nil {
		t.Fatalf("the namesake was touched: %v", err)
	}
}

func TestASilentSwarmMakesOnlyItsOwnServicesUnknown(t *testing.T) {
	d, own, other, logs := twoSwarms(t)
	ctx := context.Background()
	d.Nodes.Pace.Patience = 5 * time.Second
	other.Silent(time.Now().Add(-10 * time.Minute))
	begun := time.Now()

	if d.ServiceGone(ctx, "dev-b") {
		t.Error("it is taken for gone")
	}
	if p := d.Observe(ctx, "dev-b"); !p.Unanswered || p.Healthy() {
		t.Errorf("it is observed as %+v", p)
	}
	for what, known := range map[string]func() bool{
		"every service": func() bool { _, ok := d.LabelledServices(ctx); return ok },
		"the image":     func() bool { _, ok := d.RunningImage(ctx, "dev-b"); return ok },
		"the replicas":  func() bool { _, ok := d.DesiredReplicas(ctx, "dev-b"); return ok },
		"the crashes": func() bool {
			_, ok := d.Crashes(ctx, "dev-b", "dep-1", time.Now(), time.Now())
			return ok
		},
		"that it serves":     func() bool { return d.ServesDeployment(ctx, specOf("b")) },
		"that it can change": func() bool { return d.ReadyAtNodes(ctx, "dev-b") },
	} {
		if known() {
			t.Errorf("%s is said to be known", what)
		}
	}
	want := []domain.UnknownService{{Service: "dev-b", Application: "env:b", Dark: true}}
	known, unknown, ok := d.KnownServices(ctx)
	if !ok || !slices.Equal(names(known), []string{"dev-a"}) || !slices.Equal(unknown, want) {
		t.Errorf("services %v, %+v, %v", known, unknown, ok)
	}
	if known, dark, ok := d.ServicesInReach(ctx); !ok || !slices.Equal(names(known), []string{"dev-a"}) || !slices.Equal(dark, want) {
		t.Errorf("in reach %v, %+v, %v", known, dark, ok)
	}
	if _, unknown, ok := d.PublishedPorts(ctx); !ok || len(unknown) != 1 {
		t.Errorf("the ports of %+v are not known, %v", unknown, ok)
	}
	if last, ok := (swarm.LastSaid{Driver: d}).LabelledServices(ctx); !ok || len(last) != 2 || last[1].Label(domain.LabelHosts) != "b" {
		t.Errorf("last said %v, %v", last, ok)
	}
	if d.NodesOf(ctx)("dev-b") != "workstation" {
		t.Error("its node is not known")
	}

	// Nothing is changed there, and nothing removed of an environment that it may belong to.
	if _, err := d.Apply(ctx, specOf("b")); !errors.Is(err, swarm.ErrNotKnown) || !strings.Contains(err.Error(), "workstation") {
		t.Errorf("a version was applied: %v", err)
	}
	self := live("self")
	self.Labels[domain.LabelEnvironment], self.Labels[domain.LabelApplication] = "stage", "stage:self"
	own.Put("dev-self", self)
	d.Cfg.Self = "dev-self"
	if err := d.RemoveEnvironmentContainers(ctx, "env"); !errors.Is(err, swarm.ErrNotKnown) {
		t.Errorf("an environment was removed: %v", err)
	}
	if calls := own.Control.Called(); len(calls) != 0 {
		t.Errorf("nodes-control was asked for %q", calls)
	}

	// The other one is as ever.
	if !d.Observe(ctx, "dev-a").Healthy() || !d.ServiceGone(ctx, "dev-gone") || !d.ReadyAtNodes(ctx, "dev-a") {
		t.Error("the services of the platform's own swarm are not known")
	}
	if _, err := d.Apply(ctx, specOf("a")); err != nil {
		t.Error(err)
	}
	if took := time.Since(begun); took > d.Nodes.Pace.Patience {
		t.Errorf("somebody waited for the silent swarm: %s", took)
	}

	time.Sleep(2 * swarmtest.Pace().Away)
	for range 3 {
		d.KnownServices(ctx)
	}
	if n := strings.Count(logs.String(), "it is not known what runs in a swarm"); n != 1 {
		t.Errorf("%d warnings: %s", n, logs)
	}
	other.Silent(time.Time{})
	if _, err := d.Apply(ctx, specOf("b")); err != nil || !d.Observe(ctx, "dev-b").Healthy() {
		t.Errorf("it is not known again: %v", err)
	}
	if !strings.Contains(logs.String(), "it is known again what runs in a swarm") {
		t.Error("nobody is told that it is known again")
	}
}

// It holds the other way round as well.
func TestTheServicesElsewhereAreKnownWhileThePlatformsOwnSwarmIsSilent(t *testing.T) {
	d, own, _, _ := twoSwarms(t)
	ctx := context.Background()
	own.Silent(time.Now().Add(-10 * time.Minute))
	if !d.Observe(ctx, "dev-b").Healthy() || d.NodesOf(ctx)("dev-a") != "n1" {
		t.Error("nothing is known of the other swarm")
	}
	if !d.Observe(ctx, "dev-a").Unanswered || d.ServiceGone(ctx, "dev-a") || d.ServiceGone(ctx, "dev-gone") {
		t.Error("something is concluded from the silent one")
	}
	if _, _, ok := d.KnownServices(ctx); ok {
		t.Error("it is said to be known which services there are")
	}
}

func TestASwarmThatNodesControlDoesNotKnowHasNoServiceThatIsGone(t *testing.T) {
	d, _, _, _ := twoSwarms(t)
	ctx := context.Background()
	home := d.HomeOf("dev-b")
	home.Swarm = "swarm-3"
	d.Nodes.Pace.Fresh = time.Hour
	d.LabelledServices(ctx)
	if err := d.Nodes.Homes.Set(ctx, home); err != nil {
		t.Fatal(err)
	}
	// At once, while the last look has not asked for it, and after the next one.
	for range 2 {
		if _, unknown, ok := d.KnownServices(ctx); d.ServiceGone(ctx, "dev-b") || !ok || len(unknown) != 1 {
			t.Fatalf("%+v, %v", unknown, ok)
		}
		d.Nodes.Pace.Fresh = 0
	}
}

// A process that starts finds its own swarm although it has services in both.
func TestThePlatformsOwnSwarmIsFoundBesideAnotherOne(t *testing.T) {
	d, own, _, _ := twoSwarms(t)
	next := own.Driver(t, swarm.Config{}, d.Nodes.Homes)
	if all, ok := next.LabelledServices(context.Background()); !ok || len(all) != 2 || next.NodesOf(context.Background())("dev-a") != "n1" {
		t.Fatalf("%v, %v", all, ok)
	}
}

// One that nodes-control lost is taken over again where it runs.
func TestATakeoverStaysInTheSwarmOfTheService(t *testing.T) {
	d, own, other, _ := twoSwarms(t)
	ctx := context.Background()
	before := d.HomeOf("dev-b")
	own.Control.Forget(before.ID, false)
	if err := d.Retake(ctx, specOf("b"), "test"); err != nil {
		t.Fatal(err)
	}
	if home := d.HomeOf("dev-b"); home.State != homes.Nodes || home.Swarm != "swarm-2" || home.ID == before.ID || other.Service("dev-b") == nil {
		t.Fatalf("%+v", home)
	}
}

// Each look makes the same calls, however many swarms there are.
func TestASecondSwarmCostsNoFurtherCall(t *testing.T) {
	d, own, _, _ := twoSwarms(t)
	asked := func() (n int) { own.Control.Set(func() { n = own.Control.Asked }); return n }
	d.KnownServices(context.Background())
	before := asked()
	d.KnownServices(context.Background())
	if n := asked() - before; n != 2 {
		t.Fatalf("%d calls", n)
	}
}
