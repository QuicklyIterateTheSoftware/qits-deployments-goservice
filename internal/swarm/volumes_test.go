package swarm

import (
	"context"
	"slices"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

// The volume resolution of a renamed application (qits-4334), ported from the Java
// deployer's VolumeResolutionTest (qits-1772).

const volumeLs = "volume ls --quiet --filter name="

const (
	renamedApp = "qits-edge"
	renamedOld = "qits-platform-edge"
)

var (
	letsencrypt = spec.VolumeSpec{Scope: spec.VolumePrivate, Name: "letsencrypt", Target: "/work/.letsencrypt"}
	sharedM2    = spec.VolumeSpec{Scope: spec.VolumeShared, Name: "qits_shared_m2", Target: "/m2", ReadOnly: true}
)

func renamedSpec(renamedFrom string, volumes ...spec.VolumeSpec) ServiceSpec {
	s := baseSpec()
	s.ServiceName = "dev-" + renamedApp
	s.ApplicationName = renamedApp
	s.RenamedFrom = renamedFrom
	s.Volumes = volumes
	return s
}

// existing scripts the volumes the host has; every other name is absent.
func existing(r *scriptRunner, names ...string) *scriptRunner {
	for _, n := range names {
		r.on(volumeLs+n, ok(n+"\n"))
	}
	return r
}

func resolve(t *testing.T, r *scriptRunner, s ServiceSpec) (map[string]string, error) {
	t.Helper()
	return newTestDriver(t, r).resolvePrivateVolumes(context.Background(), s, nil)
}

func volumeCalls(r *scriptRunner) []string {
	var out []string
	for _, c := range r.joined() {
		if strings.HasPrefix(c, volumeLs) {
			out = append(out, strings.TrimPrefix(c, volumeLs))
		}
	}
	return out
}

func TestOwnVolumePresentMountsItsOwnAndNeverAsksAboutThePredecessors(t *testing.T) {
	r := existing(newScript(), renamedApp+"-letsencrypt", renamedOld+"-letsencrypt")
	got, err := resolve(t, r, renamedSpec(renamedOld, letsencrypt))
	if err != nil {
		t.Fatal(err)
	}
	if got["/work/.letsencrypt"] != renamedApp+"-letsencrypt" {
		t.Fatalf("got %v", got)
	}
	if calls := volumeCalls(r); !slices.Equal(calls, []string{renamedApp + "-letsencrypt"}) {
		t.Fatalf("asked %v", calls)
	}
}

func TestOwnAbsentAndPredecessorsPresentIsPinnedToThePredecessor(t *testing.T) {
	r := existing(newScript(), renamedOld+"-letsencrypt")
	got, err := resolve(t, r, renamedSpec(renamedOld, letsencrypt))
	if err != nil {
		t.Fatal(err)
	}
	if got["/work/.letsencrypt"] != renamedOld+"-letsencrypt" {
		t.Fatalf("got %v", got)
	}
	if calls := volumeCalls(r); !slices.Equal(calls, []string{renamedApp + "-letsencrypt", renamedOld + "-letsencrypt"}) {
		t.Fatalf("asked %v", calls)
	}
}

func TestNeitherPresentMountsItsOwn(t *testing.T) {
	got, err := resolve(t, newScript(), renamedSpec(renamedOld, letsencrypt))
	if err != nil {
		t.Fatal(err)
	}
	if got["/work/.letsencrypt"] != renamedApp+"-letsencrypt" {
		t.Fatalf("got %v", got)
	}
}

func TestAVolumeWhoseNameMerelyContainsTheAskedOneIsNotIt(t *testing.T) {
	// docker's name filter matches substrings: qits-certificates-ca-old is not qits-certificates-ca.
	r := newScript().on(volumeLs, ok("qits-platform-edge-letsencrypt-old\nx-qits-edge-letsencrypt\n"))
	got, err := resolve(t, r, renamedSpec(renamedOld, letsencrypt))
	if err != nil {
		t.Fatal(err)
	}
	if got["/work/.letsencrypt"] != renamedApp+"-letsencrypt" {
		t.Fatalf("got %v", got)
	}
}

func TestARenameBackFindsTheOriginalNamesOwnVolume(t *testing.T) {
	// A -> B -> A: the file now declares renamed_from: B, and A's own volume is still there.
	r := existing(newScript(), renamedApp+"-letsencrypt", "qits-edge-b-letsencrypt")
	got, err := resolve(t, r, renamedSpec("qits-edge-b", letsencrypt))
	if err != nil {
		t.Fatal(err)
	}
	if got["/work/.letsencrypt"] != renamedApp+"-letsencrypt" {
		t.Fatalf("got %v", got)
	}
}

func TestNoRenameResolvesItsOwnWithoutAskingTheHost(t *testing.T) {
	for _, noRename := range []string{"", "  ", renamedApp} {
		r := newScript()
		got, err := resolve(t, r, renamedSpec(noRename, letsencrypt, sharedM2))
		if err != nil {
			t.Fatal(err)
		}
		if got["/work/.letsencrypt"] != renamedApp+"-letsencrypt" || len(got) != 1 {
			t.Fatalf("renamedFrom=%q: got %v", noRename, got)
		}
		if len(r.calls) != 0 {
			t.Fatalf("renamedFrom=%q: asked %v", noRename, r.joined())
		}
	}
}

func TestASharedVolumeIsUnaffectedByARenameAndNeverAskedAbout(t *testing.T) {
	r := existing(newScript(), renamedOld+"-letsencrypt")
	s := renamedSpec(renamedOld, sharedM2, letsencrypt)
	d := newTestDriver(t, r)
	got, err := d.resolvePrivateVolumes(context.Background(), s, nil)
	if err != nil {
		t.Fatal(err)
	}
	mounts := valuesOf(d.buildCreateArgv(s, s.ServiceName, certSecretPair{}, nil, got), "--mount")
	want := []string{
		"type=volume,source=qits_shared_m2,target=/m2,readonly",
		"type=volume,source=" + renamedOld + "-letsencrypt,target=/work/.letsencrypt",
	}
	if !slices.Equal(mounts, want) {
		t.Fatalf("mounts %v, want %v", mounts, want)
	}
	for _, c := range volumeCalls(r) {
		if strings.Contains(c, "qits_shared_m2") {
			t.Fatalf("asked about the shared volume: %v", r.joined())
		}
	}
}

func TestAnUnknownOwnVolumeFailsNamingIt(t *testing.T) {
	r := newScript().on(volumeLs+renamedApp+"-letsencrypt", fail("Cannot connect to the Docker daemon"))
	got, err := resolve(t, r, renamedSpec(renamedOld, letsencrypt))
	if err == nil || got != nil {
		t.Fatalf("nothing resolved on a guess: %v %v", got, err)
	}
	if !strings.Contains(err.Error(), renamedApp+"-letsencrypt") || !strings.Contains(err.Error(), "Cannot connect to the Docker daemon") {
		t.Fatalf("got %v", err)
	}
}

func TestAnUnknownPredecessorVolumeFailsNamingIt(t *testing.T) {
	r := newScript().on(volumeLs+renamedOld+"-letsencrypt", runErr("context deadline exceeded"))
	_, err := resolve(t, r, renamedSpec(renamedOld, letsencrypt))
	if err == nil || !strings.Contains(err.Error(), renamedOld+"-letsencrypt") || !strings.Contains(err.Error(), "context deadline exceeded") {
		t.Fatalf("got %v", err)
	}
}

// --- through Apply ------------------------------------------------------------------------------

func certificatesSpec() ServiceSpec {
	s := baseSpec()
	s.ServiceName = "dev-qits-certificates-goservice"
	s.ApplicationName = "qits-certificates-goservice"
	s.RenamedFrom = "qits-certificates"
	s.Volumes = []spec.VolumeSpec{{Scope: spec.VolumePrivate, Name: "ca", Target: "/work/ca"}}
	return s
}

func TestCreatingTheCertificatesServiceMountsTheCaItsPredecessorLeft(t *testing.T) {
	r := existing(absentService(newScript(), "dev-qits-certificates-goservice"), "qits-certificates-ca")
	d := newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), certificatesSpec()); err != nil {
		t.Fatal(err)
	}
	got := valuesOf(r.only(t, "service create"), "--mount")
	want := []string{"type=volume,source=qits-certificates-ca,target=/work/ca"}
	if !slices.Equal(got, want) {
		t.Fatalf("mounts %v, want %v", got, want)
	}
}

func TestACreateWithoutARenameAsksTheHostNothingAboutVolumes(t *testing.T) {
	s := baseSpec()
	s.Volumes = []spec.VolumeSpec{{Scope: spec.VolumePrivate, Name: "data", Target: "/data"}}
	r := absentService(newScript(), s.ServiceName)
	d := newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	if n := r.count("volume "); n != 0 {
		t.Fatalf("asked the host about volumes: %v", r.joined())
	}
	got := valuesOf(r.only(t, "service create"), "--mount")
	if !slices.Equal(got, []string{"type=volume,source=qits-gateway-data,target=/data"}) {
		t.Fatalf("mounts %v", got)
	}
}

func TestACreateTheHostCannotAnswerForIsRefusedAndCreatesNothing(t *testing.T) {
	r := absentService(newScript(), "dev-qits-certificates-goservice").
		on(volumeLs, fail("Cannot connect to the Docker daemon"))
	d := newTestDriver(t, r)
	_, err := d.Apply(context.Background(), certificatesSpec())
	if err == nil || !strings.Contains(err.Error(), "qits-certificates-goservice-ca") {
		t.Fatalf("got %v", err)
	}
	if r.count("service create") != 0 {
		t.Fatalf("created on a guess: %v", r.joined())
	}
}

func TestARecreateTheHostCannotAnswerForLeavesTheLiveServiceRunning(t *testing.T) {
	// Live on another network (so recreated) and without the /work/ca mount (so resolved).
	r := liveService(newScript().on(volumeLs, fail("Cannot connect to the Docker daemon")),
		"dev-qits-certificates-goservice", "", "", "other|/other\n", "qits-other")
	d := newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), certificatesSpec()); err == nil {
		t.Fatal("a recreate the host cannot answer for is refused")
	}
	if r.count("service rm") != 0 || r.count("service create") != 0 {
		t.Fatalf("removed or created on a guess: %v", r.joined())
	}
}

func TestARecreateOfARenamedApplicationKeepsTheLiveMountAndAsksNothing(t *testing.T) {
	r := liveService(newScript(), "dev-qits-certificates-goservice", "", "", "qits-certificates-ca|/work/ca\n", "qits-other")
	d := newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), certificatesSpec()); err != nil {
		t.Fatal(err)
	}
	if r.count("volume ") != 0 {
		t.Fatalf("asked the host about a volume the service already mounts: %v", r.joined())
	}
	got := valuesOf(r.only(t, "service create"), "--mount")
	if !slices.Equal(got, []string{"type=volume,source=qits-certificates-ca,target=/work/ca"}) {
		t.Fatalf("mounts %v", got)
	}
}

func TestARecreateOfARenamedApplicationMissingTheMountIsResolvedAgainstTheHost(t *testing.T) {
	r := liveService(existing(newScript(), "qits-certificates-ca"),
		"dev-qits-certificates-goservice", "", "", "other|/other\n", "qits-other")
	d := newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), certificatesSpec()); err != nil {
		t.Fatal(err)
	}
	got := valuesOf(r.only(t, "service create"), "--mount")
	if !slices.Equal(got, []string{"type=volume,source=qits-certificates-ca,target=/work/ca"}) {
		t.Fatalf("mounts %v", got)
	}
}

// --- the deployment's own resolution (qits-4310 cutover step 3) ---------------------------------

func TestTheDeploymentsResolutionNamesThePinnedVolumes(t *testing.T) {
	r := existing(newScript(), renamedOld+"-letsencrypt")
	sources, pinned, err := newTestDriver(t, r).ResolvePrivateVolumes(context.Background(), renamedSpec(renamedOld, letsencrypt, sharedM2))
	if err != nil {
		t.Fatal(err)
	}
	if sources["/work/.letsencrypt"] != renamedOld+"-letsencrypt" || !slices.Equal(pinned, []string{renamedOld + "-letsencrypt"}) {
		t.Fatalf("sources %v pinned %v", sources, pinned)
	}
	r = existing(newScript(), renamedApp+"-letsencrypt")
	if _, pinned, err = newTestDriver(t, r).ResolvePrivateVolumes(context.Background(), renamedSpec(renamedOld, letsencrypt)); err != nil || len(pinned) != 0 {
		t.Fatalf("its own volume pins nothing: %v %v", pinned, err)
	}
}

func TestAResolvedSourceIsMountedWithoutAskingTheHostAgain(t *testing.T) {
	r := absentService(newScript(), "dev-"+renamedApp)
	s := renamedSpec(renamedOld, letsencrypt)
	s.PrivateVolumeSources = map[string]string{"/work/.letsencrypt": renamedOld + "-letsencrypt"}
	if _, err := newTestDriver(t, r).Apply(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	if calls := volumeCalls(r); len(calls) != 0 {
		t.Fatalf("asked %v", calls)
	}
	if !contains(r.only(t, "service create"), "--mount", "type=volume,source="+renamedOld+"-letsencrypt,target=/work/.letsencrypt") {
		t.Fatalf("create %v", r.joined())
	}
}

func TestARestoredPredecessorMountsItsOwnPrivateVolumes(t *testing.T) {
	got := PredecessorVolumeSources(renamedOld, []spec.VolumeSpec{letsencrypt, sharedM2})
	if len(got) != 1 || got["/work/.letsencrypt"] != renamedOld+"-letsencrypt" {
		t.Fatalf("got %v", got)
	}
}
