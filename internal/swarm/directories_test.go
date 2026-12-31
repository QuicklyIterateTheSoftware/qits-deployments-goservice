package swarm_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

func TestPrivateVolumesDefaultToManagedDirectories(t *testing.T) {
	d, f, _ := newDriver(t)
	s := specOf("qits-githost-goservice")
	s.ServiceName = "dev-qits-githost-goservice"
	s.ProjectSlug = "qits"
	s.Component = "qits-githost"
	s.Volumes = []spec.VolumeSpec{{Name: "data", Target: "/data", Scope: spec.VolumePrivate}}

	if _, err := d.Apply(context.Background(), s); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	bodies := f.Control.Defined()
	if len(bodies) != 1 {
		t.Fatalf("expected 1 nodes-control request, got %d", len(bodies))
	}
	req := bodies[0]
	if req.Project != "qits" || req.Component != "qits-githost" {
		t.Fatalf("project=%q component=%q, want qits/qits-githost", req.Project, req.Component)
	}
	if len(req.Volumes) != 0 {
		t.Fatalf("expected no Docker volumes, got %+v", req.Volumes)
	}
	if len(req.Directories) != 1 || req.Directories[0] != (nodescontrol.Directory{Name: "data", Path: "/data"}) {
		t.Fatalf("directories=%+v, want [{Name:data Path:/data}]", req.Directories)
	}
	// Dropping the managed directory on the next deploy must be refused unless retired-mounts names it.
	s2 := s
	s2.DeploymentID = "dep-3"
	s2.Volumes = nil
	if _, err := d.Apply(context.Background(), s2); err == nil || !strings.Contains(err.Error(), "/srv/qits/qits-githost/data") || !strings.Contains(err.Error(), "retired-mounts: /data") {
		t.Fatalf("expected dropped directory refusal, got %v", err)
	}
}

func TestLegacyDockerVolumePreservedUntilExplicitCutover(t *testing.T) {
	d, f, _ := newDriver(t)
	svc := live("a")
	svc.Mounts = []string{"a-data|/data"}
	f.Put("dev-a", svc)

	s := specOf("a")
	s.ProjectSlug = "qits"
	s.Component = "comp-a"
	s.Volumes = []spec.VolumeSpec{{Name: "data", Target: "/data", Scope: spec.VolumePrivate}}

	// Ordinary redeploy preserves the live Docker named volume.
	if _, err := d.Apply(context.Background(), s); err != nil {
		t.Fatalf("ordinary Apply: %v", err)
	}
	req := f.Control.Defined()[0]
	if len(req.Directories) != 0 || len(req.Volumes) != 1 || req.Volumes[0].Name != "a-data" {
		t.Fatalf("ordinary redeploy should keep Docker volume: volumes=%+v dirs=%+v", req.Volumes, req.Directories)
	}

	// Explicit cutover switches to /srv/<project>/<component>/<name>.
	sCut := s
	sCut.DeploymentID = "dep-cutover"
	sCut.CutoverStorage = true
	if _, err := d.Apply(context.Background(), sCut); err != nil {
		t.Fatalf("cutover Apply: %v", err)
	}
	reqCut := f.Control.Defined()[1]
	if reqCut.Project != "qits" || reqCut.Component != "comp-a" || len(reqCut.Volumes) != 0 || len(reqCut.Directories) != 1 || reqCut.Directories[0].Name != "data" {
		t.Fatalf("cutover should emit managed directory: %+v", reqCut)
	}

	// Subsequent ordinary redeploy stays on the managed directory.
	sNext := s
	sNext.DeploymentID = "dep-next"
	if _, err := d.Apply(context.Background(), sNext); err != nil {
		t.Fatalf("post-cutover Apply: %v", err)
	}
	reqNext := f.Control.Defined()[2]
	if len(reqNext.Volumes) != 0 || len(reqNext.Directories) != 1 || reqNext.Directories[0].Name != "data" {
		t.Fatalf("post-cutover deploy should stay on directory: %+v", reqNext)
	}
}

func TestCutoverStillRefusesDroppingOtherMounts(t *testing.T) {
	d, f, _ := newDriver(t)
	svc := live("a")
	svc.Mounts = []string{"a-data|/data", "a-extra|/extra"}
	f.Put("dev-a", svc)

	s := specOf("a")
	s.ProjectSlug = "qits"
	s.Component = "comp-a"
	s.CutoverStorage = true
	s.Volumes = []spec.VolumeSpec{{Name: "data", Target: "/data", Scope: spec.VolumePrivate}}

	if _, err := d.Apply(context.Background(), s); err == nil || !strings.Contains(err.Error(), "a-extra at /extra") {
		t.Fatalf("expected refusal for dropped /extra mount during cutover, got %v", err)
	}
}

func TestRefuseLossesProtectsDirectoriesField(t *testing.T) {
	d, f, _ := newDriver(t)
	svc := live("a")
	f.Put("dev-a", svc)
	f.Control.Lost = true
	yes := true
	path := "/data"
	f.Control.Comparison = &nodescontrol.Comparison{
		Found: &yes,
		Changes: []nodescontrol.Change{
			{Field: "directories", Name: &path, Change: "removed"},
		},
	}

	s := specOf("a")
	if _, err := d.Apply(context.Background(), s); err == nil || !strings.Contains(err.Error(), "/data") || !strings.Contains(err.Error(), "retired-mounts") {
		t.Fatalf("expected refuseLosses to block removed directory, got %v", err)
	}
}

func TestStorageOfAndMountsOfReportDirectoriesAndVolumes(t *testing.T) {
	d, f, _ := newDriver(t)
	volSvc := live("legacy")
	volSvc.Mounts = []string{"legacy-data|/data"}
	f.Put("dev-legacy", volSvc)

	dirSvc := live("modern")
	dirSvc.Mounts = []string{"/srv/qits/modern/data|/data"}
	f.Put("dev-modern", dirSvc)

	stateless := live("plain")
	f.Put("dev-plain", stateless)

	storageOf := d.StorageOf(context.Background())
	if st, vols := storageOf("dev-legacy"); st != "docker-volume" || !slices.Equal(vols, []string{"legacy-data"}) {
		t.Fatalf("legacy: storage=%q vols=%v", st, vols)
	}
	if st, vols := storageOf("dev-modern"); st != "directory" || len(vols) != 0 {
		t.Fatalf("modern: storage=%q vols=%v", st, vols)
	}
	if st, vols := storageOf("dev-plain"); st != "" || len(vols) != 0 {
		t.Fatalf("plain: storage=%q vols=%v", st, vols)
	}

	home := d.HomeOf("dev-modern")
	vols, paths, err := d.MountsOf(context.Background(), swarm.Copy{Service: "dev-modern", ID: home.ID})
	if err != nil {
		t.Fatalf("MountsOf: %v", err)
	}
	if len(vols) != 0 || !slices.Equal(paths, []string{"/srv/qits/modern/data"}) {
		t.Fatalf("MountsOf: vols=%v paths=%v", vols, paths)
	}
}

func TestNewSharedDockerVolumeRefused(t *testing.T) {
	d, f, _ := newDriver(t)
	s := specOf("cache-user")
	s.ProjectSlug = "qits"
	s.Component = "cache-comp"
	s.Volumes = []spec.VolumeSpec{{Name: "qits_shared_m2", Target: "/m2", Scope: spec.VolumeShared}}

	if _, err := d.Apply(context.Background(), s); err == nil || !strings.Contains(err.Error(), "not allowed") {
		t.Fatalf("expected refusal for new shared Docker volume, got %v", err)
	}
	if len(f.Control.Defined()) != 0 {
		t.Fatalf("expected zero nodes-control calls, got %d", len(f.Control.Defined()))
	}
}

func TestNewPrivateVolumeWithoutProjectRefused(t *testing.T) {
	d, f, _ := newDriver(t)
	s := specOf("no-project-app")
	s.Volumes = []spec.VolumeSpec{{Name: "data", Target: "/data", Scope: spec.VolumePrivate}}

	if _, err := d.Apply(context.Background(), s); err == nil || !strings.Contains(err.Error(), "new Docker named volumes are not allowed") {
		t.Fatalf("expected refusal for new private volume without project, got %v", err)
	}
	if len(f.Control.Defined()) != 0 {
		t.Fatalf("expected zero nodes-control calls, got %d", len(f.Control.Defined()))
	}
}
