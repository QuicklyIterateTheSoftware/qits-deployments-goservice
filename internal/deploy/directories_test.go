package deploy

import (
	"slices"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

func TestPrivateVolumesUseCatalogComponentAndSurviveGithostOutage(t *testing.T) {
	h := newHarness(t)
	h.git.setComponent("repo-gh", "qits-githost-goservice", "qits-githost")
	h.spec("1.0.0", "routes: /githost\nvolumes: private:data:/data\nupdate_order: stop-first\n")
	h.announce(rel{app: "qits-githost-goservice", version: "1.0.0", repo: "repo-gh", repoName: "qits-githost-goservice"})
	h.isNow("qits-githost-goservice", "1.0.0 ACTIVE")

	bodies := h.nodes.Defined()
	if len(bodies) != 1 {
		t.Fatalf("expected 1 request, got %d", len(bodies))
	}
	if bodies[0].Project != "qits" || bodies[0].Component != "qits-githost" {
		t.Fatalf("project=%q component=%q", bodies[0].Project, bodies[0].Component)
	}
	if len(bodies[0].Directories) != 1 || bodies[0].Directories[0] != (nodescontrol.Directory{Name: "data", Path: "/data"}) {
		t.Fatalf("directories=%+v", bodies[0].Directories)
	}

	// Even when the githost catalog endpoint is unavailable, the persisted component lets redeploys succeed.
	h.git.catalogFails = 503
	h.spec("1.0.1", "routes: /githost\nvolumes: private:data:/data\nupdate_order: stop-first\n")
	h.announce(rel{app: "qits-githost-goservice", version: "1.0.1", repo: "repo-gh", repoName: "qits-githost-goservice"})
	h.isNow("qits-githost-goservice", "1.0.1 ACTIVE")
	last := h.nodes.Defined()[len(h.nodes.Defined())-1]
	if last.Component != "qits-githost" || len(last.Directories) != 1 {
		t.Fatalf("expected cached component on outage, got %+v", last)
	}
}

func TestPrivateVolumesRefusedWithoutCatalogComponent(t *testing.T) {
	h := newHarness(t)
	h.git.noDefaultComponents = true
	h.spec("1.0.0", "routes: /orphan\nvolumes: private:data:/data\nupdate_order: stop-first\n")
	h.announce(rel{app: "orphan-app", version: "1.0.0", repo: "repo-orphan", repoName: "orphan-app"})
	h.isNow("orphan-app", "1.0.0 FAILED")
	mustContain(t, deref(h.deployments("orphan-app")[0].Detail), "no catalog component")
}

func TestLegacyVolumePreservedSurfacedInHomesAndCutOverExplicitly(t *testing.T) {
	h := newHarness(t)
	h.git.setComponent("repo-a", "a", "comp-a")
	h.spec("1.0.0", "routes: /a\nvolumes: private:data:/data\nupdate_order: stop-first\n")
	h.announce(rel{app: "a", version: "1.0.0", repo: "repo-a", repoName: "a"})
	h.isNow("a", "1.0.0 ACTIVE")

	// Simulate an existing live service still running on a legacy Docker named volume.
	h.docker.Service("dev-a").Mounts = []string{"a-data|/data"}

	homes, err := h.e.Homes(h.ctx)
	if err != nil {
		t.Fatalf("Homes: %v", err)
	}
	var gotHome *apigen.ServiceHome
	for i := range homes {
		if homes[i].Service == "dev-a" {
			gotHome = &homes[i]
		}
	}
	if gotHome == nil || gotHome.Storage != apigen.ServiceStorageDockerVolume || !slices.Equal(gotHome.UnmovedVolumes, []string{"a-data"}) {
		t.Fatalf("expected docker-volume with a-data, got %+v", gotHome)
	}

	// Ordinary redeploy keeps the legacy Docker volume.
	if _, err := h.e.Redeploy(h.ctx, h.appID("a")); err != nil {
		t.Fatalf("Redeploy: %v", err)
	}
	h.drain()
	h.isNow("a", "1.0.0 ACTIVE")
	afterOrdinary := h.nodes.Defined()[len(h.nodes.Defined())-1]
	if len(afterOrdinary.Directories) != 0 || len(afterOrdinary.Volumes) != 1 || afterOrdinary.Volumes[0].Name != "a-data" {
		t.Fatalf("ordinary redeploy should keep Docker volume: %+v", afterOrdinary)
	}

	// Explicit storage cutover switches to /srv/qits/comp-a/data.
	if _, err := h.e.RedeployWithOptions(h.ctx, h.appID("a"), RedeployOptions{CutoverStorage: true}); err != nil {
		t.Fatalf("RedeployWithOptions: %v", err)
	}
	h.drain()
	h.isNow("a", "1.0.0 ACTIVE")
	afterCutover := h.nodes.Defined()[len(h.nodes.Defined())-1]
	if afterCutover.Project != "qits" || afterCutover.Component != "comp-a" || len(afterCutover.Volumes) != 0 || len(afterCutover.Directories) != 1 {
		t.Fatalf("cutover should switch to managed directory: %+v", afterCutover)
	}

	homesAfter, err := h.e.Homes(h.ctx)
	if err != nil {
		t.Fatalf("Homes after cutover: %v", err)
	}
	for _, item := range homesAfter {
		if item.Service == "dev-a" {
			if item.Storage != apigen.ServiceStorageDirectory || len(item.UnmovedVolumes) != 0 {
				t.Fatalf("expected directory storage after cutover, got %+v", item)
			}
		}
	}
}

func TestRenameOnManagedDirectoryKeepsSameSrvPath(t *testing.T) {
	h := newRenameHarness(t)
	h.git.setComponent("repo-"+oldApp, oldApp, "shared-comp")
	h.git.setComponent("repo-"+newApp, newApp, "shared-comp")

	pred := h.deployPredecessor(idpOnly + "volumes: private:data:/data\n")
	if pred.Status != "ACTIVE" {
		t.Fatalf("predecessor %+v", pred)
	}
	if !slices.Contains(h.docker.Service(oldSvc).Mounts, "/srv/qits/shared-comp/data|/data") {
		t.Fatalf("predecessor mounts=%v", h.docker.Service(oldSvc).Mounts)
	}
	h.docker.ResetCalls()

	succ := h.deploySuccessor(newVer, idpOnly+"volumes: private:data:/data\n")
	if succ.Status != "ACTIVE" {
		t.Fatalf("successor %+v detail=%s", succ, deref(succ.Detail))
	}
	if !slices.Contains(h.docker.Service(newSvc).Mounts, "/srv/qits/shared-comp/data|/data") {
		t.Fatalf("successor should keep same /srv path, got mounts=%v", h.docker.Service(newSvc).Mounts)
	}
	// Predecessor must be stopped before successor starts so nodes-control does not return 409 directory-in-use.
	remove, create := h.at(isCall("service", "rm", oldSvc)), h.at(createOf(newSvc))
	if !(remove >= 0 && remove < create) {
		t.Fatalf("expected stop-old order for shared /srv directory: remove=%d create=%d", remove, create)
	}
}

func TestMoveRefusesServiceWithManagedSrvDirectory(t *testing.T) {
	m := newMoving(t)
	m.git.setComponent("repo-dir", "dir-app", "dir-comp")
	m.spec("1.0.0", "host: dir\nroutes: /dir\nexposure: private\ningress: direct\ntls: wildcard\nvolumes: private:data:/data\nupdate_order: start-first\n")
	m.announce(rel{app: "dir-app", version: "1.0.0", repo: "repo-dir", repoName: "dir-app"})
	m.isNow("dir-app", "1.0.0 ACTIVE")

	// Confirm the service actually runs on /srv/qits/dir-comp/data.
	home := m.driver.HomeOf("dev-dir-app")
	vols, paths, err := m.driver.MountsOf(m.ctx, swarm.Copy{Service: "dev-dir-app", ID: home.ID})
	if err != nil || len(vols) != 0 || !slices.Equal(paths, []string{"/srv/qits/dir-comp/data"}) {
		t.Fatalf("MountsOf: vols=%v paths=%v err=%v", vols, paths, err)
	}

	// qits-5145 move guard must refuse moving this service to another node.
	_, _, err = m.e.Move(m.ctx, m.appID("dir-app"), "workstation", true, "operator")
	if err == nil || !strings.Contains(err.Error(), "/srv/qits/dir-comp/data") {
		t.Fatalf("expected move guard refusal naming /srv/qits/dir-comp/data, got %v", err)
	}
}

func TestNewSharedDockerVolumeRefusedInDeploy(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /cache\nvolumes: shared:qits_shared_m2:/m2\n")
	h.announce(rel{app: "cache-app", version: "1.0.0", repo: "repo-cache", repoName: "cache-app"})
	h.isNow("cache-app", "1.0.0 FAILED")
	mustContain(t, deref(h.deployments("cache-app")[0].Detail), "not allowed")
}

func TestFailedRenameOnManagedDirectoryRestoresPredecessorOnSameDirectory(t *testing.T) {
	h := newRenameHarness(t)
	h.git.setComponent("repo-"+oldApp, oldApp, "shared-comp")
	h.git.setComponent("repo-"+newApp, newApp, "shared-comp")

	pred := h.deployPredecessor(idpOnly + "volumes: private:data:/data\n")
	if pred.Status != "ACTIVE" {
		t.Fatalf("predecessor %+v", pred)
	}
	h.docker.ResetCalls()
	h.failConvergence(newSvc, nil)

	succ := h.deploySuccessor(newVer, idpOnly+"volumes: private:data:/data\n")
	if succ.Status != "FAILED" {
		t.Fatalf("successor %+v", succ)
	}
	if h.deployments(oldApp)[0].Status != "ACTIVE" {
		t.Fatalf("predecessor should be restored ACTIVE, got %+v", h.deployments(oldApp)[0])
	}
	if !slices.Contains(h.docker.Service(oldSvc).Mounts, "/srv/qits/shared-comp/data|/data") {
		t.Fatalf("restored predecessor should mount /srv/qits/shared-comp/data, got mounts=%v", h.docker.Service(oldSvc).Mounts)
	}
}
