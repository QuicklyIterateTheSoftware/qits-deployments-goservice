package deploy

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/bus"
	"qits.wohlben.eu/qits-deployments-goservice/internal/repositorynames"
)

// renamedTo makes the git host know the repository by this name alone, as after a rename: the old one
// answers 404. The stored names are followed as main.go wires it, and no event has come yet.
func (h *harness) renamedTo(project, repoID, name string) {
	h.t.Helper()
	files := h.git.Config.Handler
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/githost/api/projects/"+project+"/repositories":
			_, _ = fmt.Fprintf(w, `{"repositories":[{"id":%q,"name":%q}],"entries":[],"wrapper":null}`, repoID, name)
		case strings.HasPrefix(r.URL.Path, "/git/"+project+"/"+name+"/"):
			files.ServeHTTP(w, r)
		default:
			http.NotFound(w, r)
		}
	}))
	h.t.Cleanup(srv.Close)
	h.e.GitHost.BaseURL = srv.URL
	h.e.GitHost.NameOf = (&repositorynames.Service{Pool: h.pool, GitHost: h.e.GitHost, Log: discardLog}).NameOf
}

// qits-5162: a version from before a rename is put back right after it, before the stored names are
// corrected.
func TestARollbackToAVersionFromBeforeARename(t *testing.T) {
	h := newHarness(t)
	for i, version := range []string{"1.0.0", "2.0.0"} {
		h.spec(version, "routes: /x\n")
		h.busRelease(fmt.Sprintf("01a295e7-0000-7000-8000-00000051620%d", i), bus.SoftwareReleasePayload{
			RepoID: "r1", Version: version, PackageName: "qits/qits-x", RepoName: sp("old"), ProjectID: sp("qits"),
		})
	}
	h.renamedTo("qits", "r1", "new")
	if _, err := h.e.Rollback(h.ctx, h.appID("qits-x"), &RollbackRequest{Version: "1.0.0", Reason: "r"}, "alice"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	if d := h.deployments("qits-x")[0]; d.Status != "ACTIVE" || deref(d.Version) != "1.0.0" || deref(d.Routes) != "/x" {
		t.Fatalf("deployed %+v", d)
	}
	for _, r := range h.requests("qits-x") {
		if deref(r.RepositoryName) != "new" {
			t.Fatalf("request %+v", r)
		}
	}
	// The file is missing under the new name too: that is no rename.
	h.git.forget("2.0.0", specPath)
	if _, err := h.e.Rollback(h.ctx, h.appID("qits-x"), &RollbackRequest{Version: "2.0.0", Reason: "r"}, "alice"); statusOf(t, err) != http.StatusConflict {
		t.Fatal(err)
	}
}

// A release from before the rename that is deployed after it reads its file under the new name.
func TestAReleaseFromBeforeARenameIsDeployedAfterIt(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	h.renamedTo("qits", "r1", "new")
	h.busRelease("01a295e7-0000-7000-8000-000000516210", bus.SoftwareReleasePayload{
		RepoID: "r1", Version: "1.0.0", PackageName: "qits/qits-x", RepoName: sp("old"), ProjectID: sp("qits"),
	})
	if d := h.deployments("qits-x"); len(d) != 1 || d[0].Status != "ACTIVE" || deref(d[0].Routes) != "/x" {
		t.Fatalf("deployed %+v", d)
	}
}
