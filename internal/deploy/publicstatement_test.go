package deploy

// qits-5263: what the clients at qits-idp state that their services may publish.

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-integrations-golib/publicgrant"
)

// statedIdp is qits-idp with its service clients and what each states.
type statedIdp struct {
	mu      sync.Mutex
	clients map[string]publicgrant.Grant
	puts    []string // client ids
	lists   int
	old     bool // without the route
	refuses int  // the status of every PUT, 0 for none
	// projects is what each client names, named the client ids it was put for.
	projects map[string]string
	named    []string
}

func (f *statedIdp) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	id, sub, _ := strings.Cut(strings.Trim(strings.TrimPrefix(r.URL.Path, "/idp/api/service-clients"), "/"), "/")
	view := func(id string) map[string]any {
		out := map[string]any{"clientId": id, "source": "database"}
		if g := f.clients[id]; !g.Empty() {
			out["publicEndpoints"] = g
		}
		if p := f.projects[id]; p != "" {
			out["serviceProject"] = p
		}
		return out
	}
	_, known := f.clients[id]
	switch {
	case r.Method == http.MethodPost && id == "":
		var body struct{ ClientID string }
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.clients[body.ClientID] = publicgrant.Grant{}
		jsonReply(http.StatusCreated, map[string]string{"secret": "s"})(w, r)
	case r.Method == http.MethodGet && id == "":
		f.lists++
		out := []any{}
		for id := range f.clients {
			out = append(out, view(id))
		}
		jsonReply(http.StatusOK, out)(w, r)
	case !known || sub != "" && f.old:
		http.NotFound(w, r)
	case r.Method == http.MethodGet:
		jsonReply(http.StatusOK, view(id))(w, r)
	case r.Method == http.MethodDelete:
		delete(f.clients, id)
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodPut && f.refuses != 0:
		w.WriteHeader(f.refuses)
	case r.Method == http.MethodPut && sub == "service-project":
		var body struct{ Project string }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Project == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		f.named, f.projects[id] = append(f.named, id), body.Project
		jsonReply(http.StatusOK, view(id))(w, r)
	case r.Method == http.MethodPut:
		var g publicgrant.Grant
		if err := json.NewDecoder(r.Body).Decode(&g); err != nil || g.Validate("wohlben.eu") != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		f.puts, f.clients[id] = append(f.puts, id), g
		jsonReply(http.StatusOK, view(id))(w, r)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

// of is what a client states: "<path> <access> <cookies>" of each path, and "issuer".
func (f *statedIdp) of(id string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	g, ok := f.clients[id]
	if !ok {
		return "no client"
	}
	var out []string
	for _, p := range g.Normal().Paths {
		out = append(out, strings.TrimSpace(p.Path+" "+p.Access+" "+strings.Join(p.Cookies, ",")))
	}
	if g.Issuer {
		out = append(out, "issuer")
	}
	return strings.Join(out, "; ")
}

func (f *statedIdp) set(change func(*statedIdp)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change(f)
}

// project1ID is the id of proj-1 at qits-projects.
const project1ID = "0190a1b2-0000-7000-8000-000000000001"

type statedHarness struct {
	*harness
	idp    *statedIdp
	logs   *syncBuffer
	repos  map[string]map[string]string // the git host's repositories, name by id, of each project
	during []string                     // what dev-one stated each time its service was created or updated
}

func newStatedHarness(t *testing.T) *statedHarness {
	h := &statedHarness{harness: newIngressHarness(t), idp: &statedIdp{clients: map[string]publicgrant.Grant{}, projects: map[string]string{}}, logs: &syncBuffer{}}
	srv := newPeerServer(t)
	srv.handle(h.idp.ServeHTTP)
	h.e.Resources.Idp = &peers.IdpServiceClient{BaseURL: srv.URL + "/idp/api/service-clients", ClientID: "qits-deployments", ClientSecret: "s",
		Attempts: 1, Pause: time.Millisecond, Log: discardLog}
	h.e.Log = slog.New(slog.NewTextHandler(h.logs, nil))
	h.repos = map[string]map[string]string{"proj-1": {"repo-one": "one-service", "repo-two": "two-service"}, "qits": {"repo-core": "core-service"}}
	files := h.git.Config.Handler
	h.git.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		slug, ok := strings.CutPrefix(strings.TrimSuffix(r.URL.Path, "/repositories"), "/githost/api/projects/")
		if !ok {
			files.ServeHTTP(w, r)
			return
		}
		list := []map[string]string{}
		for id, name := range h.repos[slug] {
			list = append(list, map[string]string{"id": id, "name": name})
		}
		jsonReply(http.StatusOK, map[string]any{"repositories": list})(w, r)
	})
	// qits-projects knows both by their slugs, and proj-1 by its id too.
	h.projects.handle(func(w http.ResponseWriter, r *http.Request) {
		slug := strings.TrimPrefix(r.URL.Path, "/projects/api/projects/")
		if slug == project1ID {
			slug = "proj-1"
		}
		if h.repos[slug] == nil {
			jsonReply(http.StatusNotFound, map[string]string{"message": "no such project"})(w, r)
			return
		}
		jsonReply(http.StatusOK, map[string]any{"project": map[string]string{"slug": slug}})(w, r)
	})
	h.docker.SetScript(func(args []string) (swarm.CmdResult, bool) {
		if len(args) > 1 && args[0] == "service" && (args[1] == "create" && argAfter(args, "--name") == "dev-one" || args[1] == "update" && args[len(args)-1] == "dev-one") {
			h.during = append(h.during, h.idp.of("dev-one"))
		}
		return swarm.CmdResult{}, false
	})
	return h
}

// one ships version of the application one, which has an idp client.
func (h *statedHarness) one(version, entries string) {
	h.t.Helper()
	h.ships("one", version, "proj-1", idpOnly, entries)
}

func (h *statedHarness) status(app, want string) {
	h.t.Helper()
	if d := h.deployments(app)[0]; d.Status != want {
		h.t.Fatalf("%s is %s, want %s: %s", app, d.Status, want, deref(d.Detail))
	}
}

func (h *statedHarness) wants(app, want string) {
	h.t.Helper()
	if got := h.idp.of("dev-" + app); got != want {
		h.t.Fatalf("%s states %q, want %q", app, got, want)
	}
}

// observes is what each observation does.
func (h *statedHarness) observes() {
	h.e.Endpoints.Reconcile(h.ctx)
	h.e.settleStatements(h.ctx)
}

func (h *statedHarness) wantDuring(want string) {
	h.t.Helper()
	if len(h.during) == 0 || h.during[0] != want {
		h.t.Fatalf("while it was deployed %q was stated, want %q", h.during, want)
	}
	h.during = nil
}

func TestTheStatementFollowsTheReleases(t *testing.T) {
	h := newStatedHarness(t)
	h.one("1.0.0", "  - https: /join\n    cookies: [state]\n  - https: /join/sh\n    access: key\n") // no access is open
	h.status("one", "ACTIVE")
	h.wantDuring("/join open state; /join/sh key")
	h.wants("one", "/join open state; /join/sh key")

	h.one("1.0.1", "  - https: /join\n    access: key\n  - https: /new\n")
	h.wantDuring("/join key state; /join/sh key; /new open") // of both the narrower access and all cookies
	h.wants("one", "/join key; /new open")

	puts := len(h.idp.puts)
	h.observes()
	if len(h.idp.puts) != puts {
		t.Fatalf("written again without a difference: %v", h.idp.puts)
	}

	// Rolled back by swarm, and never started.
	h.docker.Outcome = func(string) (string, string) { return "rollback_completed", "it fails" }
	h.one("1.0.2", "  - https: /other\n")
	h.status("one", "ROLLED_BACK")
	h.wantDuring("/join key; /new open; /other open")
	h.wants("one", "/join key; /new open")
	h.docker.Outcome = nil

	h.one("1.0.3", "")
	h.wantDuring("/join key; /new open")
	h.wants("one", "")

	if _, err := h.e.Rollback(h.ctx, h.env.ID+":one", &RollbackRequest{Version: "1.0.1", Reason: "test"}, "somebody"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	h.status("one", "ACTIVE")
	h.wantDuring("/join key; /new open")
	h.wants("one", "/join key; /new open")

	if _, err := h.e.Retire(h.ctx, h.env.ID+":one", nil, "somebody"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	h.wants("one", "no client")
}

// The certificate that the new process gets during the deployment lasts for hours: a path that is gone
// must not open a part of one that is key now.
func TestAGonePathOpensNothingOfAKeyPath(t *testing.T) {
	h := newStatedHarness(t)
	h.one("1.0.0", "  - https: /a/b\n  - https: /c\n")
	h.during = nil
	h.one("1.0.1", "  - https: /a\n    access: key\n")
	h.wantDuring("/a key; /a/b key; /c open")
	h.wants("one", "/a key")
}

func TestAPathThatAnotherServiceHasIsStated(t *testing.T) {
	h := newStatedHarness(t)
	h.hasOldHostCookies(30)
	h.one("1.0.0", joinPath)
	h.ships("two", "1.0.1", "proj-1", idpOnly, "  - https: /join/x\n  - https: /mine\n"+closedPath)
	h.ships("three", "1.0.2", "proj-1", idpOnly, "  - https: /join\n    cookies: [c1, c2]\n") // over the limit as well
	h.wantHas("one /join, two /mine")
	h.wants("two", "/join/x open; /mine open") // not /closed
	h.wants("three", "")
	h.observes()
	h.wants("two", "/join/x open; /mine open")
	var contested []string
	rows, err := h.q.ListEndpoints(h.ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		if r.Contested {
			contested = append(contested, r.ApplicationName+" "+r.Target)
		}
	}
	if !slices.Equal(contested, []string{"two /join/x"}) {
		t.Fatalf("contested %v", contested)
	}
	// It is free: nothing has to be written.
	puts := len(h.idp.puts)
	h.one("1.0.3", "")
	h.wantHas("two /join/x, two /mine")
	h.wants("two", "/join/x open; /mine open")
	h.wants("one", "")
	if slices.Contains(h.idp.puts[puts:], "dev-two") {
		t.Fatal("two was written")
	}
}

// longPaths are n paths of 190 characters. 18 of them fit into 4 KiB.
func longPaths(prefix string, n int) string {
	var out strings.Builder
	for i := range n {
		fmt.Fprintf(&out, "  - https: /%s%02d%s\n", prefix, i, strings.Repeat("x", 187-len(prefix)))
	}
	return out.String()
}

func TestWhatDoesNotFitIntoAStatementIsRefused(t *testing.T) {
	h := newStatedHarness(t)
	h.one("1.0.0", longPaths("a", 20))
	h.status("one", "ACTIVE")
	h.ships("two", "1.0.1", "proj-1", idpOnly, "  - https: /two\n")
	h.wants("two", "/two open")
	refused, stated := 0, strings.Count(h.idp.of("dev-one"), "open")
	for _, e := range h.listed().Endpoints {
		if e.Refused != nil {
			refused++
			mustContain(t, *e.Refused, "does not fit into what the credential of one can state")
			mustContain(t, *e.Refused, "at most 4096")
		}
	}
	if refused == 0 || stated == 0 || refused+stated != 20 {
		t.Fatalf("%d refused, %d stated", refused, stated)
	}

	// Both releases together are over the limit: the new one alone.
	h.during = nil
	h.one("1.0.2", longPaths("b", 10))
	h.status("one", "ACTIVE")
	if len(h.during) == 0 || strings.Count(h.during[0], "/b") != 10 || strings.Contains(h.during[0], "/a") {
		t.Fatalf("%q", h.during)
	}
	mustContain(t, h.logs.String(), "cannot be stated together")
}

func TestAStatementThatCannotBeWrittenFailsTheDeployment(t *testing.T) {
	h := newStatedHarness(t)
	h.one("1.0.0", joinPath)
	h.idp.set(func(f *statedIdp) { f.refuses = http.StatusForbidden })
	h.during = nil
	h.one("1.0.1", joinPath+"  - https: /new\n")
	h.status("one", "FAILED")
	mustContain(t, deref(h.deployments("one")[0].Detail), "could not be stated at qits-idp: qits-idp public endpoints of service client dev-one answered 403; nothing was changed")
	if len(h.during) != 0 {
		t.Fatal("the service was changed")
	}
	// Who publishes nothing does not need it, nor who has no client.
	h.ships("two", "1.0.2", "proj-1", idpOnly, "")
	h.status("two", "ACTIVE")
	h.ships("three", "1.0.3", "proj-1", "", "  - https: /three\n")
	h.status("three", "ACTIVE")
}

func TestAnIdpWithoutStatementsStopsNothing(t *testing.T) {
	h := newStatedHarness(t)
	h.idp.set(func(f *statedIdp) { f.old = true })
	h.one("1.0.0", joinPath)
	h.status("one", "ACTIVE")
	h.wantHas("one /join")
	for range 3 {
		h.observes()
	}
	if n := strings.Count(h.logs.String(), "is not all stated"); n != 1 {
		t.Fatalf("said %d times: %s", n, h.logs.String())
	}
	h.idp.set(func(f *statedIdp) { f.old = false })
	h.observes()
	h.wants("one", "/join open")
}

func TestWhatIsStatedIsRepairedButNotDuringADeployment(t *testing.T) {
	h := newStatedHarness(t)
	h.one("1.0.0", joinPath)
	both := publicgrant.Grant{Host: "proj-1.public.wohlben.eu", Paths: []publicgrant.Path{{Path: "/join", Access: "open"}, {Path: "/new", Access: "open"}}}
	h.idp.set(func(f *statedIdp) { f.clients["dev-one"], f.clients["dev-stranger"] = both, both })
	left := h.seedDeployment(depSeed{app: "one", status: "STARTING", version: "1.0.1", container: "dev-one"})
	h.observes()
	h.wants("one", "/join open; /new open")
	if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment SET status = 'FAILED' WHERE id = $1", left.ID); err != nil {
		t.Fatal(err)
	}
	puts, lists := len(h.idp.puts), h.idp.lists
	h.observes()
	h.wants("one", "/join open")
	h.wants("stranger", "/join open; /new open") // no resource of the deployer
	if len(h.idp.puts) != puts+1 || h.idp.lists != lists+1 {
		t.Fatalf("%d writes, %d lists", len(h.idp.puts)-puts, h.idp.lists-lists)
	}
	h.idp.set(func(f *statedIdp) { f.clients["dev-one"] = publicgrant.Grant{} }) // a lost write
	h.observes()
	h.wants("one", "/join open")
}

func TestAnUnknownFileKeepsWhatIsStated(t *testing.T) {
	h := newStatedHarness(t)
	h.one("1.0.0", joinPath)
	puts := len(h.idp.puts)
	h.one("1.0.1", "  - nothing: 1\n")
	h.status("one", "ACTIVE")
	h.observes()
	h.wants("one", "/join open")
	if len(h.idp.puts) != puts {
		t.Fatal("it was written")
	}
}

func TestASuccessorStatesThePaths(t *testing.T) {
	h := newStatedHarness(t)
	h.one("1.0.0", joinPath)
	h.ships("next", "1.0.1", "proj-1", "application: next\nrenamed_from: one\n"+idpOnly, joinPath)
	h.status("next", "ACTIVE")
	h.wants("next", "/join open")
	h.wants("one", "no client")
}

// A kept process would keep the certificate that states the old access.
func TestANewStatementStartsANewProcess(t *testing.T) {
	h := newStatedHarness(t)
	for _, v := range []string{"1.0.0", "1.0.1", "1.0.2"} {
		h.docker.Digests["registry.qits.wohlben.eu/qits/one:"+v] = "registry.qits.wohlben.eu/qits/one@sha256:feed"
	}
	h.one("1.0.0", joinPath)
	h.one("1.0.1", joinPath)
	mustContain(t, deref(h.deployments("one")[0].Detail), "task kept")
	h.one("1.0.2", joinPath+"    access: key\n")
	if d := h.deployments("one")[0]; d.Status != "ACTIVE" || d.Detail != nil {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
	h.wants("one", "/join key")
}

func TestAPreviewStatesNothing(t *testing.T) {
	h := newStatedHarness(t)
	h.e.Settings.Driver = h.e
	h.one("1.0.0", joinPath)
	h.idp.set(func(f *statedIdp) { f.clients["dev-one"] = publicgrant.Grant{} })
	puts := len(h.idp.puts)
	if _, err := h.e.Settings.Preview(h.ctx, "one", "dev", ""); err != nil {
		t.Fatal(err)
	}
	if len(h.idp.puts) != puts {
		t.Fatal("a preview wrote a statement")
	}
}

// --- qits-5401 -----------------------------------------------------------------------------------

func (h *statedHarness) wantsProject(app, want string) {
	h.t.Helper()
	h.idp.mu.Lock()
	defer h.idp.mu.Unlock()
	if got := h.idp.projects["dev-"+app]; got != want {
		h.t.Fatalf("%s names the project %q, want %q", app, got, want)
	}
}

func TestTheCredentialOfAServiceNamesItsProject(t *testing.T) {
	h := newStatedHarness(t)
	during := ""
	h.docker.SetScript(func(args []string) (swarm.CmdResult, bool) {
		if len(args) > 1 && args[0] == "service" && args[1] == "create" && argAfter(args, "--name") == "dev-one" {
			h.idp.set(func(f *statedIdp) { during = f.projects["dev-one"] })
		}
		return swarm.CmdResult{}, false
	})
	h.one("1.0.0", "") // it publishes nothing
	h.status("one", "ACTIVE")
	h.wantsProject("one", "proj-1")
	if during != "proj-1" {
		t.Fatalf("the new process started with the project %q", during)
	}

	// Without a difference nothing is written, and what was lost is, without a deployment.
	named := len(h.idp.named)
	h.observes()
	if len(h.idp.named) != named {
		t.Fatalf("written again: %v", h.idp.named)
	}
	h.idp.set(func(f *statedIdp) {
		f.clients["dev-stranger"] = publicgrant.Grant{}
		delete(f.projects, "dev-one")
	})
	lists := h.idp.lists
	h.observes()
	h.wantsProject("one", "proj-1")
	h.wantsProject("stranger", "") // no resource of the deployer
	if h.idp.lists != lists+1 {
		t.Fatalf("%d lists", h.idp.lists-lists)
	}
}

func TestAProjectThatCannotBeStatedStopsNothing(t *testing.T) {
	h := newStatedHarness(t)
	h.idp.set(func(f *statedIdp) { f.refuses = http.StatusForbidden })
	h.one("1.0.0", "")
	h.status("one", "ACTIVE")
	h.wantsProject("one", "")
	h.idp.set(func(f *statedIdp) { f.refuses, f.old = 0, true })
	h.one("1.0.1", "")
	h.status("one", "ACTIVE")
	h.idp.set(func(f *statedIdp) { f.old = false })
	h.observes()
	h.wantsProject("one", "proj-1")
}

// The project does not depend on the public endpoints, nor on their domain.
func TestTheProjectIsStatedWithoutPublicEndpoints(t *testing.T) {
	h := newStatedHarness(t)
	h.one("1.0.0", "")
	h.idp.set(func(f *statedIdp) { delete(f.projects, "dev-one") })
	h.e.Endpoints = nil
	h.e.settleStatements(h.ctx)
	h.wantsProject("one", "proj-1")
}

// Every service can announce a release and publish a project event. Neither makes it one of another project.
func TestAServiceCannotNameAnotherProjectThanItsOwn(t *testing.T) {
	t.Run("in its release", func(t *testing.T) {
		h := newStatedHarness(t)
		h.ships("one", "1.0.0", "qits", idpOnly, "")
		h.status("one", "ACTIVE")
		h.observes()
		h.wantsProject("one", "")
		if !strings.Contains(h.logs.String(), "the git host has no repository repo-one") {
			t.Fatalf("not said: %s", h.logs.String())
		}
	})
	t.Run("under the id of a repository of the other one", func(t *testing.T) {
		h := newStatedHarness(t)
		h.spec("1.0.0", "routes: /one\n"+idpOnly)
		h.announce(rel{app: "one", version: "1.0.0", project: "qits", repo: "repo-core", repoName: "one-service"})
		h.observes()
		h.wantsProject("one", "")
	})
	t.Run("in a project event", func(t *testing.T) {
		h := newStatedHarness(t)
		h.seedProject(project1ID, "qits", false) // as a forged event says
		h.ships("one", "1.0.0", project1ID, idpOnly, "")
		h.observes()
		h.wantsProject("one", "proj-1")
	})
}

// A process never starts with the credential of another project.
func TestACredentialOfAnotherProjectStopsTheDeployment(t *testing.T) {
	h := newStatedHarness(t)
	h.one("1.0.0", "")
	h.idp.set(func(f *statedIdp) { f.projects["dev-one"], f.refuses = "nodes", http.StatusForbidden })
	h.one("1.0.1", "")
	h.status("one", "FAILED")
	if d := h.deployments("one")[0]; !strings.Contains(deref(d.Detail), "names the project nodes") {
		t.Fatalf("detail %s", deref(d.Detail))
	}
	h.idp.set(func(f *statedIdp) { f.refuses = 0 })
	h.observes()
	h.wantsProject("one", "proj-1")
}

func TestNoSettingSaysWhoMayStateAProject(t *testing.T) {
	h := newStatedHarness(t)
	for i, key := range domain.IdpRegistrarKeys {
		if _, err := domain.RequireWritableSettingKey(key); err == nil {
			t.Errorf("%s can be a setting", key)
		}
		if _, err := h.pool.Exec(h.ctx, `INSERT INTO pd_setting (id, application_name, environment_name, setting_key, value, secret, updated_at) VALUES ($1,'one','dev',$2,'dev-one',false,now())`, fmt.Sprint(i), key); err != nil {
			t.Fatal(err)
		}
	}
	h.one("1.0.0", "")
	for _, key := range domain.IdpRegistrarKeys {
		if got := h.handed("dev-one", key); got != "" {
			t.Errorf("a stored %s is handed to the service: %s", key, got)
		}
	}
}

func TestAStatementOutageWaitsAndRespectsScaleToZero(t *testing.T) {
	h := newStatedHarness(t)
	h.one("1.0.0", "  - https: /join\n")
	h.status("one", "ACTIVE")
	h.docker.ResetCalls()
	h.events.reset()

	// 503 waits without touching the service or recording container_name.
	h.idp.set(func(f *statedIdp) { f.refuses = http.StatusServiceUnavailable })
	h.one("1.0.1", "  - https: /join\n  - https: /new\n")
	h.status("one", "QUEUED")
	if h.deployments("one")[0].ContainerName != nil {
		t.Fatalf("waiting deployment recorded container_name %q", deref(h.deployments("one")[0].ContainerName))
	}
	h.e.RetryRedeploys(h.ctx)
	h.drain()
	if len(h.docker.CallsLike("service", "update")) != 0 {
		t.Fatal("service was updated while waiting on qits-idp")
	}

	// Once qits-idp answers, the waiting release deploys and states its paths.
	h.idp.set(func(f *statedIdp) { f.refuses = 0 })
	h.e.RetryRedeploys(h.ctx)
	h.drain()
	h.status("one", "ACTIVE")
	h.wants("one", "/join open; /new open")
	if h.updates("one") != 1 {
		t.Fatalf("expected 1 service update, got %d", h.updates("one"))
	}
	h.wantEvents("DeploymentFailed", 0)

	// 403 is a refusal, not an outage: fail immediately.
	h.idp.set(func(f *statedIdp) { f.refuses = http.StatusForbidden })
	h.one("1.0.2", "  - https: /join\n  - https: /new2\n")
	h.status("one", "FAILED")
	if h.deployments("one")[0].ContainerName != nil {
		t.Fatalf("refused deployment recorded container_name %q", deref(h.deployments("one")[0].ContainerName))
	}

	// Scaling to 0 while a release waits at qits-idp keeps the service SCALED_TO_ZERO and supersedes the release.
	h.idp.set(func(f *statedIdp) { f.refuses = http.StatusServiceUnavailable })
	h.one("1.0.3", "  - https: /join\n  - https: /new3\n")
	h.status("one", "QUEUED")
	if h.deployments("one")[0].ContainerName != nil {
		t.Fatalf("waiting deployment recorded container_name %q", deref(h.deployments("one")[0].ContainerName))
	}
	if _, err := h.e.Scale(h.ctx, h.appID("one"), ip(0), "me"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	h.docker.ResetCalls()
	h.idp.set(func(f *statedIdp) { f.refuses = 0 })
	h.e.RetryRedeploys(h.ctx)
	h.drain()
	if got := h.rowsIn(h.env, "one"); !slices.Equal(got[:3], []string{"1.0.3 SUPERSEDED", "1.0.2 FAILED", "1.0.1 SCALED_TO_ZERO"}) {
		t.Fatalf("rows %v", got)
	}
	if len(h.docker.CallsLike("service", "update")) != 0 {
		t.Fatal("service was updated after scaling to 0")
	}
}
