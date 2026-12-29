package deploy

// Ported from PdRenameCutoverTest (qits-1399), through the real intake and worker against the
// fake docker CLI: a successor whose spec declares `renamed_from: P`, deployed while P is
// deployed in the same tier, takes P's place and retires it. Moves are gone (qits-4323), so a
// rename that would change a database name is refused before anything stops (qits-4310).

import (
	"bytes"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/settings"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

const (
	oldApp = "qits-old"
	newApp = "qits-new"
	oldVer = "1.0.0"
	newVer = "2.0.0"
	oldSvc = "dev-qits-old"
	newSvc = "dev-qits-new"
)

// syncBuffer collects log lines written from any goroutine.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// idpFake stands in for qits-idp's service-client API: every client is new to it, and DELETE
// answers what the test scripts.
type idpFake struct {
	*peerServer
	mu           sync.Mutex
	deleteStatus int
}

func (f *idpFake) deletes() []string {
	var out []string
	for _, c := range f.recorded() {
		if c.Method == http.MethodDelete {
			out = append(out, strings.TrimPrefix(c.Path, "/idp/api/service-clients/"))
		}
	}
	return out
}

func (f *idpFake) failDeletes(status int) {
	f.mu.Lock()
	f.deleteStatus = status
	f.mu.Unlock()
}

type renameHarness struct {
	*harness
	idp  *idpFake
	logs *syncBuffer
}

func newRenameHarness(t *testing.T) *renameHarness {
	t.Helper()
	h := newHarness(t)
	idp := &idpFake{peerServer: newPeerServer(t), deleteStatus: http.StatusNoContent}
	idp.handle(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			w.WriteHeader(http.StatusNotFound)
		case http.MethodPost:
			jsonReply(http.StatusCreated, map[string]string{"secret": "the-client-secret"})(w, r)
		case http.MethodDelete:
			idp.mu.Lock()
			status := idp.deleteStatus
			idp.mu.Unlock()
			w.WriteHeader(status)
		}
	})
	h.e.Resources.Idp = &peers.IdpServiceClient{
		BaseURL: idp.URL + "/idp/api/service-clients", ClientID: "qits-deployments", ClientSecret: "secret",
		Attempts: 1, Pause: time.Millisecond, Log: discardLog,
	}
	logs := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	h.e.Log = logger
	h.e.Resources.Log = logger
	h.driver.Cfg.Log = logger
	return &renameHarness{harness: h, idp: idp, logs: logs}
}

const idpOnly = "resources: idp:client\n"

// deployPredecessor deploys qits-old at oldVer and leaves its newest row ACTIVE.
func (h *renameHarness) deployPredecessor(body string) store.PdDeployment {
	h.t.Helper()
	h.spec(oldVer, body)
	h.announce(rel{app: oldApp, version: oldVer})
	d := h.deployments(oldApp)[0]
	if d.Status != "ACTIVE" {
		h.t.Fatalf("predecessor %+v", d)
	}
	return d
}

// deploySuccessor releases qits-new at version with renamed_from: qits-old.
func (h *renameHarness) deploySuccessor(version, body string) store.PdDeployment {
	h.t.Helper()
	h.spec(version, "application: "+newApp+"\nrenamed_from: "+oldApp+"\n"+body)
	h.announce(rel{app: newApp, version: version})
	return h.deployments(newApp)[0]
}

func (h *renameHarness) put(app, key, value string, secret bool) {
	h.t.Helper()
	by := "an operator"
	if _, err := h.e.Settings.Put(h.ctx, app, h.env.Name, key, &settings.PutSettingRequest{Value: &value, Secret: &secret}, &by); err != nil {
		h.t.Fatal(err)
	}
}

func (h *renameHarness) settingsOf(app string) []settings.SettingDTO {
	h.t.Helper()
	rows, err := h.e.Settings.List(h.ctx, app, h.env.Name)
	if err != nil {
		h.t.Fatal(err)
	}
	return rows
}

func (h *renameHarness) inCatalog(app string) bool {
	_, err := h.q.GetServiceByName(h.ctx, app)
	return err == nil
}

func (h *renameHarness) claim(app, name string) *store.PdResource {
	env := h.env.Name
	r, err := h.q.GetResourceOne(h.ctx, store.GetResourceOneParams{ApplicationName: app, EnvironmentName: &env, ResourceName: name})
	if err != nil {
		return nil
	}
	return &r
}

func (h *renameHarness) scaledToZero(app string) {
	h.t.Helper()
	d := h.deployments(app)[0]
	if err := h.q.UpdateDeploymentStatus(h.ctx, store.UpdateDeploymentStatusParams{ID: d.ID, Status: "SCALED_TO_ZERO", Detail: d.Detail, FinishedAt: d.FinishedAt}); err != nil {
		h.t.Fatal(err)
	}
}

// at is the index of the first recorded docker call matching, or -1.
func (h *renameHarness) at(match func(c []string) bool) int {
	h.docker.Mu.Lock()
	defer h.docker.Mu.Unlock()
	return slices.IndexFunc(h.docker.Calls, match)
}

func isCall(prefix ...string) func([]string) bool {
	return func(c []string) bool {
		return len(c) >= len(prefix) && slices.Equal(c[:len(prefix)], prefix)
	}
}

func createOf(svc string) func([]string) bool {
	return func(c []string) bool { return isCall("service", "create")(c) && argAfter(c, "--name") == svc }
}

func awaitOf(svc string) func([]string) bool {
	return func(c []string) bool {
		return len(c) > 3 && c[1] == "inspect" && strings.HasPrefix(c[3], "{{if .UpdateStatus}}") && c[len(c)-1] == svc
	}
}

func (h *renameHarness) creates(svc string) [][]string {
	var out [][]string
	for _, c := range h.docker.CallsLike("service", "create") {
		if argAfter(c, "--name") == svc {
			out = append(out, c)
		}
	}
	return out
}

// failConvergence makes svc's update status say its task never went healthy.
func (h *renameHarness) failConvergence(svc string, also func(args []string) (swarm.CmdResult, bool)) {
	h.docker.SetScript(func(args []string) (swarm.CmdResult, bool) {
		if awaitOf(svc)(args) {
			return outRes("paused||the task never went healthy"), true
		}
		if also != nil {
			return also(args)
		}
		return swarm.CmdResult{}, false
	})
}

// volumes answers `docker volume ls` for the named volumes as present.
func volumes(present ...string) func(args []string) (swarm.CmdResult, bool) {
	return func(args []string) (swarm.CmdResult, bool) {
		if len(args) > 1 && args[0] == "volume" && args[1] == "ls" {
			name := strings.TrimPrefix(args[len(args)-1], "name=")
			if slices.Contains(present, name) {
				return outRes(name + "\n"), true
			}
			return outRes(""), true
		}
		return swarm.CmdResult{}, false
	}
}

func mountOf(c []string) []string {
	var out []string
	for _, m := range argsAfter(c, "--mount") {
		if strings.HasPrefix(m, "type=volume") {
			out = append(out, m)
		}
	}
	return out
}

func TestAStartFirstSwapGoesLiveBesideThePredecessorAndThenRetiresIt(t *testing.T) {
	h := newRenameHarness(t)
	res := "resources: postgresql:db:qits_rn_swap_db, idp:client\n"
	h.deployPredecessor(res)
	h.put(oldApp, "GREETING", "hello", false)
	h.docker.ResetCalls()
	h.events.reset()

	d := h.deploySuccessor(newVer, res)
	if d.Status != "ACTIVE" {
		t.Fatalf("successor %+v", d)
	}
	retired := h.deployments(oldApp)[0]
	if retired.Status != "DECOMMISSIONED" || !strings.HasPrefix(deref(retired.Detail), "[decommissioned by rename to "+newApp) {
		t.Fatalf("predecessor %+v", retired)
	}
	// start-first: created and gated beside the predecessor, which goes after.
	create, await, remove := h.at(createOf(newSvc)), h.at(awaitOf(newSvc)), h.at(isCall("service", "rm", oldSvc))
	if !(create >= 0 && create < await && await < remove) {
		t.Fatalf("order create %d await %d remove %d", create, await, remove)
	}
	if n := len(h.docker.CallsLike("service", "rm")); n != 1 {
		t.Fatalf("removals %d", n)
	}
	if !strings.Contains(strings.Join(h.creates(newSvc)[0], " "), "alias="+oldSvc) {
		t.Fatal("the serving predecessor's address is taken over")
	}
	// The retirement, every step of it.
	if h.inCatalog(oldApp) || !h.inCatalog(newApp) {
		t.Fatal("the predecessor's catalogue row goes, the successor's stays")
	}
	if len(h.settingsOf(oldApp)) != 0 {
		t.Fatal("the predecessor's settings are retired")
	}
	copied := h.settingsOf(newApp)
	if len(copied) != 1 || deref(copied[0].Value) != "hello" || deref(copied[0].UpdatedBy) != "rename from "+oldApp {
		t.Fatalf("copied %+v", copied)
	}
	if got := h.idp.deletes(); !slices.Equal(got, []string{oldSvc}) {
		t.Fatalf("idp deletes %v", got)
	}
	if h.claim(oldApp, "idp") != nil || h.claim(newApp, "idp") == nil {
		t.Fatal("the predecessor's idp client goes, the successor keeps its own")
	}
	// The database is the predecessor's, under the same name and password.
	if c := h.claim(newApp, "db"); c == nil || deref(c.DatabaseName) != "qits_rn_swap_db" || h.claim(oldApp, "db") != nil {
		t.Fatalf("claim %+v", c)
	}
	// The edge: the predecessor's empty snapshot first, then the successor's frame.
	actives := h.events.named("DeploymentActive")
	if len(actives) != 2 || actives[0].Payload["applicationName"] != oldApp || len(actives[0].Payload["endpoints"].([]any)) != 0 ||
		actives[1].Payload["applicationName"] != newApp {
		t.Fatalf("actives %v", actives)
	}
}

func TestASuccessorThatPublishesAPortStopsThePredecessorFirstAndPullsBeforeThat(t *testing.T) {
	h := newRenameHarness(t)
	h.deployPredecessor(idpOnly)
	h.docker.ResetCalls()

	if d := h.deploySuccessor(newVer, idpOnly+"update_order: stop-first\npublishes: 8080:8080\n"); d.Status != "ACTIVE" {
		t.Fatalf("successor %+v", d)
	}
	if h.deployments(oldApp)[0].Status != "DECOMMISSIONED" || h.inCatalog(oldApp) {
		t.Fatal("retired")
	}
	pull, remove, create := h.at(isCall("pull")), h.at(isCall("service", "rm", oldSvc)), h.at(createOf(newSvc))
	if !(pull >= 0 && pull < remove && remove < create) {
		t.Fatalf("order pull %d remove %d create %d", pull, remove, create)
	}
}

func TestAStopFirstSuccessorThatFailsItsGateRestoresThePredecessor(t *testing.T) {
	h := newRenameHarness(t)
	pred := h.deployPredecessor(idpOnly)
	h.put(oldApp, "GREETING", "hello", false)
	h.docker.ResetCalls()
	h.events.reset()
	h.failConvergence(newSvc, nil)

	d := h.deploySuccessor(newVer, idpOnly+"update_order: stop-first\n")
	if d.Status != "FAILED" {
		t.Fatalf("successor %+v", d)
	}
	mustContain(t, deref(d.Detail), oldApp+" was restored from its last ACTIVE deployment "+pred.ID)
	mustContain(t, deref(d.Detail), "the task never went healthy")
	if h.deployments(oldApp)[0].Status != "ACTIVE" {
		t.Fatal("the predecessor's row is untouched")
	}
	// stop-old, then the failed successor out of the way, then the predecessor back — no pull.
	stop, apply, removeFailed, restore := h.at(isCall("service", "rm", oldSvc)), h.at(createOf(newSvc)), h.at(isCall("service", "rm", newSvc)), h.at(createOf(oldSvc))
	if !(stop >= 0 && stop < apply && apply < removeFailed && removeFailed < restore) {
		t.Fatalf("order stop %d apply %d removeFailed %d restore %d", stop, apply, removeFailed, restore)
	}
	if n := len(h.docker.CallsLike("pull")); n != 1 {
		t.Fatalf("the predecessor's image is on the host: %d pulls", n)
	}
	restored := h.creates(oldSvc)[0]
	if !strings.HasSuffix(restored[len(restored)-1], "/qits/"+oldApp+":"+oldVer) || h.docker.Service(oldSvc).DeploymentID != pred.ID {
		t.Fatalf("restored %q", restored)
	}
	if strings.Contains(strings.Join(restored, " "), "alias="+newSvc) {
		t.Fatal("the restored predecessor is no successor")
	}
	// Nothing is retired: the predecessor serves again.
	if !h.inCatalog(oldApp) || len(h.settingsOf(oldApp)) != 1 || len(h.idp.deletes()) != 0 || h.claim(oldApp, "idp") == nil {
		t.Fatal("nothing retired")
	}
	for _, a := range h.events.named("DeploymentActive") {
		if a.Payload["applicationName"] == newApp {
			t.Fatal("the successor was never announced")
		}
	}
}

func TestAStartFirstSuccessorWithPrivateDataMountsThePredecessorsVolumeAndStopsItFirst(t *testing.T) {
	h := newRenameHarness(t)
	h.deployPredecessor(idpOnly)
	h.docker.ResetCalls()
	h.docker.SetScript(volumes(oldApp + "-data"))

	if d := h.deploySuccessor(newVer, idpOnly+"volumes: private:data:/data\n"); d.Status != "ACTIVE" {
		t.Fatalf("successor %+v", d)
	}
	if h.deployments(oldApp)[0].Status != "DECOMMISSIONED" {
		t.Fatal("retired")
	}
	if got := mountOf(h.creates(newSvc)[0]); len(got) != 1 || !strings.Contains(got[0], "source="+oldApp+"-data,target=/data") {
		t.Fatalf("the predecessor's data, never a fresh %s-data: %v", newApp, got)
	}
	pull, remove, create := h.at(isCall("pull")), h.at(isCall("service", "rm", oldSvc)), h.at(createOf(newSvc))
	if !(pull >= 0 && pull < remove && remove < create) {
		t.Fatalf("order pull %d remove %d create %d", pull, remove, create)
	}
	logs := h.logs.String()
	if !strings.Contains(logs, "stop-old order forced") || !strings.Contains(logs, oldApp+"-data") {
		t.Fatalf("logs %s", logs)
	}
}

func TestASuccessorWithPrivateDataThatFailsItsGateRestoresThePredecessorOnItsOwnVolume(t *testing.T) {
	h := newRenameHarness(t)
	pred := h.deployPredecessor(idpOnly)
	h.docker.ResetCalls()
	h.failConvergence(newSvc, volumes(oldApp+"-data"))

	if d := h.deploySuccessor(newVer, idpOnly+"volumes: private:data:/data\n"); d.Status != "FAILED" {
		t.Fatalf("successor %+v", d)
	}
	if h.deployments(oldApp)[0].Status != "ACTIVE" {
		t.Fatal("untouched")
	}
	stop, apply, restore := h.at(isCall("service", "rm", oldSvc)), h.at(createOf(newSvc)), h.at(createOf(oldSvc))
	if !(stop >= 0 && stop < apply && apply < restore) {
		t.Fatalf("order stop %d apply %d restore %d", stop, apply, restore)
	}
	restored := h.creates(oldSvc)[0]
	if h.docker.Service(oldSvc).DeploymentID != pred.ID {
		t.Fatal("restored from its last ACTIVE row")
	}
	if got := mountOf(restored); len(got) != 1 || !strings.Contains(got[0], "source="+oldApp+"-data,target=/data") {
		t.Fatalf("restored mounts %v", got)
	}
}

func TestACompletedRenameWhoseOwnVolumeExistsKeepsItAndIsNotForcedStopOld(t *testing.T) {
	// The predecessor is long retired and the application has run on its own volume since; a
	// stale predecessor volume may still sit on the host. The own volume wins, nothing is forced.
	h := newRenameHarness(t)
	h.docker.SetScript(volumes(newApp+"-data", oldApp+"-data"))

	if d := h.deploySuccessor(newVer, "volumes: private:data:/data\n"); d.Status != "ACTIVE" {
		t.Fatalf("successor %+v", d)
	}
	if got := mountOf(h.creates(newSvc)[0]); len(got) != 1 || !strings.Contains(got[0], "source="+newApp+"-data,target=/data") {
		t.Fatalf("its own data: %v", got)
	}
	asked := h.docker.CallsLike("volume", "ls")
	if len(asked) != 1 || asked[0][len(asked[0])-1] != "name="+newApp+"-data" {
		t.Fatalf("own present settles it: %v", asked)
	}
	if len(h.docker.CallsLike("service", "rm")) != 0 {
		t.Fatal("nothing removed")
	}
	logs := h.logs.String()
	if strings.Contains(logs, "stop-old order forced") || !strings.Contains(logs, "mounts its own volume "+newApp+"-data") {
		t.Fatalf("logs %s", logs)
	}
}

func TestARenamedVolumeTheRuntimeCannotAnswerAboutFailsTheRowBeforeAnythingMoves(t *testing.T) {
	h := newRenameHarness(t)
	h.deployPredecessor(idpOnly)
	h.docker.ResetCalls()
	h.docker.SetScript(func(args []string) (swarm.CmdResult, bool) {
		if len(args) > 1 && args[0] == "volume" {
			return failRes("Cannot connect to the Docker daemon"), true
		}
		return swarm.CmdResult{}, false
	})

	d := h.deploySuccessor(newVer, idpOnly+"volumes: private:data:/data\n")
	if d.Status != "FAILED" {
		t.Fatalf("successor %+v", d)
	}
	mustContain(t, deref(d.Detail), newApp+"-data")
	mustContain(t, deref(d.Detail), "Cannot connect to the Docker daemon")
	if len(h.docker.CallsLike("pull")) != 0 || len(h.docker.CallsLike("service", "create")) != 0 || len(h.docker.CallsLike("service", "rm")) != 0 {
		t.Fatalf("nothing moved: %v", h.docker.Calls)
	}
	if h.deployments(oldApp)[0].Status != "ACTIVE" || !h.inCatalog(oldApp) || h.claim(newApp, "idp") != nil {
		t.Fatal("untouched, and nothing provisioned")
	}
}

func TestAScaledDownShellIsAnOrdinaryDeploymentFollowedByTheRetirement(t *testing.T) {
	h := newRenameHarness(t)
	h.deployPredecessor(idpOnly)
	h.scaledToZero(oldApp)
	h.put(oldApp, "GREETING", "hello", false)
	h.docker.ResetCalls()

	// Published ports and all, and still no stop-old: nothing serves.
	if d := h.deploySuccessor(newVer, idpOnly+"update_order: stop-first\npublishes: 8080:8080\n"); d.Status != "ACTIVE" {
		t.Fatalf("successor %+v", d)
	}
	if h.deployments(oldApp)[0].Status != "DECOMMISSIONED" {
		t.Fatal("retired")
	}
	await, remove := h.at(awaitOf(newSvc)), h.at(isCall("service", "rm", oldSvc))
	if !(await >= 0 && await < remove) {
		t.Fatalf("the shell goes after the gate: await %d remove %d", await, remove)
	}
	if h.at(isCall("service", "rm", newSvc)) >= 0 {
		t.Fatal("never the successor")
	}
	if len(h.settingsOf(newApp)) != 1 || len(h.settingsOf(oldApp)) != 0 || h.inCatalog(oldApp) {
		t.Fatal("a first deployment takes the settings, and the shell is retired")
	}
	if got := h.idp.deletes(); !slices.Equal(got, []string{oldSvc}) {
		t.Fatalf("idp deletes %v", got)
	}
}

func TestASuccessorDeployedBeforeIsNotHandedThePredecessorsSettings(t *testing.T) {
	// A successor configured by hand: a key-wise copy must not resurrect a key somebody removed.
	h := newRenameHarness(t)
	h.spec("0.9.0", "application: "+newApp+"\n")
	h.announce(rel{app: newApp, version: "0.9.0"})
	h.deployPredecessor(idpOnly)
	h.scaledToZero(oldApp)
	h.put(oldApp, "GREETING", "hello", false)
	h.docker.ResetCalls()

	if d := h.deploySuccessor(newVer, ""); d.Status != "ACTIVE" {
		t.Fatalf("successor %+v", d)
	}
	if len(h.settingsOf(newApp)) != 0 || len(h.settingsOf(oldApp)) != 0 {
		t.Fatal("nothing copied onto a configured successor, and the predecessor's are retired all the same")
	}
	if h.deployments(oldApp)[0].Status != "DECOMMISSIONED" || h.at(isCall("service", "rm", oldSvc)) < 0 {
		t.Fatal("retired")
	}
}

func TestAFailedRetirementStepLeavesTheSuccessorLiveAndIsFinishedByTheNextObservation(t *testing.T) {
	h := newRenameHarness(t)
	h.deployPredecessor(idpOnly)
	h.put(oldApp, "GREETING", "hello", false)
	h.idp.failDeletes(http.StatusServiceUnavailable)

	if d := h.deploySuccessor(newVer, idpOnly); d.Status != "ACTIVE" {
		t.Fatalf("successor %+v", d)
	}
	if h.deployments(oldApp)[0].Status != "DECOMMISSIONED" || h.inCatalog(oldApp) || len(h.settingsOf(oldApp)) != 0 {
		t.Fatal("every step before the refused one ran")
	}
	if h.claim(oldApp, "idp") == nil {
		t.Fatal("the refused step keeps its row")
	}
	mustContain(t, h.logs.String(), "stopped at retiring its idp client")

	h.idp.failDeletes(http.StatusNoContent)
	h.e.RetryRetirements(h.ctx)
	if h.claim(oldApp, "idp") != nil {
		t.Fatal("finished on the next observation")
	}
	if got := h.idp.deletes(); !slices.Equal(got, []string{oldSvc, oldSvc}) {
		t.Fatalf("idp deletes %v", got)
	}
	if h.deployments(newApp)[0].Status != "ACTIVE" {
		t.Fatal("the successor stays live")
	}
	// Fully retired: the next pass has nothing to do and asks nothing.
	h.e.RetryRetirements(h.ctx)
	if n := len(h.idp.deletes()); n != 2 {
		t.Fatalf("deletes %d", n)
	}
}

func TestAPredecessorsIdpClientThatASettingStillNamesIsNotDeleted(t *testing.T) {
	h := newRenameHarness(t)
	h.deployPredecessor(idpOnly)
	h.put(newApp, "QUARKUS_OIDC_CLIENT_CLIENT_ID", oldSvc, false)
	// A secret holding the same string is never compared, and never named.
	h.put("qits-other", "SOME_SECRET", oldSvc, true)

	if d := h.deploySuccessor(newVer, idpOnly); d.Status != "ACTIVE" {
		t.Fatalf("successor %+v", d)
	}
	if h.deployments(oldApp)[0].Status != "DECOMMISSIONED" || h.inCatalog(oldApp) {
		t.Fatal("every other step still ran")
	}
	if len(h.idp.deletes()) != 0 || h.claim(oldApp, "idp") == nil {
		t.Fatal("the named client is not deleted, and its row is kept")
	}
	var warn string
	for _, line := range strings.Split(h.logs.String(), "\n") {
		if strings.Contains(line, "Not retiring the idp client") {
			warn = line
		}
	}
	if !strings.Contains(warn, oldSvc) || !strings.Contains(warn, newApp+":QUARKUS_OIDC_CLIENT_CLIENT_ID") || strings.Contains(warn, "SOME_SECRET") {
		t.Fatalf("warn %q", warn)
	}
	// Decided, not failed: the next observation deletes nothing.
	h.e.RetryRetirements(h.ctx)
	if len(h.idp.deletes()) != 0 || h.claim(oldApp, "idp") == nil {
		t.Fatal("nothing retried")
	}
}

func TestRenamingTheDeployerIsRefusedBeforeAnythingMoves(t *testing.T) {
	h := newRenameHarness(t)
	h.docker.Self = newSvc
	h.deployPredecessor(idpOnly)
	h.put(oldApp, "GREETING", "hello", false)
	h.docker.ResetCalls()

	d := h.deploySuccessor(newVer, idpOnly)
	if d.Status != "FAILED" || deref(d.Detail) != selfRenameRefusal(newApp, oldApp) {
		t.Fatalf("successor %+v", d)
	}
	if len(h.docker.CallsLike("pull")) != 0 || len(h.docker.CallsLike("service", "create")) != 0 || len(h.docker.CallsLike("service", "rm")) != 0 {
		t.Fatalf("nothing moved: %v", h.docker.Calls)
	}
	if h.deployments(oldApp)[0].Status != "ACTIVE" || len(h.settingsOf(newApp)) != 0 || !h.inCatalog(oldApp) {
		t.Fatal("untouched, nothing copied")
	}
}

// --- qits-4310: a rename keeps every database name ---------------------------------------------

func TestATwoResourceRenameWithOneChangedNameTransfersNothingProvisionsNothingAndStopsNothing(t *testing.T) {
	h := newRenameHarness(t)
	// db is pinned and keeps its name; eventstream follows the convention, which is the
	// application's name and so changes with the rename.
	res := "resources: postgresql:db:qits_two_db, postgresql:eventstream\n"
	h.deployPredecessor(res + "update_order: stop-first\n")
	h.docker.ResetCalls()
	h.pg.calls = nil

	d := h.deploySuccessor(newVer, res+"update_order: stop-first\n")
	if d.Status != "FAILED" {
		t.Fatalf("successor %+v", d)
	}
	mustContain(t, deref(d.Detail), "the predecessor `"+oldApp+"` holds the database `qits_old` as its resource `eventstream`, and this spec resolves `eventstream` to `qits_new`; a rename keeps the database name, so declare `postgresql:eventstream:qits_old` in `resources:`")
	if h.claim(oldApp, "db") == nil || h.claim(oldApp, "eventstream") == nil || h.claim(newApp, "db") != nil {
		t.Fatal("every claim stays with the predecessor")
	}
	if len(h.pg.calls) != 0 || len(h.docker.CallsLike("service", "rm")) != 0 || len(h.docker.CallsLike("service", "create")) != 0 {
		t.Fatalf("nothing provisioned or stopped: pg %v docker %v", h.pg.calls, h.docker.Calls)
	}
	if h.deployments(oldApp)[0].Status != "ACTIVE" {
		t.Fatal("the predecessor serves on")
	}
}

func TestARenameWithAChangedNameNeverReachesThePull(t *testing.T) {
	h := newRenameHarness(t)
	h.deployPredecessor("resources: postgresql:db\n")
	h.docker.ResetCalls()

	d := h.deploySuccessor(newVer, "resources: postgresql:db\n")
	if d.Status != "FAILED" {
		t.Fatalf("successor %+v", d)
	}
	mustContain(t, deref(d.Detail), "a rename keeps the database name")
	if len(h.docker.CallsLike("pull")) != 0 {
		t.Fatal("never pulled")
	}
}

func TestARenameThatDeclaresNoResourcesAtAllIsRefusedToo(t *testing.T) {
	// Ported from ResourceProvisioningTest at deploy level: the gap was the caller, which only
	// asked when the spec declared resources.
	h := newRenameHarness(t)
	h.deployPredecessor("resources: postgresql:db\n")
	h.docker.ResetCalls()

	d := h.deploySuccessor(newVer, "")
	if d.Status != "FAILED" {
		t.Fatalf("successor %+v", d)
	}
	mustContain(t, deref(d.Detail), "holds the database `qits_old` as its resource `db`, which this spec does not declare")
	if h.claim(oldApp, "db") == nil || len(h.docker.CallsLike("pull")) != 0 || h.deployments(oldApp)[0].Status != "ACTIVE" {
		t.Fatal("nothing moved")
	}
}

func TestAfterARenamesRetirementNoDropDateLandsOnADatabaseTheSuccessorHolds(t *testing.T) {
	h := newRenameHarness(t)
	res := "resources: postgresql:db:qits_kept_db\n"
	h.deployPredecessor(res)

	if d := h.deploySuccessor(newVer, res); d.Status != "ACTIVE" {
		t.Fatalf("successor %+v", d)
	}
	if h.deployments(oldApp)[0].Status != "DECOMMISSIONED" {
		t.Fatal("retired")
	}
	if h.claim(oldApp, "db") != nil {
		t.Fatal("the retirement finds no Postgres claim of the predecessor")
	}
	// The retired-database sweep's own query finds nothing to mark either.
	now := time.Now().UTC()
	marked, err := h.q.MarkRetiredResourcesForDrop(h.ctx, store.MarkRetiredResourcesForDropParams{DropAfter: now, MarkedAt: now, Reason: "found-retired"})
	if err != nil || len(marked) != 0 {
		t.Fatalf("marked %v %v", marked, err)
	}
	var drops int
	if err := h.pool.QueryRow(h.ctx, `SELECT count(*) FROM pd_resource_drop`).Scan(&drops); err != nil || drops != 0 {
		t.Fatalf("drop dates %d %v", drops, err)
	}
	if c := h.claim(newApp, "db"); c == nil || deref(c.DatabaseName) != "qits_kept_db" {
		t.Fatalf("claim %+v", c)
	}
}

func TestADeclaredAliasMissingFromTheLiveServiceRecreatesItWithTheEnvironmentPutIn(t *testing.T) {
	h := newRenameHarness(t)
	h.spec("1.0.0", "routes: /demo\n")
	h.announce(rel{app: "qits-demo", version: "1.0.0"})
	h.docker.ResetCalls()

	h.spec("1.0.1", "routes: /demo\naliases: registry.${QITS_ENVIRONMENT}.localhost\n")
	h.announce(rel{app: "qits-demo", version: "1.0.1"})
	if d := h.deployments("qits-demo")[0]; d.Status != "ACTIVE" {
		t.Fatalf("row %+v", d)
	}
	if len(h.docker.CallsLike("service", "update")) != 0 || len(h.docker.CallsLike("service", "rm", "dev-qits-demo")) != 1 {
		t.Fatalf("an update could never carry the alias: %v", h.docker.Calls)
	}
	if !strings.Contains(strings.Join(h.docker.CallsLike("service", "create")[0], " "), "alias=registry.dev.localhost") {
		t.Fatal("the environment is put in")
	}
	// Once it answers to it, the next deployment is an ordinary update.
	h.docker.ResetCalls()
	h.spec("1.0.2", "routes: /demo\naliases: registry.${QITS_ENVIRONMENT}.localhost\n")
	h.announce(rel{app: "qits-demo", version: "1.0.2"})
	if len(h.docker.CallsLike("service", "rm")) != 0 || len(h.docker.CallsLike("service", "update")) != 1 {
		t.Fatalf("no loop: %v", h.docker.Calls)
	}
}

func TestARenameRefusedBeforeItWentLiveStillTakesTheSettingsOnceFixed(t *testing.T) {
	// Deviation from Java's "only row" rule: a successor whose earlier rows never went live was
	// never configured, so the fixed release is still its first deployment for the settings.
	h := newRenameHarness(t)
	h.deployPredecessor("resources: postgresql:db\n")
	h.put(oldApp, "GREETING", "hello", false)

	if d := h.deploySuccessor(newVer, "resources: postgresql:db\n"); d.Status != "FAILED" {
		t.Fatalf("refused %+v", d)
	}
	if len(h.settingsOf(newApp)) != 0 {
		t.Fatal("a refused rename copies nothing")
	}
	if d := h.deploySuccessor("2.0.1", "resources: postgresql:db:qits_old\n"); d.Status != "ACTIVE" {
		t.Fatalf("fixed %+v", d)
	}
	if got := h.settingsOf(newApp); len(got) != 1 || deref(got[0].Value) != "hello" {
		t.Fatalf("settings %+v", got)
	}
	if c := h.claim(newApp, "db"); c == nil || deref(c.DatabaseName) != "qits_old" || h.deployments(oldApp)[0].Status != "DECOMMISSIONED" {
		t.Fatalf("claim %+v", c)
	}
}

// redeployOnTop asks for a redeploy of the live predecessor whose file the git host answers with
// status: a refused one (FAILED) or a held one (QUEUED). Neither ever gets a container.
func (h *renameHarness) redeployOnTop(gitStatus int, want string) store.PdDeployment {
	h.t.Helper()
	h.git.answer(oldVer, specPath, gitStatus, "")
	res, err := h.e.Redeploy(h.ctx, h.appID(oldApp))
	if err != nil {
		h.t.Fatal(err)
	}
	h.drain()
	row := h.deployment(res.DeploymentID)
	if row.Status != want || row.ContainerName != nil || h.deployments(oldApp)[0].ID != row.ID {
		h.t.Fatalf("redeploy %+v", row)
	}
	return row
}

func TestARenameSeesTheLivePredecessorUnderARedeployThatNeverRan(t *testing.T) {
	for name, c := range map[string]struct {
		gitStatus int
		row       string
	}{
		"refused": {http.StatusBadRequest, "FAILED"},
		"held":    {http.StatusServiceUnavailable, "QUEUED"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newRenameHarness(t)
			res := "resources: postgresql:db:qits_rn_top_db, idp:client\n"
			live := h.deployPredecessor(res)
			h.put(oldApp, "GREETING", "hello", false)
			h.redeployOnTop(c.gitStatus, c.row)
			h.idp.failDeletes(http.StatusServiceUnavailable)
			h.docker.ResetCalls()

			if d := h.deploySuccessor(newVer, res+"update_order: stop-first\npublishes: 8080:8080\n"); d.Status != "ACTIVE" {
				t.Fatalf("successor %+v", d)
			}
			// The cutover: the live predecessor is stopped first, and hands over what it holds.
			create, remove := h.at(createOf(newSvc)), h.at(isCall("service", "rm", oldSvc))
			if remove < 0 || create < remove {
				t.Fatalf("order remove %d create %d", remove, create)
			}
			if db := h.claim(newApp, "db"); db == nil || deref(db.DatabaseName) != "qits_rn_top_db" || h.claim(oldApp, "db") != nil {
				t.Fatalf("claim %+v", db)
			}
			if len(h.settingsOf(newApp)) != 1 || len(h.settingsOf(oldApp)) != 0 {
				t.Fatal("the settings move")
			}
			// The retirement settles every row, so nothing puts the predecessor back.
			for _, d := range h.deployments(oldApp) {
				if d.Status != "DECOMMISSIONED" {
					t.Fatalf("row %s is %s, live was %s", d.ID, d.Status, live.ID)
				}
			}
			h.git.file(oldVer, specPath, res, "sha-"+oldVer)
			h.e.RetryRedeploys(h.ctx)
			if h.docker.Service(oldSvc) != nil || h.deployment(live.ID).Status != "DECOMMISSIONED" {
				t.Fatal("a held redeploy does not bring a retired predecessor back")
			}

			// The step that failed is still owed, whatever row is on top, and after a restart too.
			if h.claim(oldApp, "idp") == nil {
				t.Fatal("the refused step keeps its row")
			}
			h.idp.failDeletes(http.StatusNoContent)
			h.e.owedRetirements = nil
			if d := h.deploySuccessor("2.0.1", res); d.Status != "ACTIVE" {
				t.Fatalf("successor %+v", d)
			}
			if h.claim(oldApp, "idp") != nil {
				t.Fatal("the next deployment finishes the retirement")
			}
		})
	}
}

// The failed version got a container, and swarm put the ACTIVE one back: that one still serves.
func TestARenameSeesTheLivePredecessorUnderARolledBackUpdate(t *testing.T) {
	h := newRenameHarness(t)
	live := h.deployPredecessor(idpOnly)
	h.seedDeployment(depSeed{app: oldApp, status: "ROLLED_BACK", version: "1.0.1", container: oldSvc})
	h.put(oldApp, "GREETING", "hello", false)
	if d := h.deploySuccessor(newVer, idpOnly); d.Status != "ACTIVE" {
		t.Fatalf("successor %+v", d)
	}
	if h.deployment(live.ID).Status != "DECOMMISSIONED" || h.docker.Service(oldSvc) != nil || len(h.settingsOf(newApp)) != 1 {
		t.Fatalf("rows %+v", h.deployments(oldApp))
	}
}

func TestAPredecessorThatNeverRanIsIgnored(t *testing.T) {
	for _, status := range []string{"FAILED", "QUEUED"} {
		h := newRenameHarness(t)
		row := h.seedDeployment(depSeed{app: oldApp, status: status, version: oldVer})
		h.put(oldApp, "GREETING", "hello", false)
		if d := h.deploySuccessor(newVer, idpOnly); d.Status != "ACTIVE" {
			t.Fatalf("successor %+v", d)
		}
		if h.deployment(row.ID).Status != status || len(h.settingsOf(newApp)) != 0 || len(h.settingsOf(oldApp)) != 1 {
			t.Fatal("nothing is taken over and nothing is retired")
		}
	}
}

// A rename that leaves a predecessor's volume or bind behind is refused before cutover, unless
// retired-mounts names it (qits-5910).
func TestARenameRefusesToDropAPredecessorsMount(t *testing.T) {
	const predSpec = "volumes: private:data:/data\nbinds: /var/run/docker.sock:/var/run/docker.sock\nupdate_order: stop-first\n"
	setup := func(t *testing.T) (*renameHarness, store.PdDeployment) {
		t.Helper()
		h := newRenameHarness(t)
		live := h.deployPredecessor(predSpec)
		h.docker.Service(oldSvc).Mounts = []string{oldApp + "-data|/data", "/var/run/docker.sock|/var/run/docker.sock"}
		h.docker.SetScript(volumes(oldApp + "-data"))
		h.put(oldApp, "GREETING", "hello", false)
		h.docker.ResetCalls()
		return h, live
	}

	t.Run("drops volume", func(t *testing.T) {
		h, live := setup(t)
		d := h.deploySuccessor(newVer, "binds: /var/run/docker.sock:/var/run/docker.sock\n")
		if d.Status != "FAILED" {
			t.Fatalf("successor %+v", d)
		}
		mustContain(t, deref(d.Detail), oldApp+"-data at /data")
		mustContain(t, deref(d.Detail), "retired-mounts: /data")
		if h.deployment(live.ID).Status != "ACTIVE" || h.docker.Service(oldSvc) == nil {
			t.Fatal("predecessor was touched")
		}
		if len(h.creates(newSvc)) != 0 || len(h.settingsOf(newApp)) != 0 {
			t.Fatal("cutover began despite dropped volume")
		}
	})

	t.Run("drops bind", func(t *testing.T) {
		h, live := setup(t)
		d := h.deploySuccessor(newVer, "volumes: private:data:/data\nupdate_order: stop-first\n")
		if d.Status != "FAILED" {
			t.Fatalf("successor %+v", d)
		}
		mustContain(t, deref(d.Detail), "/var/run/docker.sock at /var/run/docker.sock")
		mustContain(t, deref(d.Detail), "retired-mounts: /var/run/docker.sock")
		if h.deployment(live.ID).Status != "ACTIVE" || h.docker.Service(oldSvc) == nil {
			t.Fatal("predecessor was touched")
		}
		if len(h.creates(newSvc)) != 0 || len(h.settingsOf(newApp)) != 0 {
			t.Fatal("cutover began despite dropped bind")
		}
	})

	t.Run("retires mounts", func(t *testing.T) {
		h, live := setup(t)
		d := h.deploySuccessor(newVer, "retired-mounts: /data, /var/run/docker.sock\n")
		if d.Status != "ACTIVE" {
			t.Fatalf("successor %+v", d)
		}
		if h.deployment(live.ID).Status != "DECOMMISSIONED" || h.docker.Service(oldSvc) != nil {
			t.Fatal("predecessor was not retired")
		}
	})

	t.Run("keeps mounts", func(t *testing.T) {
		h, live := setup(t)
		d := h.deploySuccessor(newVer, predSpec)
		if d.Status != "ACTIVE" {
			t.Fatalf("successor %+v", d)
		}
		if h.deployment(live.ID).Status != "DECOMMISSIONED" || h.docker.Service(oldSvc) != nil {
			t.Fatal("predecessor was not retired")
		}
	})
}
