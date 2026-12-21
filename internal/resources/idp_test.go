package resources

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// Ported from IdpClientProvisioningTest: the four-arm idp matrix against an httptest qits-idp.

type fakeIdp struct {
	mu       sync.Mutex
	clients  map[string]bool // clientId -> present in idp's database
	exists   []string
	creates  []string
	rotates  []string
	deletes  []string
	conflict bool // the next create answers 409, and idp then has the client
	vanish   bool // ...unless it vanishes again before the rotation
	status   map[string]int
	rotated  string
	onCall   func()
}

func (f *fakeIdp) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.onCall != nil {
		f.onCall()
	}
	if r.Header.Get("Authorization") == "" {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	path := strings.TrimPrefix(r.URL.Path, "/idp/api/service-clients")
	op := ""
	switch {
	case r.Method == http.MethodGet:
		op = "exists"
	case r.Method == http.MethodPost && path == "":
		op = "create"
	case r.Method == http.MethodPost && strings.HasSuffix(path, "/secret"):
		op = "rotate"
	case r.Method == http.MethodDelete:
		op = "delete"
	}
	if code, ok := f.status[op]; ok {
		w.WriteHeader(code)
		return
	}
	cid := strings.TrimSuffix(strings.TrimPrefix(path, "/"), "/secret")
	switch op {
	case "exists":
		f.exists = append(f.exists, cid)
		if !f.clients[cid] {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"source": "database"})
	case "create":
		raw, _ := io.ReadAll(r.Body)
		var body struct {
			ClientID string `json:"clientId"`
		}
		_ = json.Unmarshal(raw, &body)
		f.creates = append(f.creates, body.ClientID)
		if f.conflict {
			f.conflict = false
			if !f.vanish {
				f.clients[body.ClientID] = true
			}
			w.WriteHeader(http.StatusConflict)
			return
		}
		f.clients[body.ClientID] = true
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]string{"secret": "created-" + body.ClientID})
	case "rotate":
		f.rotates = append(f.rotates, cid)
		if !f.clients[cid] {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		secret := f.rotated
		if secret == "" {
			secret = "rotated-" + cid
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"secret": secret})
	case "delete":
		f.deletes = append(f.deletes, cid)
		delete(f.clients, cid)
		w.WriteHeader(http.StatusNoContent)
	}
}

type idpFixture struct {
	*fixture
	idp *fakeIdp
}

func newIdpFixture(t *testing.T) *idpFixture {
	t.Helper()
	f := newFixture(t)
	idp := &fakeIdp{clients: map[string]bool{}, status: map[string]int{}}
	srv := httptest.NewServer(idp)
	t.Cleanup(srv.Close)
	f.prov.Idp = &peers.IdpServiceClient{BaseURL: srv.URL + "/idp/api/service-clients", ClientID: "qits-deployments", ClientSecret: "s", Attempts: 1, Pause: time.Millisecond, HTTP: srv.Client()}
	f.prov.OwnClientID = "idp-self-qits-deployments"
	return &idpFixture{fixture: f, idp: idp}
}

func (f *idpFixture) provision(app string) (map[string]string, error) {
	resolved, err := Resolve(app, f.env, []spec.ResourceSpec{{Type: spec.ResourceIdpClient, Name: "idp"}})
	if err != nil {
		return nil, err
	}
	bs, err := f.prov.EnsureAll(context.Background(), app, f.env, "", resolved, nil, nil)
	if err != nil {
		return nil, err
	}
	return bs[0].Values, nil
}

func (f *idpFixture) idpRow(app, clientID, secret string) string {
	return existing(f.tt, f.pool, seed{App: app, Env: f.env, Name: "idp", Type: TypeIdpClient, ClientID: clientID, Password: secret})
}

func assertList(t *testing.T, what string, got []string, want ...string) {
	t.Helper()
	if len(got) == 0 && len(want) == 0 {
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: %v, want %v", what, got, want)
	}
}

func TestPresentPresentDoesNothingAndInjectsTheStoredSecret(t *testing.T) {
	f := newIdpFixture(t)
	app := "idp-known"
	cid := f.env + "-" + app
	f.idp.clients[cid] = true
	f.idpRow(app, cid, "an-already-working-secret")
	values, err := f.provision(app)
	if err != nil {
		t.Fatal(err)
	}
	assertList(t, "presence checks", f.idp.exists, cid)
	assertList(t, "creates", f.idp.creates)
	assertList(t, "rotates", f.idp.rotates)
	want := map[string]string{"URL": "https://idp.qits.wohlben.eu/idp", "CLIENT_ID": cid, "CLIENT_SECRET": "an-already-working-secret"}
	if !reflect.DeepEqual(values, want) {
		t.Fatalf("binding %v", values)
	}
	if len(f.pg.requests) != 0 {
		t.Fatal("the postgres seam is not touched by an idp client")
	}
}

func TestIdpsOwnStoredClientIsNotAskedOfIdp(t *testing.T) {
	// qits-2249: the qits-idp deploy asked the stopped idp for idp's own client.
	for _, app := range []string{"qits-idp", "qits-idp-goservice"} {
		f := newIdpFixture(t)
		cid := f.env + "-" + app
		f.idpRow(app, cid, "idps-own-working-secret")
		values, err := f.provision(app)
		if err != nil {
			t.Fatal(err)
		}
		assertList(t, "presence checks", f.idp.exists)
		assertList(t, "creates", f.idp.creates)
		if values["CLIENT_SECRET"] != "idps-own-working-secret" || values["CLIENT_ID"] != cid {
			t.Fatalf("binding %v", values)
		}
	}
}

func TestIdpsOwnClientWithNoStoredRowIsStillProvisionedByIdp(t *testing.T) {
	f := newIdpFixture(t)
	cid := f.env + "-qits-idp"
	if _, err := f.provision("qits-idp"); err != nil {
		t.Fatal(err)
	}
	assertList(t, "presence checks", f.idp.exists, cid)
	assertList(t, "creates", f.idp.creates, cid)
}

func TestPresentAbsentCreatesAndOverwritesTheStaleSecret(t *testing.T) {
	// idp lost its database row but this registry still holds the old secret.
	f := newIdpFixture(t)
	app := "idp-stale"
	cid := f.env + "-" + app
	id := f.idpRow(app, cid, "a-secret-idp-no-longer-knows")
	values, err := f.provision(app)
	if err != nil {
		t.Fatal(err)
	}
	assertList(t, "creates", f.idp.creates, cid)
	assertList(t, "rotates", f.idp.rotates)
	r := row(t, f.pool, app, &f.env, "idp")
	if values["CLIENT_SECRET"] != "created-"+cid || r.Password != "created-"+cid || r.ID != id || r.LastProvisionedAt == nil {
		t.Fatalf("binding %v row %+v", values, r)
	}
}

func TestAbsentPresentRotatesAndWritesTheRow(t *testing.T) {
	f := newIdpFixture(t)
	app := "idp-forgotten"
	cid := f.env + "-" + app
	f.idp.clients[cid] = true
	values, err := f.provision(app)
	if err != nil {
		t.Fatal(err)
	}
	assertList(t, "creates", f.idp.creates)
	assertList(t, "rotates", f.idp.rotates, cid)
	r := row(t, f.pool, app, &f.env, "idp")
	if r == nil || r.Password != "rotated-"+cid || values["CLIENT_SECRET"] != r.Password || *r.ClientID != cid || r.ResourceType != TypeIdpClient || r.Server != ServerPrivate {
		t.Fatalf("row %+v", r)
	}
}

func TestAbsentAbsentCreatesFreshAndWritesTheRow(t *testing.T) {
	f := newIdpFixture(t)
	app := "idp-fresh"
	cid := f.env + "-" + app
	values, err := f.provision(app)
	if err != nil {
		t.Fatal(err)
	}
	assertList(t, "creates", f.idp.creates, cid)
	assertList(t, "rotates", f.idp.rotates)
	if r := row(t, f.pool, app, &f.env, "idp"); r == nil || r.Password != values["CLIENT_SECRET"] {
		t.Fatalf("row %+v", r)
	}
}

func TestAConflictOnCreateFallsBackToRotateOnce(t *testing.T) {
	// absent/absent, but the 409 says idp actually has it.
	f := newIdpFixture(t)
	app := "idp-race"
	cid := f.env + "-" + app
	f.idp.conflict = true
	f.idp.rotated = "rotated-after-conflict"
	// idp has it after all, though its presence check said not: the 409 marks it present.
	values, err := f.provision(app)
	if err != nil {
		t.Fatal(err)
	}
	assertList(t, "creates", f.idp.creates, cid)
	assertList(t, "rotates", f.idp.rotates, cid)
	if values["CLIENT_SECRET"] != "rotated-after-conflict" || row(t, f.pool, app, &f.env, "idp").Password != "rotated-after-conflict" {
		t.Fatalf("binding %v", values)
	}

	// The same fallback from the present/absent arm.
	app2 := "idp-race-stored"
	cid2 := f.env + "-" + app2
	f.idpRow(app2, cid2, "stale")
	f.idp.conflict = true
	if values, err := f.provision(app2); err != nil || values["CLIENT_SECRET"] != "rotated-after-conflict" {
		t.Fatalf("binding %v err %v", values, err)
	}
}

func TestTheRotateArmIsRefusedForTheDeployersOwnClient(t *testing.T) {
	// D9: qits-deployments never rotates the idp client it is itself signed in as.
	f := newIdpFixture(t)
	f.env = "idp-self"
	cid := "idp-self-qits-deployments"
	f.idp.clients[cid] = true
	_, err := f.provision("qits-deployments")
	mustContain(t, err, "refusing to rotate own idp client", cid)
	assertList(t, "rotates", f.idp.rotates)
	if row(t, f.pool, "qits-deployments", &f.env, "idp") != nil {
		t.Fatal("nothing written")
	}
}

func TestCreateFallingBackToRotateIsAlsoRefusedForTheDeployersOwnClient(t *testing.T) {
	f := newIdpFixture(t)
	f.env = "idp-self"
	cid := "idp-self-qits-deployments"
	f.idp.conflict = true
	_, err := f.provision("qits-deployments")
	mustContain(t, err, "refusing to rotate own idp client")
	assertList(t, "creates", f.idp.creates, cid)
	assertList(t, "rotates", f.idp.rotates)
}

func TestAnotherClientOfQitsDeploymentsIsRotatedRatherThanRefused(t *testing.T) {
	f := newIdpFixture(t)
	cid := f.env + "-qits-deployments"
	f.idp.clients[cid] = true
	values, err := f.provision("qits-deployments")
	if err != nil {
		t.Fatal(err)
	}
	assertList(t, "rotates", f.idp.rotates, cid)
	if values["CLIENT_ID"] != cid || values["CLIENT_SECRET"] != "rotated-"+cid {
		t.Fatalf("binding %v", values)
	}
}

func TestARowNamingAnotherClientIsNoRowSoTheDerivedClientIsRotatedAndTheRowReKeyed(t *testing.T) {
	f := newIdpFixture(t)
	f.prov.OwnClientID = "qits-deployments"
	cid := f.env + "-qits-deployments"
	f.idp.clients[cid] = true
	id := f.idpRow("qits-deployments", "qits-deployments", "the-bootstrap-secret")
	values, err := f.provision("qits-deployments")
	if err != nil {
		t.Fatal(err)
	}
	if values["CLIENT_ID"] != cid || values["CLIENT_SECRET"] == "the-bootstrap-secret" {
		t.Fatalf("never the other client's: %v", values)
	}
	r := row(t, f.pool, "qits-deployments", &f.env, "idp")
	if r.ID != id || *r.ClientID != cid || r.Password != values["CLIENT_SECRET"] {
		t.Fatalf("the same row, updated in place: %+v", r)
	}
	assertList(t, "rotates", f.idp.rotates, cid)
	assertList(t, "creates", f.idp.creates)
}

func TestARowNamingAnotherClientWithNothingAtIdpCreatesTheDerivedClient(t *testing.T) {
	f := newIdpFixture(t)
	f.prov.OwnClientID = "qits-deployments"
	cid := f.env + "-qits-deployments"
	f.idpRow("qits-deployments", "qits-deployments", "the-bootstrap-secret")
	values, err := f.provision("qits-deployments")
	if err != nil {
		t.Fatal(err)
	}
	assertList(t, "creates", f.idp.creates, cid)
	assertList(t, "rotates", f.idp.rotates)
	r := row(t, f.pool, "qits-deployments", &f.env, "idp")
	if *r.ClientID != cid || r.Password != values["CLIENT_SECRET"] || r.Password == "the-bootstrap-secret" {
		t.Fatalf("row %+v", r)
	}
}

func TestAMatchingRowStillShortCircuitsForTheDeployersOwnClient(t *testing.T) {
	f := newIdpFixture(t)
	cid := f.env + "-qits-deployments"
	f.prov.OwnClientID = cid
	f.idp.clients[cid] = true
	f.idpRow("qits-deployments", cid, "running-on")
	values, err := f.provision("qits-deployments")
	if err != nil || values["CLIENT_SECRET"] != "running-on" {
		t.Fatalf("binding %v err %v", values, err)
	}
	assertList(t, "creates", f.idp.creates)
	assertList(t, "rotates", f.idp.rotates)
}

func TestAnIdpClientAnotherApplicationHoldsIsRefused(t *testing.T) {
	f := newIdpFixture(t)
	cid := f.env + "-idp-taken"
	existing(t, f.pool, seed{App: "idp-holder", Env: f.env, Name: "idp", Type: TypeIdpClient, ClientID: cid, Password: "x"})
	_, err := f.provision("idp-taken")
	mustContain(t, err, cid, "already provisioned for idp-holder")
	assertList(t, "presence checks", f.idp.exists)
}

func TestIdpProvisioningFailures(t *testing.T) {
	f := newIdpFixture(t)

	f.prov.Idp, f.prov.PlatformDomain = nil, "wohlben.eu"
	_, err := f.provision("idp-unconfigured")
	mustContain(t, err, "idp client provisioner is not configured")

	f2 := newIdpFixture(t)
	f2.idp.status["exists"] = http.StatusTeapot
	_, err = f2.provision("idp-teapot")
	mustContain(t, err, "418")

	f3 := newIdpFixture(t)
	f3.idp.status["create"] = http.StatusBadRequest
	_, err = f3.provision("idp-badcreate")
	mustContain(t, err, "create service client")
	f3.idpRow("idp-badcreate2", f3.env+"-idp-badcreate2", "stale")
	_, err = f3.provision("idp-badcreate2")
	mustContain(t, err, "create service client")

	f4 := newIdpFixture(t)
	f4.idp.clients[f4.env+"-idp-badrotate"] = true
	f4.idp.status["rotate"] = http.StatusBadRequest
	_, err = f4.provision("idp-badrotate")
	mustContain(t, err, "rotate service client")
	// A conflict whose rotate fails fails too, from either create arm.
	f4.idp.conflict = true
	_, err = f4.provision("idp-badrotate-new")
	mustContain(t, err, "rotate service client")
	f4.idpRow("idp-badrotate-old", f4.env+"-idp-badrotate-old", "stale")
	f4.idp.conflict = true
	_, err = f4.provision("idp-badrotate-old")
	mustContain(t, err, "rotate service client")

	f5 := newIdpFixture(t)
	// The client vanished between the conflict and the rotation.
	f5.idp.conflict, f5.idp.vanish = true, true
	_, err = f5.provision("idp-vanished")
	mustContain(t, err, "disappeared before rotation")

	// The row cannot be written after idp answered.
	f7 := newIdpFixture(t)
	f7.idp.onCall = f7.pool.Close
	if _, err := f7.provision("idp-unwritable"); err == nil {
		t.Fatal("expected a database error writing the row")
	}

	f6 := newIdpFixture(t)
	f6.prov.Pool = closedPool(t)
	if _, err := f6.provision("idp-closed"); err == nil {
		t.Fatal("expected a database error")
	}
}

// --- RetireIdpClientUnlessReferenced -------------------------------------------------------------

func TestRetireIdpClientUnlessReferenced(t *testing.T) {
	f := newIdpFixture(t)
	ctx := context.Background()
	app := "idp-retire"
	cid := f.env + "-" + app
	f.idp.clients[cid] = true
	f.idpRow(app, cid, "secret")
	existing(t, f.pool, seed{App: app, Env: f.env, Name: "db", Database: f.db("retire"), Password: "x"})

	// A non-secret setting that names the client keeps it.
	if _, err := store.New(f.pool).UpsertSetting(ctx, store.UpsertSettingParams{
		ID: ids.New().String(), ApplicationName: "idp-consumer", EnvironmentName: f.env, SettingKey: "UPSTREAM_CLIENT", Value: cid, UpdatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := f.prov.RetireIdpClientUnlessReferenced(ctx, app, f.env); err != nil {
		t.Fatal(err)
	}
	assertList(t, "deletes", f.idp.deletes)
	if row(t, f.pool, app, &f.env, "idp") == nil {
		t.Fatal("a referenced client is kept")
	}

	if _, err := store.New(f.pool).DeleteSetting(ctx, store.DeleteSettingParams{ApplicationName: "idp-consumer", EnvironmentName: f.env, SettingKey: "UPSTREAM_CLIENT"}); err != nil {
		t.Fatal(err)
	}
	if err := f.prov.RetireIdpClientUnlessReferenced(ctx, app, f.env); err != nil {
		t.Fatal(err)
	}
	assertList(t, "deletes", f.idp.deletes, cid)
	if row(t, f.pool, app, &f.env, "idp") != nil || row(t, f.pool, app, &f.env, "db") == nil {
		t.Fatal("only the idp row is retired")
	}
}

func TestRetireNeverRetiresTheDeployersOwnClient(t *testing.T) {
	f := newIdpFixture(t)
	f.prov.OwnClientID = f.env + "-qits-deployments"
	f.idpRow("qits-deployments", f.prov.OwnClientID, "secret")
	if err := f.prov.RetireIdpClientUnlessReferenced(context.Background(), "qits-deployments", f.env); err != nil {
		t.Fatal(err)
	}
	assertList(t, "deletes", f.idp.deletes)
	if row(t, f.pool, "qits-deployments", &f.env, "idp") == nil {
		t.Fatal("kept")
	}
}

func TestRetireWithoutAnIdpStillDropsTheRowAndSurfacesFailures(t *testing.T) {
	f := newIdpFixture(t)
	ctx := context.Background()
	f.idpRow("idp-gone", f.env+"-idp-gone", "secret")
	f.idpRow("idp-failing", f.env+"-idp-failing", "secret")
	idp := f.prov.Idp

	f.prov.Idp = nil
	if err := f.prov.RetireIdpClientUnlessReferenced(ctx, "idp-gone", f.env); err != nil {
		t.Fatal(err)
	}
	if row(t, f.pool, "idp-gone", &f.env, "idp") != nil {
		t.Fatal("row dropped")
	}

	f.prov.Idp = idp
	f.idp.status["delete"] = http.StatusBadRequest
	err := f.prov.RetireIdpClientUnlessReferenced(ctx, "idp-failing", f.env)
	mustContain(t, err, "delete service client")
	if row(t, f.pool, "idp-failing", &f.env, "idp") == nil {
		t.Fatal("a failed delete keeps the row")
	}

	f.prov.Pool = closedPool(t)
	if err := f.prov.RetireIdpClientUnlessReferenced(ctx, "idp-failing", f.env); err == nil {
		t.Fatal("expected a database error")
	}
}

// Ported from IdpUrlTest (qits-4310 item 8): an idp client is never handed `https://idp.qits./idp`;
// a blank or dot-less QITS_DOMAIN refuses, naming it, and creates nothing at the idp.
func TestABlankOrDotlessDomainRefusesAnIdpClientNamingQitsDomain(t *testing.T) {
	for _, stated := range []string{"", "   ", "localhost"} {
		f := newIdpFixture(t)
		f.prov.PlatformDomain = stated
		_, err := f.provision("idp-no-domain")
		mustContain(t, err, "QITS_DOMAIN")
		assertList(t, "creates", f.idp.creates)
	}
}
