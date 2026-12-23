package topology

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/httpx"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// Ported from PdEnvironmentApiTest, PdEnvironmentPublishTest, LegacyNetworkOffTest and the
// environment half of PdCausationTest.

func newService(t *testing.T) (*Service, *fakeDriver, *fakeAnnouncer) {
	t.Helper()
	d := &fakeDriver{}
	a := &fakeAnnouncer{}
	return &Service{Pool: openPool(t), Driver: d, Announcer: a, LegacyNetwork: "qits-net"}, d, a
}

func mustCreate(t *testing.T, s *Service, req CreateEnvironmentRequest) EnvironmentDTO {
	t.Helper()
	env, err := s.CreateEnvironment(context.Background(), req)
	if err != nil {
		t.Fatalf("create %s: %v", req.Name, err)
	}
	return env
}

func TestCreationFillsTheConventionsAndEnsuresTheNetwork(t *testing.T) {
	s, d, a := newService(t)
	env := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-conventions"})

	if env.Network != "qits-env-env-conventions" {
		t.Fatalf("network = %q, want the bundle convention", env.Network)
	}
	if env.Designated || env.Platform {
		t.Fatalf("an environment is not the platform one unless it says so: %+v", env)
	}
	if env.Applications == nil || len(env.Applications) != 0 {
		t.Fatalf("a new environment carries an empty application list, got %#v", env.Applications)
	}
	if env.CreatedAt.Location().String() != "UTC" {
		t.Fatalf("createdAt is UTC, got %v", env.CreatedAt.Location())
	}
	if want := "ensureNetwork:qits-env-env-conventions:bundle:" + env.ID; !contains(d.snapshot(), want) {
		t.Fatalf("driver calls = %v, want %s", d.snapshot(), want)
	}
	if len(a.created) != 1 || a.created[0].EnvironmentID != env.ID || a.created[0].EnvironmentName != "env-conventions" || a.created[0].Designated {
		t.Fatalf("EnvironmentCreated = %+v", a.created)
	}
}

func TestAnExplicitNetworkWinsAndDeclaredApplicationsAreIgnored(t *testing.T) {
	s, _, _ := newService(t)
	env := mustCreate(t, s, CreateEnvironmentRequest{
		Name:         "env-explicit",
		Network:      ptr("custom-net"),
		Applications: []json.RawMessage{json.RawMessage(`{"name":"ignored"}`)},
	})
	if env.Network != "custom-net" {
		t.Fatalf("network = %q, want custom-net", env.Network)
	}
	if len(env.Applications) != 0 {
		t.Fatalf("declared applications are ignored, got %+v", env.Applications)
	}
	// A blank network falls back to the convention.
	blank := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-blank-net", Network: ptr("  ")})
	if blank.Network != "qits-env-env-blank-net" {
		t.Fatalf("blank network = %q", blank.Network)
	}
}

func TestADuplicateNameIsAConflict(t *testing.T) {
	s, _, _ := newService(t)
	mustCreate(t, s, CreateEnvironmentRequest{Name: "env-duplicate"})
	_, err := s.CreateEnvironment(context.Background(), CreateEnvironmentRequest{Name: "env-duplicate"})
	wantStatus(t, err, http.StatusConflict)
	if err.Error() != "Environment already exists: env-duplicate" {
		t.Fatalf("message = %q", err.Error())
	}
}

func TestHostileNamesAreRejectedBeforeTheyReachAnArgv(t *testing.T) {
	s, d, a := newService(t)
	_, err := s.CreateEnvironment(context.Background(), CreateEnvironmentRequest{Name: "Evil Name"})
	wantStatus(t, err, http.StatusBadRequest)
	_, err = s.CreateEnvironment(context.Background(), CreateEnvironmentRequest{Name: "env-hostile-net", Network: ptr("--privileged")})
	wantStatus(t, err, http.StatusBadRequest)
	if len(d.snapshot()) != 0 || len(a.created) != 0 {
		t.Fatalf("no refused request reaches the driver or the bus: %v %v", d.snapshot(), a.created)
	}
}

func TestDesignationOnCreationMovesTheFlagRatherThanAddingASecondHolder(t *testing.T) {
	s, _, a := newService(t)
	first := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-first", Designated: ptr(true)})
	// The retired spelling `platform` still designates when `designated` is absent.
	second := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-second", Platform: ptr(true)})
	if !second.Designated || !second.Platform {
		t.Fatalf("platform:true designates: %+v", second)
	}
	got, err := s.GetEnvironment(context.Background(), first.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Designated {
		t.Fatal("designating a second environment moves the flag off the first")
	}
	if len(a.created) != 2 || !a.created[0].Designated || !a.created[1].Designated {
		t.Fatalf("designation travels on EnvironmentCreated: %+v", a.created)
	}
	// `designated` wins over `platform` when both are stated.
	third := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-third", Designated: ptr(false), Platform: ptr(true)})
	if third.Designated {
		t.Fatal("designated:false wins over platform:true")
	}
}

func TestCreateSurvivesAFailingDriverAndBus(t *testing.T) {
	s, d, a := newService(t)
	d.failAll = errors.New("docker down")
	a.err = errors.New("bus down")
	env := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-flaky"})
	if env.ID == "" {
		t.Fatal("the row is committed although the side effects failed")
	}
	// Nil driver and announcer are tolerated.
	bare := &Service{Pool: s.Pool}
	if _, err := bare.CreateEnvironment(context.Background(), CreateEnvironmentRequest{Name: "env-bare"}); err != nil {
		t.Fatal(err)
	}
}

func TestTheEnvironmentReadShowsTheTiersOwnServices(t *testing.T) {
	s, _, _ := newService(t)
	ctx := context.Background()
	env := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-read"})
	other := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-read-other"})
	if _, _, err := s.UpsertService(ctx, "svc-in", UpsertServiceRequest{
		Branch: ptr("main"), AvailableOnEnv: new(true), HealthPath: ptr("/in/q/health"), EnvironmentIds: []string{env.ID},
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.UpsertService(ctx, "svc-elsewhere", UpsertServiceRequest{EnvironmentIds: []string{other.ID}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.UpsertService(ctx, "svc-nowhere", UpsertServiceRequest{}); err != nil {
		t.Fatal(err)
	}

	got, err := s.GetEnvironment(ctx, env.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Applications) != 1 {
		t.Fatalf("applications = %+v, want only svc-in", got.Applications)
	}
	app := got.Applications[0]
	if app.ID != env.ID+":svc-in" || app.Name != "svc-in" || app.RepoID != "svc-in" ||
		*app.EnvironmentID != env.ID || *app.EnvironmentName != "env-read" || !app.AvailableOnEnv ||
		*app.Branch != "main" || *app.HealthPath != "/in/q/health" {
		t.Fatalf("application = %+v", app)
	}

	links, err := s.ListEnvironmentLinks(ctx, env.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(links) != 1 || links[0].Name != "svc-in" || !links[0].AvailableOnEnv || *links[0].HealthPath != "/in/q/health" {
		t.Fatalf("links = %+v", links)
	}
}

func TestAListingLeavesTheApplicationsUnaskedRatherThanEmpty(t *testing.T) {
	s, _, _ := newService(t)
	mustCreate(t, s, CreateEnvironmentRequest{Name: "env-list-a"})
	mustCreate(t, s, CreateEnvironmentRequest{Name: "env-list-b"})
	list, err := s.ListEnvironments(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 2 {
		t.Fatalf("list = %+v", list)
	}
	for _, e := range list {
		if e.Applications != nil {
			t.Fatalf("a listing leaves applications null: %+v", e)
		}
	}
}

func TestABrandNewEnvironmentHoldsNothing(t *testing.T) {
	s, _, _ := newService(t)
	env := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-empty"})
	links, err := s.ListEnvironmentLinks(context.Background(), env.ID)
	if err != nil {
		t.Fatal(err)
	}
	if links == nil || len(links) != 0 {
		t.Fatalf("links = %#v, want []", links)
	}
}

func TestAnUnknownEnvironmentIsNotFound(t *testing.T) {
	s, _, _ := newService(t)
	ctx := context.Background()
	_, err := s.GetEnvironment(ctx, "nope")
	wantStatus(t, err, http.StatusNotFound)
	_, err = s.ListEnvironmentLinks(ctx, "nope")
	wantStatus(t, err, http.StatusNotFound)
	_, err = s.UpdateEnvironment(ctx, "nope", UpdateEnvironmentRequest{Name: ptr("x")})
	wantStatus(t, err, http.StatusNotFound)
	wantStatus(t, s.DeleteEnvironment(ctx, "nope"), http.StatusNotFound)
}

func TestPatchRenamesWithoutTouchingDocker(t *testing.T) {
	s, d, a := newService(t)
	ctx := context.Background()
	env := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-rename"})
	if _, _, err := s.UpsertService(ctx, "svc-rename", UpsertServiceRequest{EnvironmentIds: []string{env.ID}}); err != nil {
		t.Fatal(err)
	}
	before := len(d.snapshot())

	got, err := s.UpdateEnvironment(ctx, env.ID, UpdateEnvironmentRequest{Name: ptr("env-renamed")})
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != env.ID || got.Name != "env-renamed" || got.Network != env.Network {
		t.Fatalf("a rename is an in-place update under the same id: %+v", got)
	}
	if len(got.Applications) != 1 || *got.Applications[0].EnvironmentName != "env-renamed" {
		t.Fatalf("applications follow the new name: %+v", got.Applications)
	}
	if len(d.snapshot()) != before {
		t.Fatalf("PATCH has no runtime side effects: %v", d.snapshot()[before:])
	}
	if len(a.changed) != 1 || a.changed[0].EnvironmentID != env.ID || a.changed[0].EnvironmentName != "env-renamed" {
		t.Fatalf("EnvironmentChanged = %+v", a.changed)
	}
}

func TestAnEnvironmentInUseIsNotRenamed(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		name, row string // row is the status of its deployment
		service   bool   // a service carries its label
		silent    bool
		status    int // 0 is renamed
	}{
		{name: "it serves", row: "ACTIVE", status: http.StatusConflict},
		{name: "a deployment is on its way", row: "QUEUED", status: http.StatusConflict},
		{name: "a stopped or failed service exists", row: "FAILED", service: true, status: http.StatusConflict},
		{name: "docker is silent", silent: true, status: http.StatusBadGateway},
		{name: "everything is retired", row: "DECOMMISSIONED"},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, d, a := newService(t)
			env := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-used"})
			other := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-other"})
			d.silent = c.silent
			d.services = []domain.LabelledService{{Service: "env-other-svc", Labels: map[string]string{domain.LabelEnvironment: other.ID}}}
			if c.service {
				d.services = append(d.services, domain.LabelledService{Service: "env-used-svc", Labels: map[string]string{domain.LabelEnvironment: env.ID}})
			}
			if c.row != "" {
				if _, err := s.Pool.Exec(ctx, `INSERT INTO pd_deployment (id, application_name, environment_id, status, created_at) VALUES ('dep-used', 'svc', $1, $2, now())`, env.ID, c.row); err != nil {
					t.Fatal(err)
				}
			}
			got, err := s.UpdateEnvironment(ctx, env.ID, UpdateEnvironmentRequest{Name: ptr("env-renamed")})
			if c.status == 0 {
				if err != nil || got.Name != "env-renamed" {
					t.Fatalf("%+v %v", got, err)
				}
				return
			}
			wantStatus(t, err, c.status)
			if now, err := s.GetEnvironment(ctx, env.ID); err != nil || now.Name != "env-used" || len(a.changed) != 0 {
				t.Fatalf("something changed: %+v %v %v", now, err, a.changed)
			}
			// Its own name and a designation rename nothing.
			if _, err := s.UpdateEnvironment(ctx, env.ID, UpdateEnvironmentRequest{Name: ptr("env-used"), Designated: ptr(true)}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestPatchLeavesAnOmittedFieldAloneAndRejectsWhatCreateWouldReject(t *testing.T) {
	s, _, _ := newService(t)
	ctx := context.Background()
	env := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-patch"})

	got, err := s.UpdateEnvironment(ctx, env.ID, UpdateEnvironmentRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Name != "env-patch" || got.Designated {
		t.Fatalf("an empty patch changes nothing: %+v", got)
	}
	got, err = s.UpdateEnvironment(ctx, env.ID, UpdateEnvironmentRequest{Name: ptr("   ")})
	if err != nil || got.Name != "env-patch" {
		t.Fatalf("a blank name is omitted: %+v %v", got, err)
	}
	_, err = s.UpdateEnvironment(ctx, env.ID, UpdateEnvironmentRequest{Name: ptr("Evil Name")})
	wantStatus(t, err, http.StatusBadRequest)
	// Undesignating a tier that is not designated is a no-op, not a refusal.
	got, err = s.UpdateEnvironment(ctx, env.ID, UpdateEnvironmentRequest{Designated: ptr(false)})
	if err != nil || got.Designated {
		t.Fatalf("designated:false on a plain tier = %+v %v", got, err)
	}
}

func TestRenamingOntoATakenNameIsAConflictAndOntoItsOwnIsNot(t *testing.T) {
	s, _, _ := newService(t)
	ctx := context.Background()
	a := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-taken-a"})
	mustCreate(t, s, CreateEnvironmentRequest{Name: "env-taken-b"})
	_, err := s.UpdateEnvironment(ctx, a.ID, UpdateEnvironmentRequest{Name: ptr("env-taken-b")})
	wantStatus(t, err, http.StatusConflict)
	got, err := s.UpdateEnvironment(ctx, a.ID, UpdateEnvironmentRequest{Name: ptr("env-taken-a")})
	if err != nil || got.Name != "env-taken-a" {
		t.Fatalf("renaming onto its own name = %+v %v", got, err)
	}
}

func TestAPatchMovesTheDesignationAndNeverClearsIt(t *testing.T) {
	s, _, a := newService(t)
	ctx := context.Background()
	first := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-holder", Designated: ptr(true)})
	second := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-gainer"})

	_, err := s.UpdateEnvironment(ctx, first.ID, UpdateEnvironmentRequest{Designated: ptr(false)})
	wantStatus(t, err, http.StatusConflict)
	_, err = s.UpdateEnvironment(ctx, first.ID, UpdateEnvironmentRequest{Platform: ptr(false)})
	wantStatus(t, err, http.StatusConflict)

	got, err := s.UpdateEnvironment(ctx, second.ID, UpdateEnvironmentRequest{Platform: ptr(true)})
	if err != nil {
		t.Fatal(err)
	}
	if !got.Designated {
		t.Fatal("platform:true on PATCH designates")
	}
	old, err := s.GetEnvironment(ctx, first.ID)
	if err != nil {
		t.Fatal(err)
	}
	if old.Designated {
		t.Fatal("the designation moved off the former holder")
	}
	last := a.changed[len(a.changed)-1]
	if last.EnvironmentID != second.ID || !last.Designated {
		t.Fatalf("moving the designation announces the tier that gained it: %+v", last)
	}
}

func TestUpdateSurvivesAFailingBus(t *testing.T) {
	s, _, a := newService(t)
	env := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-bus-down"})
	a.err = errors.New("bus down")
	if _, err := s.UpdateEnvironment(context.Background(), env.ID, UpdateEnvironmentRequest{Name: ptr("env-bus-down-2")}); err != nil {
		t.Fatal(err)
	}
}

func TestTeardownRemovesContainersAndNetworkAndThenTheTier(t *testing.T) {
	s, d, a := newService(t)
	ctx := context.Background()
	env := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-teardown"})
	if _, err := s.Pool.Exec(ctx, `INSERT INTO pd_deployment (id, application_name, environment_id, status, created_at) VALUES ('dep-td', 'svc', $1, 'ACTIVE', now())`, env.ID); err != nil {
		t.Fatal(err)
	}
	rows := func() (n int) {
		if err := s.Pool.QueryRow(ctx, `SELECT count(*) FROM pd_deployment WHERE environment_id = $1`, env.ID).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	statusDuringReap := 0
	d.duringReap = func() {
		if rows() != 1 || len(d.removedNetworks()) != 0 {
			t.Error("the services go before the rows and the networks")
		}
		if _, err := s.GetEnvironment(ctx, env.ID); err == nil {
			statusDuringReap = http.StatusOK
		}
	}

	if err := s.DeleteEnvironment(ctx, env.ID); err != nil {
		t.Fatal(err)
	}
	if statusDuringReap != http.StatusOK {
		t.Fatal("the tier is still addressable while its containers are being reaped")
	}
	if !contains(d.snapshot(), "removeEnvironmentContainers:"+env.ID) {
		t.Fatalf("containers reaped: %v", d.snapshot())
	}
	if !contains(d.removedNetworks(), "qits-env-env-teardown") {
		t.Fatalf("bundle network removed: %v", d.removedNetworks())
	}
	_, err := s.GetEnvironment(ctx, env.ID)
	wantStatus(t, err, http.StatusNotFound)
	if n := rows(); n != 0 {
		t.Fatalf("deployment rows of the tier go: n=%d", n)
	}
	if len(a.deleted) != 1 || a.deleted[0].EnvironmentID != env.ID || a.deleted[0].EnvironmentName != "env-teardown" {
		t.Fatalf("EnvironmentDeleted = %+v", a.deleted)
	}
}

func TestAnEnvironmentThatHoldsOrMayHoldTheDeployerIsNotDeleted(t *testing.T) {
	for _, c := range []struct {
		own    string
		err    error
		status int
	}{
		{"dev-qits-deployments-goservice", nil, http.StatusConflict},
		{"", errors.New("docker is silent"), http.StatusBadGateway},
	} {
		s, d, a := newService(t)
		env := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-own"})
		before := len(d.snapshot())
		d.own, d.ownErr = c.own, c.err
		wantStatus(t, s.DeleteEnvironment(context.Background(), env.ID), c.status)
		if len(d.snapshot()) != before || len(a.deleted) != 0 {
			t.Fatalf("something was removed: %v", d.snapshot()[before:])
		}
		if _, err := s.GetEnvironment(context.Background(), env.ID); err != nil {
			t.Fatal(err)
		}
	}
}

func TestTeardownFreesThePlatformContainersBeforeRemovingTheDerivedNetworks(t *testing.T) {
	s, d, _ := newService(t)
	ctx := context.Background()
	env := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-derived"})
	d.existing = []NetworkInfo{
		{Name: "qits-env-env-derived-app-x", EnvironmentID: env.ID, Kind: "application", AppName: ptr("app-x")},
		{Name: "qits-env-someone-else", EnvironmentID: "other", Kind: "bundle"},
	}
	if err := s.DeleteEnvironment(ctx, env.ID); err != nil {
		t.Fatal(err)
	}
	detach := d.indexOf("detachPlatformPlane:")
	removeDerived := d.indexOf("removeNetwork:qits-env-env-derived-app-x")
	reap := d.indexOf("removeEnvironmentContainers:")
	if reap < 0 || detach < 0 || removeDerived < 0 || !(reap < detach && detach < removeDerived) {
		t.Fatalf("order is reap, detach, remove: %v", d.snapshot())
	}
	if want := "detachPlatformPlane:qits-env-env-derived,qits-env-env-derived-app-x"; !contains(d.snapshot(), want) {
		t.Fatalf("detached = %v", d.snapshot())
	}
	if contains(d.removedNetworks(), "qits-env-someone-else") {
		t.Fatal("another tier's network is left alone")
	}
}

func TestTeardownLeavesTheLegacyNetworkAloneWhenItIsTheEnvironmentsBundle(t *testing.T) {
	s, d, _ := newService(t)
	env := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-legacy", Network: ptr("qits-net")})
	d.existing = []NetworkInfo{{Name: "qits-env-env-legacy-app-y", EnvironmentID: env.ID, Kind: "application"}}
	if err := s.DeleteEnvironment(context.Background(), env.ID); err != nil {
		t.Fatal(err)
	}
	if contains(d.removedNetworks(), "qits-net") {
		t.Fatalf("the legacy network stays: %v", d.removedNetworks())
	}
	if want := "detachPlatformPlane:qits-env-env-legacy-app-y"; !contains(d.snapshot(), want) {
		t.Fatalf("the plane is released only from the tier's own derived network: %v", d.snapshot())
	}
	if !contains(d.removedNetworks(), "qits-env-env-legacy-app-y") {
		t.Fatalf("the derived network goes: %v", d.removedNetworks())
	}
}

// LegacyNetworkOffTest: with no legacy network configured nothing is spared, so a tier whose
// bundle is qits-net loses it like any other network.
func TestAnEmptyLegacyNetworkSparesNothing(t *testing.T) {
	s, d, _ := newService(t)
	s.LegacyNetwork = "  "
	env := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-legacy-off", Network: ptr("qits-net")})
	if err := s.DeleteEnvironment(context.Background(), env.ID); err != nil {
		t.Fatal(err)
	}
	if !contains(d.removedNetworks(), "qits-net") {
		t.Fatalf("with the legacy network off the bundle goes too: %v", d.removedNetworks())
	}
}

func TestTeardownToleratesFailingNetworksAndBus(t *testing.T) {
	s, d, a := newService(t)
	env := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-teardown-flaky"})
	d.networkErr = errors.New("cannot list")
	d.failAll = errors.New("docker down")
	a.err = errors.New("bus down")
	if err := s.DeleteEnvironment(context.Background(), env.ID); err != nil {
		t.Fatal(err)
	}
	if !contains(d.removedNetworks(), "qits-env-env-teardown-flaky") {
		t.Fatalf("the bundle is still attempted without a network listing: %v", d.snapshot())
	}
	if len(a.deleted) != 1 {
		t.Fatal("the delete is still announced")
	}
	// No driver and no announcer at all.
	bare := &Service{Pool: s.Pool}
	env2 := mustCreate(t, bare, CreateEnvironmentRequest{Name: "env-teardown-bare"})
	if err := bare.DeleteEnvironment(context.Background(), env2.ID); err != nil {
		t.Fatal(err)
	}
}

func TestDeleteTakesTheLinksIntoItAndLeavesTheServiceItself(t *testing.T) {
	s, _, _ := newService(t)
	ctx := context.Background()
	kept := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-kept"})
	dropped := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-dropped"})
	if _, _, err := s.UpsertService(ctx, "svc-survives", UpsertServiceRequest{EnvironmentIds: []string{kept.ID, dropped.ID}}); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteEnvironment(ctx, dropped.ID); err != nil {
		t.Fatal(err)
	}
	svcs, err := s.ListServices(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(svcs) != 1 || len(svcs[0].EnvironmentNames) != 1 || svcs[0].EnvironmentNames[0] != kept.Name {
		t.Fatalf("services = %+v", svcs)
	}
}

func TestThePlatformEnvironmentCannotBeTornDown(t *testing.T) {
	s, d, a := newService(t)
	env := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-platform", Designated: ptr(true)})
	before := len(d.snapshot())
	wantStatus(t, s.DeleteEnvironment(context.Background(), env.ID), http.StatusConflict)
	if len(d.snapshot()) != before || len(a.deleted) != 0 {
		t.Fatalf("a refused delete touches nothing and announces nothing: %v %v", d.snapshot()[before:], a.deleted)
	}
}

func TestATierCreatedInAChainIsStampedAndOneCreatedByHandIsRootless(t *testing.T) {
	s, _, _ := newService(t)
	cause := ids.New().String()
	ctx := httpx.WithCausation(context.Background(), cause)
	chained := mustCreate(t, s, CreateEnvironmentRequest{Name: "cause-tier"})
	if _, err := s.CreateEnvironment(ctx, CreateEnvironmentRequest{Name: "cause-tier-2"}); err != nil {
		t.Fatal(err)
	}
	var got *string
	row := store.New(s.Pool)
	env, err := row.GetEnvironmentByName(context.Background(), "cause-tier-2")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Pool.QueryRow(context.Background(), `SELECT causation_id FROM pd_environment WHERE id = $1`, env.ID).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got == nil || *got != cause {
		t.Fatalf("causation_id = %v, want %s", got, cause)
	}
	if err := s.Pool.QueryRow(context.Background(), `SELECT causation_id FROM pd_environment WHERE id = $1`, chained.ID).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != nil {
		t.Fatalf("a tier created by hand is rootless, got %v", got)
	}
}

func TestCausationFrom(t *testing.T) {
	if causationFrom(context.Background()) != nil {
		t.Fatal("no incoming causation is nil")
	}
	if causationFrom(httpx.WithCausation(context.Background(), "not-a-uuid")) != nil {
		t.Fatal("a malformed causation costs the edge and nothing else")
	}
	id := ids.New().String()
	if got := causationFrom(httpx.WithCausation(context.Background(), id)); got == nil || *got != id {
		t.Fatalf("causation = %v", got)
	}
}

func TestEnvironmentDatabaseErrorsSurface(t *testing.T) {
	ctx := context.Background()
	s := &Service{Pool: closedPool(t)}
	_, err := s.ListEnvironments(ctx)
	wantPlainError(t, err)
	_, err = s.GetEnvironment(ctx, "x")
	wantPlainError(t, err)
	_, err = s.CreateEnvironment(ctx, CreateEnvironmentRequest{Name: "env-x"})
	wantPlainError(t, err)
	_, err = s.UpdateEnvironment(ctx, "x", UpdateEnvironmentRequest{})
	wantPlainError(t, err)
	wantPlainError(t, s.DeleteEnvironment(ctx, "x"))
	_, err = s.ListEnvironmentLinks(ctx, "x")
	wantPlainError(t, err)
	_, err = s.ListServices(ctx)
	wantPlainError(t, err)
	_, _, err = s.UpsertService(ctx, "svc", UpsertServiceRequest{})
	wantPlainError(t, err)
	wantPlainError(t, s.DeleteService(ctx, "svc"))
	_, err = s.AllApplications(ctx)
	wantPlainError(t, err)
}

func TestEnvironmentLinkTableErrorsSurface(t *testing.T) {
	s, _, _ := newService(t)
	ctx := context.Background()
	env := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-links-gone"})
	hideTable(t, s.Pool, "pd_service_link")

	_, err := s.GetEnvironment(ctx, env.ID)
	wantPlainError(t, err)
	_, err = s.ListEnvironmentLinks(ctx, env.ID)
	wantPlainError(t, err)
	_, err = s.UpdateEnvironment(ctx, env.ID, UpdateEnvironmentRequest{})
	wantPlainError(t, err)
	wantPlainError(t, s.DeleteEnvironment(ctx, env.ID))
	_, err = s.ListServices(ctx)
	wantPlainError(t, err)
	_, err = s.AllApplications(ctx)
	wantPlainError(t, err)
	_, _, err = s.UpsertService(ctx, "svc-links-gone", UpsertServiceRequest{})
	wantPlainError(t, err)
}

// The deployment rows go with the environment or not at all.
func TestAFailedDeleteKeepsTheDeploymentRows(t *testing.T) {
	s, _, _ := newService(t)
	ctx := context.Background()
	env := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-all-or-none"})
	if _, err := s.Pool.Exec(ctx, `INSERT INTO pd_deployment (id, application_name, environment_id, status, created_at) VALUES ('dep-aon', 'svc', $1, 'ACTIVE', now())`, env.ID); err != nil {
		t.Fatal(err)
	}
	failOn(t, s.Pool, "pd_environment", "DELETE")
	wantPlainError(t, s.DeleteEnvironment(ctx, env.ID))
	var n int
	if err := s.Pool.QueryRow(ctx, `SELECT count(*) FROM pd_deployment WHERE environment_id = $1`, env.ID).Scan(&n); err != nil || n != 1 {
		t.Fatalf("n=%d err=%v", n, err)
	}
}

func TestDeleteEnvironmentDeploymentTableErrorSurfaces(t *testing.T) {
	s, _, _ := newService(t)
	env := mustCreate(t, s, CreateEnvironmentRequest{Name: "env-deps-gone"})
	hideTable(t, s.Pool, "pd_deployment")
	wantPlainError(t, s.DeleteEnvironment(context.Background(), env.ID))
}

func TestServiceTableErrorsSurface(t *testing.T) {
	s, _, _ := newService(t)
	ctx := context.Background()
	mustCreate(t, s, CreateEnvironmentRequest{Name: "env-svc-gone"})
	hideTable(t, s.Pool, "pd_service")
	_, err := s.AllApplications(ctx)
	wantPlainError(t, err)
	_, err = s.ListServices(ctx)
	wantPlainError(t, err)
}
