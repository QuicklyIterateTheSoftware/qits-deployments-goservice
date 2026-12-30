package api

import (
	"context"
	"net/http"
	"slices"
	"testing"

	"github.com/golang-jwt/jwt/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/names"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicingress"
	"qits.wohlben.eu/qits-integrations-golib/auth"
)

// Ported from MachineGuardEnforcedTest, MachineGuardOffTest, AgentReadAccessTest and
// DeskAdminParityTest (as a role-table test plus an HTTP sweep).

type route struct {
	method, path string
	body         string
	roles        []string
	machineOnly  bool
}

// routes lists every registered door with the roles api.go grants it. The paths name nothing that
// exists: the guards answer before any lookup, and a lookup that misses is a 404/400, never a 401
// or 403.
func routes() []route {
	return []route{
		{"GET", "/deployments/api/environments", "", RolesOpsAgent, false},
		{"POST", "/deployments/api/environments", `{"name":"guard-env"}`, RolesSystemOnly, true},
		{"GET", "/deployments/api/environments/none", "", RolesOpsAgent, false},
		{"PATCH", "/deployments/api/environments/none", `{}`, RolesSystemOnly, true},
		{"DELETE", "/deployments/api/environments/none", "", RolesSystemOnly, true},
		{"GET", "/deployments/api/environments/none/links", "", RolesOpsAgent, false},
		{"GET", "/deployments/api/services", "", RolesOpsAgent, false},
		{"PUT", "/deployments/api/services/guard-svc", `{"availableOnEnv":false}`, RolesSystemOnly, true},
		{"DELETE", "/deployments/api/services/none", "", RolesSystemOnly, true},
		{"GET", "/deployments/api/settings", "", RolesSettingsRd, false},
		{"PUT", "/deployments/api/settings/app/dev/GUARD_KEY", `{"value":"v"}`, RolesSettingsWr, false},
		{"DELETE", "/deployments/api/settings/app/dev/NONE", "", RolesSettingsWr, false},
		{"GET", "/deployments/api/settings/preview/app/dev", "", RolesSettingsRd, false},
		{"GET", "/deployments/api/applications", "", RolesOpsAgent, false},
		{"GET", "/deployments/api/deployments?environmentId=none", "", RolesOpsAgent, false},
		{"GET", "/deployments/api/applications/env:app/decommissions", "", RolesOpsAgent, false},
		{"GET", "/deployments/api/claims/databases", "", RolesClaims, false},
		{"GET", "/deployments/api/claims/idp-clients", "", RolesClaims, false},
		{"GET", "/deployments/api/claims/toggles", "", RolesClaims, false},
		{"GET", "/deployments/api/pins", "", RolesClaims, false},
		{"GET", "/deployments/api/repositories/repo/active", "", RolesOpsAgentSy, false},
		{"POST", "/deployments/api/host-claims/check", `{"repository":"r","declaration":""}`, RolesOpsAgentSy, false},
		{"GET", "/deployments/api/split-check", "", RolesOpsAgent, false},
		{"POST", "/deployments/api/events/software-released", `{"repoId":"guard-repo","version":"2026.903.193059"}`, RolesSystemOnly, true},
		{"GET", "/deployments/api/deployment-requests?environmentId=none", "", RolesOpsAgentSy, false},
		{"GET", "/deployments/api/deployment-requests/none", "", RolesOpsAgentSy, false},
		{"GET", "/deployments/api/live", "", RolesOpsAgentSy, false}, // no project: a 400, no stream
		{"POST", "/deployments/api/deployment-requests/none/approve", "", RolesOpsAgent, false},
		{"POST", "/deployments/api/deployment-requests/none/decline", "", RolesOpsAgent, false},
		{"PUT", "/deployments/api/deployment-requests/none/auto-resolve", `{"toggle":"guard","value":true}`, RolesOpsAgent, false},
		{"DELETE", "/deployments/api/deployment-requests/none/auto-resolve", "", RolesOpsAgent, false},
		{"POST", "/deployments/api/applications/env:app/scale", `{"replicas":1}`, RolesOps, false},
		{"POST", "/deployments/api/applications/env:app/restart", "", RolesOps, false},
		{"POST", "/deployments/api/applications/env:app/start", "", RolesOps, false},
		{"POST", "/deployments/api/applications/env:app/redeploy", "", RolesOps, false},
		{"POST", "/deployments/api/applications/env:app/rollback", `{"version":"1","reason":"r"}`, RolesOps, false},
		{"POST", "/deployments/api/applications/env:app/retire", "", RolesOps, false},
		{"POST", "/deployments/api/applications/env:app/decommission", "", RolesOps, false},
		{"GET", "/deployments/api/egress-grants", "", RolesTables, false},
		{"GET", "/deployments/api/public-claims", "", RolesTables, false},
		{"GET", "/deployments/api/endpoints", "", RolesOpsAgentSy, false},
		{"GET", "/deployments/api/public-edge", "", RolesOpsAgentSy, false},
		{"GET", "/deployments/api/resolver-drift", "", RolesOpsAgent, false},
		{"POST", "/deployments/api/resolver-drift/align", "", RolesOpsSy, false},
		{"GET", "/deployments/api/service-homes", "", RolesOpsAgent, false},
		{"GET", "/deployments/api/moves", "", RolesOpsAgent, false},
		{"POST", "/deployments/api/applications/env:app/move", `{"node":"n"}`, RolesOps, false},
		{"GET", "/deployments/api/applications/env:app/home/comparison", "", RolesOpsAgent, false},
		{"PUT", "/deployments/api/applications/env:app/home", `{"home":"nodes"}`, RolesOpsSy, false},
	}
}

func (r route) send(t *testing.T, h http.Handler, header http.Header) int {
	t.Helper()
	var body []byte
	if r.body != "" {
		body = []byte(r.body)
	}
	return call(t, h, r.method, r.path, body, header).Code
}

func TestTheRouteTableCoversEveryRegisteredDoor(t *testing.T) {
	h := newHarness(t, closedPool(t), nil, true).h
	h.Names, h.PublicNames = &names.Deployed{}, &publicingress.Service{}
	mux := http.NewServeMux()
	implemented := h.Register(mux)
	covered := map[string]bool{"GET /deployments/api/names": true, "GET /deployments/api/public-names": true} // the open doors (listnames_test.go)
	for _, r := range routes() {
		req, _ := http.NewRequest(r.method, r.path, nil)
		_, pat := mux.Handler(req)
		if !implemented[pat] {
			t.Errorf("table route %s %s matches no registered door (%q)", r.method, r.path, pat)
		}
		covered[pat] = true
	}
	for pattern := range implemented {
		if !covered[pattern] {
			t.Errorf("registered door %q is missing from the route table", pattern)
		}
	}

	_, isImplemented := h.RouteSet()
	req, _ := http.NewRequest("GET", "/deployments/api/pins", nil)
	if !isImplemented(req) {
		t.Fatal("the strangler matcher claims an implemented door")
	}
	req, _ = http.NewRequest("GET", "/deployments/api/not-a-door", nil)
	if isImplemented(req) {
		t.Fatal("the strangler matcher leaves an unknown path to the proxy")
	}
}

func TestOptionalDoorsAreOnlyRegisteredWithTheirDependency(t *testing.T) {
	h := &Handlers{DisableAuth: true}
	implemented := h.Register(http.NewServeMux())
	for _, p := range []string{
		"POST /deployments/api/host-claims/check",
		"GET /deployments/api/split-check",
		"POST /deployments/api/events/software-released",
		"PUT /deployments/api/deployment-requests/{id}/auto-resolve",
		"DELETE /deployments/api/deployment-requests/{id}/auto-resolve",
		"GET /deployments/api/claims/toggles",
		"GET /deployments/api/egress-grants",
		"GET /deployments/api/public-claims",
		"GET /deployments/api/endpoints",
		"GET /deployments/api/public-edge",
		"GET /deployments/api/resolver-drift",
		"GET /deployments/api/names",
		"GET /deployments/api/public-names",
		"GET /deployments/api/live",
	} {
		if implemented[p] {
			t.Errorf("%s is registered without its dependency", p)
		}
	}
	if !implemented["GET /deployments/api/pins"] {
		t.Fatal("the core doors are always registered")
	}
}

// --- MachineGuardEnforcedTest ------------------------------------------------------------------

func enforced(t *testing.T) (*harness, *fakeIdp) {
	t.Helper()
	idp := newFakeIdp(t)
	return newHarness(t, migratedPool(t), idp.validator(), false), idp
}

func TestEveryDoorWithNoTokenIsRefused401(t *testing.T) {
	hh, _ := enforced(t)
	for _, r := range routes() {
		if got := r.send(t, hh.mux, nil); got != http.StatusUnauthorized {
			t.Errorf("%s %s with no token = %d, want 401", r.method, r.path, got)
		}
	}
}

func TestATokenMintedForAnotherAudienceIsRefused401OnEveryWrite(t *testing.T) {
	hh, idp := enforced(t)
	wrongAud := bearer(idp.mint(t, "qits-ci", "qits-platform-artifacts", "qits:system"))
	for _, r := range routes() {
		if !r.machineOnly {
			continue
		}
		if got := r.send(t, hh.mux, wrongAud); got != http.StatusUnauthorized {
			t.Errorf("%s %s with a token for another audience = %d, want 401", r.method, r.path, got)
		}
	}
	// A token signed by somebody else is refused the same way.
	other := newFakeIdp(t)
	if got := call(t, hh.mux, "GET", "/deployments/api/pins", nil, bearer(other.mint(t, "x", auth.Audience, "qits:system"))).Code; got != http.StatusUnauthorized {
		t.Fatalf("a foreign signature = %d, want 401", got)
	}
}

func TestATokenGrantedNoRolesIsRefused403OnEveryGuardedDoor(t *testing.T) {
	hh, idp := enforced(t)
	roleless := bearer(idp.mint(t, "qits-ci", auth.Audience))
	for _, r := range routes() {
		if got := r.send(t, hh.mux, roleless); got != http.StatusForbidden {
			t.Errorf("%s %s with a roleless token = %d, want 403", r.method, r.path, got)
		}
	}
}

func TestAMachineBearerPassesEveryDoor(t *testing.T) {
	// qits-3092: qits:system is admitted everywhere, so the machine token that writes the topology
	// also reads it back. (The Java suite refused machines on the person reads; that split is
	// retired platform-wide.)
	hh, idp := enforced(t)
	machine := bearer(idp.mint(t, "qits-ci", auth.Audience, "qits:system"))
	for _, r := range routes() {
		if got := r.send(t, hh.mux, machine); got == http.StatusUnauthorized || got == http.StatusForbidden {
			t.Errorf("%s %s with a machine token = %d", r.method, r.path, got)
		}
	}
}

func TestTheRightTokenDrivesTheTopologyWritesEndToEnd(t *testing.T) {
	hh, idp := enforced(t)
	machine := bearer(idp.mint(t, "qits-ci", auth.Audience, "qits:system"))
	rec := call(t, hh.mux, "POST", "/deployments/api/environments", []byte(`{"name":"guarded-env"}`), machine)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create = %d %s", rec.Code, rec.Body)
	}
	envID := createdEnvironment(t, hh.pool, rec)
	steps := []struct {
		method, path, body string
		want               int
	}{
		{"PATCH", "/deployments/api/environments/" + envID, `{"name":"guarded-env-2"}`, http.StatusOK},
		{"PUT", "/deployments/api/services/guarded-machine", `{"availableOnEnv":false,"environmentIds":["` + envID + `"]}`, http.StatusCreated},
		{"POST", "/deployments/api/events/software-released", `{"repoId":"guarded-repo","version":"2026.903.193059"}`, http.StatusAccepted},
		{"DELETE", "/deployments/api/services/guarded-machine", "", http.StatusNoContent},
		{"DELETE", "/deployments/api/environments/" + envID, "", http.StatusNoContent},
	}
	for _, s := range steps {
		var body []byte
		if s.body != "" {
			body = []byte(s.body)
		}
		if got := call(t, hh.mux, s.method, s.path, body, machine); got.Code != s.want {
			t.Fatalf("%s %s = %d %s, want %d", s.method, s.path, got.Code, got.Body, s.want)
		}
	}
}

func TestQitsAdminInAMachineTokensGroupsIsStillRefusedOnEveryMachineOnlyDoor(t *testing.T) {
	hh, idp := enforced(t)
	admin := bearer(idp.mint(t, "qits-ci", auth.Audience, "qits:admin"))
	for _, r := range routes() {
		got := r.send(t, hh.mux, admin)
		allowed := slices.Contains(r.roles, "qits:admin") && !r.machineOnly
		if allowed && (got == http.StatusUnauthorized || got == http.StatusForbidden) {
			t.Errorf("%s %s admits qits:admin, got %d", r.method, r.path, got)
		}
		if !allowed && got != http.StatusForbidden {
			t.Errorf("%s %s refuses qits:admin, got %d", r.method, r.path, got)
		}
	}
}

// Each person role reaches exactly the doors its role group names, through the real bearer path.
func TestEveryRoleReachesExactlyItsDoors(t *testing.T) {
	hh, idp := enforced(t)
	for _, role := range []string{"qits:admin", "qits:admin-agent", "qits:desk-admin", "qits:desk", "qits:agent"} {
		tok := bearer(idp.mint(t, "person", auth.Audience, role))
		for _, r := range routes() {
			got := r.send(t, hh.mux, tok)
			allowed := slices.Contains(r.roles, role) && !r.machineOnly
			if allowed && (got == http.StatusUnauthorized || got == http.StatusForbidden) {
				t.Errorf("%s: %s %s should admit, got %d", role, r.method, r.path, got)
			}
			if !allowed && got != http.StatusForbidden {
				t.Errorf("%s: %s %s should refuse, got %d", role, r.method, r.path, got)
			}
		}
	}
}

// --- MachineGuardOffTest -------------------------------------------------------------------------

func TestWithAuthDisabledTheWritesAcceptACredentialFreeCall(t *testing.T) {
	hh := newHarness(t, migratedPool(t), nil, true)
	for _, c := range []struct {
		method, path, body string
		want               int
	}{
		{"POST", "/deployments/api/events/software-released", `{"repoId":"unguarded-repo","version":"2026.903.193059"}`, http.StatusAccepted},
		{"POST", "/deployments/api/environments", `{"name":"unguarded-env"}`, http.StatusCreated},
		{"PUT", "/deployments/api/services/unguarded-service", `{"deploymentTarget":"PLATFORM","branch":"main","availableOnEnv":false}`, http.StatusCreated},
	} {
		if got := call(t, hh.mux, c.method, c.path, []byte(c.body), nil); got.Code != c.want {
			t.Fatalf("%s %s = %d %s", c.method, c.path, got.Code, got.Body)
		}
	}
}

func TestWithoutAValidatorAndWithAuthOnTheGuardStillAsksForAnIdentity(t *testing.T) {
	hh := newHarness(t, migratedPool(t), nil, false)
	if got := call(t, hh.mux, "GET", "/deployments/api/pins", nil, nil); got.Code != http.StatusUnauthorized {
		t.Fatalf("no claims and auth on = %d, want 401", got.Code)
	}
}

// --- AgentReadAccessTest -------------------------------------------------------------------------

func asRole(r *http.Request, roles ...string) *http.Request {
	return r.WithContext(auth.WithClaims(r.Context(), &auth.Claims{RegisteredClaims: jwt.RegisteredClaims{Subject: "someone"}, Groups: roles}))
}

func TestAnAgentReadsAndCannotWrite(t *testing.T) {
	hh, idp := enforced(t)
	agent := bearer(idp.mint(t, "agent", auth.Audience, "qits:agent"))
	machine := bearer(idp.mint(t, "qits-ci", auth.Audience, "qits:system"))
	rec := call(t, hh.mux, "POST", "/deployments/api/environments", []byte(`{"name":"agt-env"}`), machine)
	envID := createdEnvironment(t, hh.pool, rec)
	reads := []string{
		"/deployments/api/deployments?environmentId=" + envID, "/deployments/api/deployment-requests?environmentId=" + envID,
		"/deployments/api/environments/" + envID, "/deployments/api/environments/" + envID + "/links",
		"/deployments/api/applications", "/deployments/api/environments",
		"/deployments/api/services", "/deployments/api/pins", "/deployments/api/claims/idp-clients",
		"/deployments/api/claims/databases", "/deployments/api/claims/toggles", "/deployments/api/resolver-drift", "/deployments/api/service-homes", "/deployments/api/moves", "/deployments/api/repositories/agt-repo/active",
		"/deployments/api/settings", "/deployments/api/egress-grants", "/deployments/api/public-claims", "/deployments/api/endpoints", "/deployments/api/public-edge", "/deployments/api/split-check",
	}
	for _, p := range reads {
		if got := call(t, hh.mux, "GET", p, nil, agent); got.Code != http.StatusOK {
			t.Errorf("agent GET %s = %d %s", p, got.Code, got.Body)
		}
	}
	writes := []struct{ method, path string }{
		{"POST", "/deployments/api/environments"}, {"PATCH", "/deployments/api/environments/x"},
		{"DELETE", "/deployments/api/environments/x"}, {"PUT", "/deployments/api/services/agt-refused"},
		{"DELETE", "/deployments/api/services/agt-refused"}, {"POST", "/deployments/api/events/software-released"},
		{"POST", "/deployments/api/applications/x:agt-refused/scale"}, {"POST", "/deployments/api/applications/x:agt-refused/restart"},
		{"POST", "/deployments/api/applications/x:agt-refused/decommission"}, {"POST", "/deployments/api/applications/x:agt-refused/retire"},
		{"PUT", "/deployments/api/settings/a/b/C"},
		{"POST", "/deployments/api/resolver-drift/align"},
		{"PUT", "/deployments/api/applications/x:agt-refused/home"},
	}
	for _, w := range writes {
		if got := call(t, hh.mux, w.method, w.path, []byte(`{}`), agent); got.Code != http.StatusForbidden {
			t.Errorf("agent %s %s = %d, want 403", w.method, w.path, got.Code)
		}
	}
}

func TestAnAdminAgentAndTheDeskOperateTheLeversAndAPlainAgentCannot(t *testing.T) {
	hh, idp := enforced(t)
	levers := []struct{ path, body string }{
		{"/deployments/api/applications/nowhere:no-such-app/scale", `{"replicas":1}`},
		{"/deployments/api/applications/nowhere:no-such-app/restart", ""},
		{"/deployments/api/applications/nowhere:no-such-app/decommission", ""},
		{"/deployments/api/applications/nowhere:no-such-app/retire", ""},
	}
	for _, role := range []string{"qits:admin-agent", "qits:desk", "qits:desk-admin"} {
		tok := bearer(idp.mint(t, "lever", auth.Audience, role))
		for _, l := range levers {
			var body []byte
			if l.body != "" {
				body = []byte(l.body)
			}
			if got := call(t, hh.mux, "POST", l.path, body, tok); got.Code != http.StatusNotFound {
				t.Errorf("%s POST %s = %d %s, want 404 (admitted, nothing there)", role, l.path, got.Code, got.Body)
			}
		}
	}
	agent := bearer(idp.mint(t, "agent", auth.Audience, "qits:agent"))
	if got := call(t, hh.mux, "POST", levers[0].path, []byte(levers[0].body), agent); got.Code != http.StatusForbidden {
		t.Fatalf("plain agent scale = %d, want 403", got.Code)
	}
}

// --- DeskAdminParityTest -------------------------------------------------------------------------

// Writing settings is the exception: TestWhoWritesSettings.
func TestEveryRoleGroupAdmittingTheAdminAgentAdmitsTheDeskAdmin(t *testing.T) {
	groups := map[string][]string{
		"RolesSystemOnly": RolesSystemOnly, "RolesOps": RolesOps, "RolesOpsSy": RolesOpsSy, "RolesOpsAgent": RolesOpsAgent,
		"RolesOpsAgentSy": RolesOpsAgentSy, "RolesSettingsRd": RolesSettingsRd, "RolesSettingsWr": RolesSettingsWr,
		"RolesClaims": RolesClaims, "RolesTables": RolesTables,
	}
	for name, roles := range groups {
		if name == "RolesSettingsWr" {
			continue // an admin agent equals a human admin, and the desk does not (qits-5558)
		}
		if slices.Contains(roles, "qits:admin-agent") != slices.Contains(roles, "qits:desk-admin") {
			t.Errorf("%s = %v: qits:admin-agent and qits:desk-admin must be admitted together", name, roles)
		}
	}
	// And over the live doors: whatever the admin-agent gets, the desk-admin gets.
	hh := newHarness(t, migratedPool(t), nil, false)
	for _, r := range routes() {
		if slices.Equal(r.roles, RolesSettingsWr) {
			continue
		}
		statusFor := func(role string) int {
			req := asRole(newReq(r), role)
			rec := httptestRecorder()
			hh.mux.ServeHTTP(rec, req)
			return rec.Code
		}
		a, d := statusFor("qits:admin-agent"), statusFor("qits:desk-admin")
		if (a == http.StatusForbidden) != (d == http.StatusForbidden) {
			t.Errorf("%s %s: admin-agent %d, desk-admin %d", r.method, r.path, a, d)
		}
	}
}

// --- checkRoles, actor helpers, ETag matching ----------------------------------------------------

func TestCheckRoles(t *testing.T) {
	on := &Handlers{}
	off := &Handlers{DisableAuth: true}
	req := func(roles ...string) *http.Request {
		r, _ := http.NewRequest("GET", "/", nil)
		if roles == nil {
			return r
		}
		return asRole(r, roles...)
	}
	cases := []struct {
		name        string
		h           *Handlers
		r           *http.Request
		allowed     []string
		machineOnly bool
		want        int // 0 = admitted
	}{
		{"no claims, auth on", on, req(), RolesOps, false, http.StatusUnauthorized},
		{"no claims, auth off", off, req(), RolesOps, false, 0},
		{"machine-only refuses a person", on, req("qits:admin"), RolesSystemOnly, true, http.StatusForbidden},
		{"machine-only admits the system", on, req("qits:system"), RolesSystemOnly, true, 0},
		{"a listed role", on, req("qits:desk"), RolesOps, false, 0},
		{"an unlisted role", on, req("qits:agent"), RolesOps, false, http.StatusForbidden},
		{"the system is admitted everywhere", on, req("qits:system"), RolesOps, false, 0},
		{"claims are checked even with auth off", off, req("qits:agent"), RolesOps, false, http.StatusForbidden},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := c.h.checkRoles(c.r, c.allowed, c.machineOnly)
			if c.want == 0 {
				if err != nil {
					t.Fatalf("want admitted, got %v", err)
				}
				return
			}
			wantHTTP(t, err, c.want)
		})
	}
}

func TestActorHelpers(t *testing.T) {
	ctx := context.Background()
	if actorFrom(ctx) != nil || actorStr(ctx) != "an operator" {
		t.Fatal("no claims is no actor")
	}
	blank := auth.WithClaims(ctx, &auth.Claims{RegisteredClaims: jwt.RegisteredClaims{Subject: "  "}})
	if actorFrom(blank) != nil {
		t.Fatal("a blank subject is no actor")
	}
	alice := auth.WithClaims(ctx, &auth.Claims{RegisteredClaims: jwt.RegisteredClaims{Subject: "alice"}})
	if a := actorFrom(alice); a == nil || *a != "alice" || actorStr(alice) != "alice" {
		t.Fatalf("actor = %v", a)
	}
}

func TestIfNoneMatchMatches(t *testing.T) {
	cases := map[string]bool{
		"":                false,
		"  ":              false,
		`"7"`:             true,
		`W/"7"`:           true,
		`"6", "7"`:        true,
		"*":               true,
		`"8"`:             false,
		"7":               true,
		`"6" , W/"9", x`:  false,
		`"6", *`:          true,
		`W/"70"`:          false,
		`"7"   ,  "8"   `: true,
	}
	for header, want := range cases {
		if got := ifNoneMatchMatches(header, "7"); got != want {
			t.Errorf("ifNoneMatchMatches(%q) = %v, want %v", header, got, want)
		}
	}
}
