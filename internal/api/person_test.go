package api

// qits-5003: only a person decides what is public. The callers are the tokens qits-idp issues
// (internal/domain/tokens.go, CommissionRoles in internal/crypto/claims.go), and what it does not.

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

type caller struct {
	name            string
	sub, cred, kind string
	act             string
	groups          []string
	person          bool
	decidesARelease bool // approves an ordinary held release, as before
}

func callers() []caller {
	dyn := "dyn-w-1"
	return []caller{
		{name: "a person", sub: "u-1", cred: "cli", groups: []string{"qits:admin"}, person: true, decidesARelease: true},
		{name: "a person who may act through agents", sub: "u-1", cred: "cli", groups: []string{"qits:admin-agent"}, person: true, decidesARelease: true},
		{name: "a person with every role", sub: "u-1", cred: "cli", groups: []string{"qits:admin", "qits:admin-agent", "qits:agent", "qits:desk-admin"}, person: true, decidesARelease: true},

		{name: "a person without an admin role", sub: "u-1", cred: "cli", groups: []string{"qits:agent"}, decidesARelease: true},
		{name: "a person's git credential", sub: "u-1", cred: "workstation", groups: []string{"qits:git:external"}},
		{name: "a service acting for a person", sub: "u-1", cred: "cli", act: `{"sub":"dev-qits-egress-goservice"}`, groups: []string{"qits:admin"}, decidesARelease: true},

		{name: "a workspace agent", sub: dyn, kind: "workspace", groups: []string{"qits:agent", "clients/" + dyn}, decidesARelease: true},
		{name: "an admin agent", sub: dyn, kind: "workspace-admin", groups: []string{"qits:agent", "qits:admin-agent", "clients/" + dyn}, decidesARelease: true},
		{name: "a project agent", sub: dyn, kind: "project-agent", groups: []string{"qits:agent", "clients/" + dyn}, decidesARelease: true},
		{name: "the desk", sub: dyn, kind: "desk-delivery", groups: []string{"qits:agent", "qits:desk", "clients/" + dyn}, decidesARelease: true},
		{name: "the desk with qits:desk-admin", sub: dyn, kind: "desk-delivery", groups: []string{"qits:agent", "qits:desk", "qits:desk-admin", "clients/" + dyn}, decidesARelease: true},
		{name: "an agent with qits:desk-admin", sub: dyn, kind: "workspace-admin", groups: []string{"qits:agent", "qits:desk-admin", "clients/" + dyn}, decidesARelease: true},
		{name: "a CI run", sub: dyn, kind: "ci-run", groups: []string{"qits:ci-run", "clients/" + dyn}},
		{name: "a service client", sub: "dev-qits-ci", groups: []string{"qits:system", "clients/dev-qits-ci"}, decidesARelease: true},
		{name: "a service client with qits:admin", sub: "dev-qits-ci", groups: []string{"qits:system", "qits:admin", "clients/dev-qits-ci"}, decidesARelease: true},

		// Tokens that do not say what they are, or say two things.
		{name: "an admin token of no kind", sub: "u-1", groups: []string{"qits:admin"}, decidesARelease: true},
		{name: "an unknown credential type", sub: "u-1", cred: "browser", groups: []string{"qits:admin"}, decidesARelease: true},
		{name: "a sign-in with an agent's context", sub: "u-1", cred: "cli", kind: "workspace-admin", groups: []string{"qits:admin"}, decidesARelease: true},
		{name: "a sign-in with an unknown context", sub: "u-1", cred: "cli", kind: "new-kind", groups: []string{"qits:admin"}, decidesARelease: true},
		{name: "a sign-in with a client's group", sub: "u-1", cred: "cli", groups: []string{"qits:admin", "clients/u-1"}, decidesARelease: true},
		{name: "a sign-in of a commissioned client", sub: dyn, cred: "cli", groups: []string{"qits:admin"}, decidesARelease: true},
		{name: "a sign-in without a subject", cred: "cli", groups: []string{"qits:admin"}, decidesARelease: true},
	}
}

func (c caller) token(t *testing.T, idp *fakeIdp) http.Header {
	claims := auth.Claims{
		RegisteredClaims: jwt.RegisteredClaims{Subject: c.sub, Audience: jwt.ClaimStrings{auth.Audience}},
		Groups:           c.groups, CredentialType: c.cred, ContextKind: c.kind,
	}
	if c.act != "" {
		claims.Act = json.RawMessage(c.act)
	}
	return bearer(idp.mintAs(t, claims))
}

// declaredPort is a port that nobody has answered, and a request held for manual deployment of the
// release that publishes it.
func (h *harness) declaredPort(t *testing.T) (endpoint, held string) {
	t.Helper()
	ctx, q, now := t.Context(), store.New(h.pool), time.Now().UTC()
	env, err := q.InsertEnvironment(ctx, store.InsertEnvironmentParams{ID: ids.New().String(), Name: "e" + ids.New().String()[24:], Network: "n", CreatedAt: now})
	if err != nil {
		t.Fatal(err)
	}
	endpoint = ids.New().String()
	if err := q.UpsertEndpoint(ctx, store.UpsertEndpointParams{ID: endpoint, EnvironmentID: env.ID, ProjectSlug: "qits", ApplicationName: "app",
		Kind: "port", Target: "27812/udp", Cookies: []string{}, DeclaredAt: now, Access: "open"}); err != nil {
		t.Fatal(err)
	}
	repo := "repo"
	r, err := q.InsertDeploymentRequest(ctx, store.InsertDeploymentRequestParams{ID: ids.New().String(), ApplicationName: "app", Version: "1.0.0",
		EnvironmentID: &env.ID, RepoID: &repo, QualityGate: "UNMET", CreatedAt: now, DeployHold: true})
	if err != nil {
		t.Fatal(err)
	}
	return endpoint, r.ID
}

func (h *harness) stateOf(t *testing.T, endpoint string) endpoints.Shown {
	t.Helper()
	list, err := h.h.Endpoints.List(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range list.Endpoints {
		if e.ID == endpoint {
			return e
		}
	}
	t.Fatal("the endpoint is gone")
	return endpoints.Shown{}
}

func TestOnlyAPersonClosesWhatIsPublic(t *testing.T) {
	hh, idp := enforced(t)
	for _, c := range callers() {
		t.Run(c.name, func(t *testing.T) {
			endpoint, held := hh.declaredPort(t)
			token := c.token(t, idp)
			post := func(path string) int {
				return call(t, hh.mux, "POST", "/deployments/api/"+path, nil, token).Code
			}
			for _, a := range []struct{ verb, state string }{{"refuse", apigen.DeclaredEndpointStateRefused.String()}, {"approve", apigen.DeclaredEndpointStateAllowed.String()}} {
				if !c.person {
					if got := post("endpoints/" + endpoint + "/" + a.verb); got != http.StatusForbidden {
						t.Errorf("%s = %d, want 403", a.verb, got)
					}
					if e := hh.stateOf(t, endpoint); e.State != apigen.DeclaredEndpointStateAllowed || e.DecidedBy != nil {
						t.Fatalf("%+v", e)
					}
					continue
				}
				if got := post("endpoints/" + endpoint + "/" + a.verb); got != http.StatusOK {
					t.Fatalf("%s = %d", a.verb, got)
				}
				if e := hh.stateOf(t, endpoint); e.State.String() != a.state || e.DecidedBy == nil || *e.DecidedBy != c.sub || e.DecidedAt == nil {
					t.Fatalf("%+v", e)
				}
			}
			// Manual deployment is no approval of what is public: agents and the desk start and decline it
			// too, also with a port.
			want := http.StatusForbidden
			if c.decidesARelease {
				want = http.StatusOK
			}
			if got := post("deployment-requests/" + held + "/approve"); got != want {
				t.Errorf("start a held release = %d, want %d", got, want)
			}
			_, held = hh.declaredPort(t)
			if got := post("deployment-requests/" + held + "/decline"); got != want {
				t.Errorf("decline a held release = %d, want %d", got, want)
			}
		})
	}
}

// With the token check off nobody has proved to be a person.
func TestWithAuthDisabledNobodyClosesWhatIsPublic(t *testing.T) {
	hh := newHarness(t, migratedPool(t), nil, true)
	endpoint, _ := hh.declaredPort(t)
	for _, verb := range []string{"approve", "refuse"} {
		if got := call(t, hh.mux, "POST", "/deployments/api/endpoints/"+endpoint+"/"+verb, nil, nil); got.Code != http.StatusForbidden {
			t.Errorf("%s = %d", verb, got.Code)
		}
	}
}

func TestAnUnknownEndpointIs404(t *testing.T) {
	hh, idp := enforced(t)
	if got := call(t, hh.mux, "POST", "/deployments/api/endpoints/none/approve", nil, callers()[0].token(t, idp)); got.Code != http.StatusNotFound {
		t.Fatalf("%d %s", got.Code, got.Body)
	}
}
