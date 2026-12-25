package api

// Who starts and declines a held release. The callers are the tokens qits-idp issues
// (internal/domain/tokens.go, CommissionRoles in internal/crypto/claims.go), and what it does not.

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

type caller struct {
	name            string
	sub, cred, kind string
	act             string
	groups          []string
	decidesARelease bool
}

func callers() []caller {
	dyn := "dyn-w-1"
	return []caller{
		{name: "a person", sub: "u-1", cred: "cli", groups: []string{"qits:admin"}, decidesARelease: true},
		{name: "a person who may act through agents", sub: "u-1", cred: "cli", groups: []string{"qits:admin-agent"}, decidesARelease: true},
		{name: "a person with every role", sub: "u-1", cred: "cli", groups: []string{"qits:admin", "qits:admin-agent", "qits:agent", "qits:desk-admin"}, decidesARelease: true},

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

// heldRelease is a request held for manual deployment.
func (h *harness) heldRelease(t *testing.T) string {
	t.Helper()
	ctx, q, now := t.Context(), store.New(h.pool), time.Now().UTC()
	env, err := q.InsertEnvironment(ctx, store.InsertEnvironmentParams{ID: ids.New().String(), Name: "e" + ids.New().String()[24:], Network: "n", CreatedAt: now})
	if err != nil {
		t.Fatal(err)
	}
	repo := "repo"
	r, err := q.InsertDeploymentRequest(ctx, store.InsertDeploymentRequestParams{ID: ids.New().String(), ApplicationName: "app", Version: "1.0.0",
		EnvironmentID: &env.ID, RepoID: &repo, QualityGate: "UNMET", CreatedAt: now, DeployHold: true})
	if err != nil {
		t.Fatal(err)
	}
	return r.ID
}

// Manual deployment is no review: agents and the desk start and decline it too.
func TestWhoStartsAndDeclinesAHeldRelease(t *testing.T) {
	hh, idp := enforced(t)
	for _, c := range callers() {
		t.Run(c.name, func(t *testing.T) {
			token := c.token(t, idp)
			want := http.StatusForbidden
			if c.decidesARelease {
				want = http.StatusOK
			}
			for _, verb := range []string{"approve", "decline"} {
				if got := call(t, hh.mux, "POST", "/deployments/api/deployment-requests/"+hh.heldRelease(t)+"/"+verb, nil, token).Code; got != want {
					t.Errorf("%s = %d, want %d", verb, got, want)
				}
			}
		})
	}
}
