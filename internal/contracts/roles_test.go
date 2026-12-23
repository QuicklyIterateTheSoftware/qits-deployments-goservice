package contracts_test

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/contracts"
)

// TestRoles holds the roles docs/openapi.yml names to the REST surface with its real token check.
func TestRoles(t *testing.T) {
	validator, bearer := newRoleIdp(t)
	contracts.CheckRoles(t, contracts.RolesOptions{
		Golden: contracts.GoldenOptions{
			BaseURL: newStateBackend(t, validator).srv.URL,
			State: func(t *testing.T, state string) contracts.GoldenState {
				b := newStateBackend(t, validator)
				seeded, _ := seedProviderState(t, b, state)
				params := map[string]any{}
				for k, v := range seeded {
					params[k] = v
				}
				return contracts.GoldenState{BaseURL: b.srv.URL, Params: params}
			},
		},
		Authorization: bearer,
	})
}

// newRoleIdp is an idp with one key: the validator that trusts it, and the Authorization header of
// a caller holding exactly the given roles.
func newRoleIdp(t testing.TB) (*auth.Validator, func(t *testing.T, roles ...string) string) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"issuer": srv.URL, "jwks_uri": srv.URL + "/jwks"})
	})
	mux.HandleFunc("/jwks", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]string{{
			"kty": "RSA", "kid": "k1", "use": "sig",
			"n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
			"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
		}}})
	})
	return &auth.Validator{IdpURL: srv.URL}, func(t *testing.T, roles ...string) string {
		t.Helper()
		// The roles of a person come with a person's sign-in, which some operations ask for.
		credential := ""
		if !slices.ContainsFunc(roles, func(r string) bool { return r != "qits:admin" && r != "qits:admin-agent" }) {
			credential = "cli"
		}
		token := jwt.NewWithClaims(jwt.SigningMethodRS256, auth.Claims{
			RegisteredClaims: jwt.RegisteredClaims{
				Subject:   "caller",
				Issuer:    srv.URL,
				Audience:  jwt.ClaimStrings{auth.Audience},
				ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
			},
			Groups:         roles,
			CredentialType: credential,
		})
		token.Header["kid"] = "k1"
		signed, err := token.SignedString(key)
		if err != nil {
			t.Fatal(err)
		}
		return "Bearer " + signed
	}
}
