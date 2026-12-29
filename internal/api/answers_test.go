package api

import (
	"encoding/json"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/egress"
)

func TestAGrantNamesItsApplicationOrItsProjectAndNoPrincipal(t *testing.T) {
	slug, app, probe, provider, owner := "alpha", "qits-ci", "/rate_limit", "github", "QuicklyIterateTheSoftware"
	exp := int32(365)
	raw, err := json.Marshal(egressTableOf(egress.ShownTable{Routes: []egress.ShownRoute{
		{GrantRoute: egress.GrantRoute{
			Principal: "project:1", Name: "portal", ProjectSlug: &slug, Probe: &probe,
			Token: &egress.TokenMetadata{Provider: &provider, Owner: &owner, ExpiresIn: &exp, Permissions: []string{"contents:write"}},
		}},
	}, Refused: []egress.ShownRefused{
		{Refused: egress.Refused{Principal: "project:1", Reason: "bad"}, ProjectSlug: &slug},
		{Refused: egress.Refused{Principal: "application:qits-ci", Application: &app, Reason: "bad"}},
	}}))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "principal") || strings.Contains(string(raw), "project:1") {
		t.Errorf("the project's id is in %s", raw)
	}
	for _, want := range []string{
		`"name":"portal"`,
		`"projectSlug":"alpha"`,
		`"probe":"/rate_limit"`,
		`"provider":"github"`,
		`"owner":"QuicklyIterateTheSoftware"`,
		`"expiresIn":365`,
		`"permissions":["contents:write"]`,
		`{"application":null,"deployedVersion":null,"reason":"bad","projectSlug":"alpha"}`,
		`{"application":"qits-ci","deployedVersion":null,"reason":"bad","projectSlug":null}`,
	} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("%s lacks %s", raw, want)
		}
	}
}
