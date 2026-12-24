package api

import (
	"encoding/json"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/egress"
)

func TestARefusedGrantNamesItsProject(t *testing.T) {
	slug, app := "alpha", "qits-ci"
	raw, err := json.Marshal(egressTableOf(egress.ShownTable{Refused: []egress.ShownRefused{
		{Refused: egress.Refused{Principal: "project:1", Reason: "bad"}, ProjectSlug: &slug},
		{Refused: egress.Refused{Principal: "application:qits-ci", Application: &app, Reason: "bad"}},
	}}))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`{"principal":"project:1","application":null,"deployedVersion":null,"reason":"bad","projectSlug":"alpha"}`,
		`{"principal":"application:qits-ci","application":"qits-ci","deployedVersion":null,"reason":"bad","projectSlug":null}`,
	} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("%s lacks %s", raw, want)
		}
	}
}
