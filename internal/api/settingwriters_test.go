package api

import (
	"bytes"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/settings"
	"qits.wohlben.eu/qits-integrations-golib/auth"
)

// settingWriter mints the token of one caller. agentID is left out when empty.
func (f *fakeIdp) settingWriter(t *testing.T, sub, cred, kind, agentID string, groups ...string) http.Header {
	t.Helper()
	claims := jwt.MapClaims{
		"iss": f.issuer, "aud": auth.Audience, "sub": sub, "groups": groups,
		"iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix(),
	}
	for name, v := range map[string]string{"credential_type": cred, "context_kind": kind, "agent_id": agentID} {
		if v != "" {
			claims[name] = v
		}
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	tok.Header["kid"] = "k1"
	signed, err := tok.SignedString(f.key)
	if err != nil {
		t.Fatal(err)
	}
	return bearer("Bearer " + signed)
}

// An admin agent writes settings as a human admin does (qits-5558): the row and the log name the
// agent, and no log has the value. The desk and other agents are refused as before.
func TestWhoWritesSettings(t *testing.T) {
	const dyn, agentID, value = "dyn-w-1", "01a0-agent", "a-value-nobody-logs"
	hh, idp := enforced(t)
	var logged bytes.Buffer
	hh.h.Log = slog.New(slog.NewTextHandler(&logged, nil))
	for _, c := range []struct {
		name, sub, cred, kind, agentID string
		groups                         []string
		by                             string // empty: refused
	}{
		{name: "a person", sub: "u-1", cred: "cli", groups: []string{"qits:admin"}, by: "u-1"},
		{name: "a service", sub: "dev-qits-ci", groups: []string{"qits:system", "clients/dev-qits-ci"}, by: "dev-qits-ci"},
		{name: "an admin agent", sub: dyn, kind: "workspace-admin", agentID: agentID, groups: []string{"qits:agent", "qits:admin-agent", "clients/" + dyn}, by: "agent:" + agentID},
		{name: "an admin agent without an id", sub: dyn, kind: "workspace-admin", groups: []string{"qits:agent", "qits:admin-agent", "clients/" + dyn}, by: "agent:" + dyn},
		{name: "an agent", sub: dyn, kind: "workspace", agentID: agentID, groups: []string{"qits:agent", "clients/" + dyn}},
		{name: "a project agent", sub: dyn, kind: "project-agent", groups: []string{"qits:agent", "clients/" + dyn}},
		{name: "the desk", sub: dyn, kind: "desk-delivery", groups: []string{"qits:agent", "qits:desk", "clients/" + dyn}},
		{name: "the desk with qits:desk-admin", sub: dyn, kind: "desk-delivery", groups: []string{"qits:agent", "qits:desk", "qits:desk-admin", "clients/" + dyn}},
		{name: "a CI run", sub: dyn, kind: "ci-run", groups: []string{"qits:ci-run", "clients/" + dyn}},
	} {
		t.Run(c.name, func(t *testing.T) {
			logged.Reset()
			token := idp.settingWriter(t, c.sub, c.cred, c.kind, c.agentID, c.groups...)
			put := func(key string) (int, settings.SettingDTO) {
				rec := call(t, hh.mux, "PUT", "/deployments/api/settings/app/dev/"+key, []byte(`{"value":"`+value+`","secret":true}`), token)
				if rec.Code != http.StatusOK {
					return rec.Code, settings.SettingDTO{}
				}
				return rec.Code, decode[settings.SettingDTO](t, rec)
			}
			del := func() int {
				return call(t, hh.mux, "DELETE", "/deployments/api/settings/app/dev/WRITTEN_KEY", nil, token).Code
			}
			status, row := put("WRITTEN_KEY")
			if c.by == "" {
				if d := del(); status != http.StatusForbidden || d != http.StatusForbidden || logged.Len() != 0 {
					t.Fatalf("PUT = %d, DELETE = %d, want 403 and no log, got %q", status, d, logged.String())
				}
				return
			}
			if status != http.StatusOK || row.UpdatedBy == nil || *row.UpdatedBy != c.by || row.Value != nil {
				t.Fatalf("PUT = %d by %v, want 200 by %s and no value", status, row.UpdatedBy, c.by)
			}
			// What nobody may set stays refused.
			for _, key := range slices.Concat([]string{domain.TrustAnchorsKey}, domain.IdpRegistrarKeys) {
				if got, _ := put(key); got != http.StatusBadRequest {
					t.Errorf("PUT %s = %d, want 400", key, got)
				}
			}
			if got := del(); got != http.StatusNoContent {
				t.Fatalf("DELETE = %d, want 204", got)
			}
			lines := strings.Split(strings.TrimSpace(logged.String()), "\n")
			if len(lines) != 2 || !strings.Contains(lines[0], "was set") || !strings.Contains(lines[1], "was deleted") {
				t.Fatalf("%d log lines, want one for each write", len(lines))
			}
			for _, line := range lines {
				if !strings.Contains(line, "key=WRITTEN_KEY by="+c.by) || strings.Contains(line, value) {
					t.Errorf("a log line does not name the key and %s, or states the value", c.by)
				}
			}
		})
	}
}
