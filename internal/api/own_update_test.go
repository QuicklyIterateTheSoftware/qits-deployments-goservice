package api

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"
)

// TestAllUnpersistedLeverRoutesAnswer503WhenDeployerIsStopping verifies every unpersisted operator
// lever endpoint maps domain.ServiceUnavailable to HTTP 503 (never 500 or 202) once Run's context
// cancels on SIGTERM.
func TestAllUnpersistedLeverRoutesAnswer503WhenDeployerIsStopping(t *testing.T) {
	hh := newHarness(t, migratedPool(t), nil, true)
	ctx, cancel := context.WithCancel(context.Background())
	hh.h.Deploy.Run(ctx)
	cancel()
	hh.h.Deploy.WaitStopped(5 * time.Second)

	for _, tc := range []struct {
		method, path, body string
	}{
		{"POST", "/deployments/api/applications/env:app/scale", `{"replicas":0}`},
		{"POST", "/deployments/api/applications/env:app/restart", ""},
		{"POST", "/deployments/api/applications/env:app/redeploy", ""},
		{"POST", "/deployments/api/applications/env:app/rollback", `{"version":"1.0.0","reason":"revert"}`},
		{"POST", "/deployments/api/applications/env:app/retire", `{}`},
		{"PUT", "/deployments/api/applications/env:app/home", `{"home":"nodes"}`},
		{"POST", "/deployments/api/resolver-drift/align", ""},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			rec := call(t, hh.mux, tc.method, tc.path, []byte(tc.body), nil)
			if rec.Code != http.StatusServiceUnavailable {
				t.Fatalf("%s %s = %d %s, want 503", tc.method, tc.path, rec.Code, rec.Body)
			}
			if msg := message(t, rec); !strings.Contains(msg, "restarting for its own update") {
				t.Fatalf("%s %s message = %q, want restarting message", tc.method, tc.path, msg)
			}
		})
	}
}
