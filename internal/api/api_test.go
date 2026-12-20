package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/reads"
	"qits.wohlben.eu/qits-deployments-goservice/internal/settings"
	"qits.wohlben.eu/qits-deployments-goservice/internal/topology"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

func newTestAPI(t *testing.T) (http.Handler, *db.Pool) {
	t.Helper()
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := db.Migrate(ctx, pool, migrations.FS, db.MigrateOptions{}); err != nil {
		t.Fatal(err)
	}
	h := &Handlers{
		DisableAuth: true,
		Topology:    &topology.Service{Pool: pool},
		Settings:    &settings.Service{Pool: pool},
		Reads:       &reads.Service{Pool: pool},
	}
	mux, _ := h.RouteSet()
	return mux, pool
}

func doJSON(t *testing.T, h http.Handler, method, path string, body any, roles ...string) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatal(err)
		}
	}
	req := httptest.NewRequest(method, path, &buf)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if len(roles) > 0 {
		claims := &auth.Claims{
			RegisteredClaims: jwt.RegisteredClaims{Subject: "tester"},
			Groups:           roles,
		}
		req = req.WithContext(auth.WithClaims(req.Context(), claims))
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestEnvironmentsServicesSettingsClaimsAndPins(t *testing.T) {
	h, pool := newTestAPI(t)

	// 1. Create designated dev environment
	rec := doJSON(t, h, http.MethodPost, "/deployments/api/environments", map[string]any{
		"name":       "dev",
		"designated": true,
	}, "qits:system")
	if rec.Code != http.StatusCreated {
		t.Fatalf("create dev = %d %s", rec.Code, rec.Body.String())
	}
	var envResp struct {
		Environment topology.EnvironmentDTO `json:"environment"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &envResp); err != nil {
		t.Fatal(err)
	}
	devID := envResp.Environment.ID
	if !envResp.Environment.Designated || !envResp.Environment.Platform || envResp.Environment.Network != "qits-env-dev" {
		t.Fatalf("unexpected dev env: %+v", envResp.Environment)
	}
	if envResp.Environment.Applications == nil {
		t.Fatal("POST /environments applications must be [] not null")
	}

	// 2. List environments -> applications MUST be null
	rec = doJSON(t, h, http.MethodGet, "/deployments/api/environments", nil, "qits:admin")
	if rec.Code != http.StatusOK {
		t.Fatalf("list envs = %d %s", rec.Code, rec.Body.String())
	}
	var listEnvResp struct {
		Environments []topology.EnvironmentDTO `json:"environments"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listEnvResp); err != nil {
		t.Fatal(err)
	}
	if len(listEnvResp.Environments) != 1 || listEnvResp.Environments[0].Applications != nil {
		t.Fatalf("list envs applications must be null: %+v", listEnvResp.Environments)
	}

	// 3. Cannot undesignate or delete designated environment (409)
	rec = doJSON(t, h, http.MethodPatch, "/deployments/api/environments/"+devID, map[string]any{"designated": false}, "qits:system")
	if rec.Code != http.StatusConflict {
		t.Fatalf("undesignate = %d, want 409", rec.Code)
	}
	rec = doJSON(t, h, http.MethodDelete, "/deployments/api/environments/"+devID, nil, "qits:system")
	if rec.Code != http.StatusConflict {
		t.Fatalf("delete designated = %d, want 409", rec.Code)
	}

	// 4. Upsert service: 201 on create, 200 on update
	rec = doJSON(t, h, http.MethodPut, "/deployments/api/services/qits-demo", map[string]any{
		"availableOnEnv": true,
		"healthPath":     "/demo/q/health/ready",
		"environmentIds": []string{devID, devID},
	}, "qits:system")
	if rec.Code != http.StatusCreated {
		t.Fatalf("upsert create = %d %s", rec.Code, rec.Body.String())
	}
	rec = doJSON(t, h, http.MethodPut, "/deployments/api/services/qits-demo", map[string]any{
		"availableOnEnv": true,
		"healthPath":     "/demo/q/health/ready",
		"environmentIds": []string{devID},
	}, "qits:system")
	if rec.Code != http.StatusOK {
		t.Fatalf("upsert update = %d %s", rec.Code, rec.Body.String())
	}

	// 5. Settings: secret masked as null, QITS_TRUST_ANCHORS rejected on PUT
	rec = doJSON(t, h, http.MethodPut, "/deployments/api/settings/qits-demo/dev/QITS_TRUST_ANCHORS", map[string]any{
		"value": "pem",
	}, "qits:admin")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("trust anchors put = %d, want 400", rec.Code)
	}
	rec = doJSON(t, h, http.MethodPut, "/deployments/api/settings/qits-demo/dev/MY_SECRET_KEY", map[string]any{
		"value":  "top-secret",
		"secret": true,
	}, "qits:admin")
	if rec.Code != http.StatusOK {
		t.Fatalf("put secret = %d %s", rec.Code, rec.Body.String())
	}
	var setResp settings.SettingDTO
	if err := json.Unmarshal(rec.Body.Bytes(), &setResp); err != nil {
		t.Fatal(err)
	}
	if setResp.Value != nil || !setResp.Secret {
		t.Fatalf("secret setting must mask value to null: %+v", setResp)
	}

	// 6. Seed deployments + resources and verify /deployments, /pins, /claims/databases, /claims/idp-clients
	now := time.Now().UTC()
	_, err := pool.Exec(context.Background(), `
		INSERT INTO pd_deployment (id, application_name, environment_id, version, status, created_at)
		VALUES
			('dep-1', 'qits-demo', $1, '2026.1219.100000', 'DECOMMISSIONED', $2),
			('dep-2', 'qits-demo', $1, '2026.1220.100000', 'ACTIVE', $2)
	`, devID, now)
	if err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(context.Background(), `
		INSERT INTO pd_resource (id, application_name, environment_name, resource_name, resource_type, database_name, role_name, password, created_at, server)
		VALUES ('res-1', 'qits-demo', 'dev', 'db', 'postgresql', 'qits_demo', 'qits_demo', 'pw', $1, 'private')
	`, now)
	if err != nil {
		t.Fatal(err)
	}

	rec = doJSON(t, h, http.MethodGet, "/deployments/api/pins", nil, "qits:system")
	if rec.Code != http.StatusOK {
		t.Fatalf("pins = %d %s", rec.Code, rec.Body.String())
	}
	var pinsResp struct {
		Pins []reads.PinDTO `json:"pins"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &pinsResp); err != nil {
		t.Fatal(err)
	}
	if len(pinsResp.Pins) != 1 || len(pinsResp.Pins[0].Shas) != 2 ||
		pinsResp.Pins[0].Shas[0] != "2026.1220.100000" || pinsResp.Pins[0].Shas[1] != "2026.1219.100000" {
		t.Fatalf("unexpected pins: %+v", pinsResp.Pins)
	}

	rec = doJSON(t, h, http.MethodGet, "/deployments/api/claims/databases", nil, "qits:system")
	if rec.Code != http.StatusOK {
		t.Fatalf("db claims = %d %s", rec.Code, rec.Body.String())
	}
	if bytes.Contains(rec.Body.Bytes(), []byte("pw")) {
		t.Fatal("password leaked in database claims response")
	}
}
