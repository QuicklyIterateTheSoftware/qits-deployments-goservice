package api

import (
	"context"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/topology"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

type places struct {
	hh        *harness
	dev, live string
}

// newPlaces has the environments dev and live. "both" is in each, "retired" is what a retirement
// leaves in dev, "purged" has only a decommission run there, and "listed" is only in the catalogue.
func newPlaces(t *testing.T, validator *auth.Validator) places {
	t.Helper()
	p := places{hh: newHarness(t, migratedPool(t), validator, validator == nil)}
	ctx, q, now := context.Background(), store.New(p.hh.pool), time.Now().UTC()
	environment := func(name string) string {
		env, err := p.hh.h.Topology.CreateEnvironment(ctx, topology.CreateEnvironmentRequest{Name: name})
		if err != nil {
			t.Fatal(err)
		}
		return env.ID
	}
	p.dev, p.live = environment("dev"), environment("live")
	deployed := func(env, app, status string) {
		version := "2026.1.1"
		if _, err := q.InsertDeployment(ctx, store.InsertDeploymentParams{
			ID: ids.New().String(), ApplicationName: app, EnvironmentID: &env, Status: status,
			CreatedAt: now, FinishedAt: &now, Version: &version,
		}); err != nil {
			t.Fatal(err)
		}
	}
	deployed(p.dev, "both", "FAILED")
	deployed(p.live, "both", "ACTIVE")
	deployed(p.dev, "retired", "DECOMMISSIONED")
	if err := q.InsertDecommission(ctx, store.InsertDecommissionParams{
		ID: ids.New().String(), ApplicationName: "purged", EnvironmentID: &p.dev, DecommissionedAt: now,
		Repositories: []byte(`["purged"]`), PurgeOutcome: "PURGED", Removed: []byte(`[]`),
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := p.hh.h.Topology.UpsertService(ctx, "listed", topology.UpsertServiceRequest{EnvironmentIDs: []string{p.dev}}); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestAnApplicationIsNamedByItsNameAndItsEnvironment(t *testing.T) {
	p := newPlaces(t, nil)
	stranger := ids.New().String()
	for _, c := range []struct {
		ref, environment, want string
		status                 int
		says                   []string
	}{
		{ref: "both", environment: "dev", want: p.dev + ":both"},
		{ref: "both", environment: "live", want: p.live + ":both"},
		{ref: "both", environment: p.live, want: p.live + ":both"},
		{ref: "retired", environment: "dev", want: p.dev + ":retired"},
		{ref: "purged", environment: "dev", want: p.dev + ":purged"},
		{ref: "listed", environment: "dev", want: p.dev + ":listed"},
		{ref: p.dev + ":both", want: p.dev + ":both"},
		{ref: "platform:both", want: "platform:both"},
		{ref: stranger + ":both", want: stranger + ":both"},

		{ref: "both", status: 400, says: []string{"both", "dev, live"}},
		{ref: "retired", status: 400, says: []string{"it is in dev"}},
		{ref: "nobody", status: 400, says: []string{"nobody", "in no environment"}},
		{ref: "nobody", environment: "dev", status: 404, says: []string{"nobody", "dev"}},
		{ref: "retired", environment: "live", status: 404, says: []string{"retired", "live", "it is in dev"}},
		{ref: "both", environment: "nowhere", status: 404, says: []string{"nowhere"}},
		{ref: "both", environment: stranger, status: 404, says: []string{stranger}},
		{ref: "both", environment: "de%", status: 404, says: []string{"de%"}},
		{ref: "bot_", environment: "dev", status: 400},
		{ref: "both-", environment: "dev", status: 400},
		{ref: p.dev + ":both", environment: "live", status: 400, says: []string{"leave environment out"}},
		{ref: p.dev + ":both", environment: "dev", status: 400},
	} {
		req, err := http.NewRequest("GET", "/?"+url.Values{"environment": {c.environment}}.Encode(), nil)
		if err != nil {
			t.Fatal(err)
		}
		req.SetPathValue("applicationId", c.ref)
		got, err := p.hh.h.applicationID(req)
		if c.status == 0 {
			if err != nil || got != c.want {
				t.Errorf("%s in %q: %q, %v", c.ref, c.environment, got, err)
			}
			continue
		}
		wantHTTP(t, err, c.status)
		for _, text := range c.says {
			if !strings.Contains(err.Error(), text) {
				t.Errorf("%s in %q: %q does not say %q", c.ref, c.environment, err, text)
			}
		}
	}

	req, _ := http.NewRequest("GET", "/?environment=dev&environment=live", nil)
	req.SetPathValue("applicationId", "both")
	_, err := p.hh.h.applicationID(req)
	wantHTTP(t, err, 400)
}

// An environment may be named like the id of another one. The id wins, in both places.
func TestANameNeverStandsForAnId(t *testing.T) {
	p := newPlaces(t, nil)
	ctx := context.Background()
	impostor, err := p.hh.h.Topology.CreateEnvironment(ctx, topology.CreateEnvironmentRequest{Name: p.live})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := p.hh.h.Topology.UpsertService(ctx, "both", topology.UpsertServiceRequest{EnvironmentIDs: []string{impostor.ID, p.live, p.dev}}); err != nil {
		t.Fatal(err)
	}
	if got, err := p.hh.h.environmentID(ctx, p.live); err != nil || got != p.live {
		t.Errorf("environment: %q, %v", got, err)
	}
	req, _ := http.NewRequest("GET", "/?environment="+p.live, nil)
	req.SetPathValue("applicationId", "both")
	if got, err := p.hh.h.applicationID(req); err != nil || got != p.live+":both" {
		t.Errorf("application: %q, %v", got, err)
	}
}

func TestEveryRouteTakesNames(t *testing.T) {
	p := newPlaces(t, nil)
	const base = "/deployments/api/"
	for _, c := range []struct {
		method, path, body string
		status             int
		says               string
	}{
		{"GET", "environments/dev", "", 200, p.dev},
		{"GET", "environments/" + p.dev, "", 200, `"name":"dev"`},
		{"GET", "environments/nowhere", "", 404, "nowhere"},
		{"GET", "environments/NO_WAY", "", 404, "NO_WAY"},
		{"GET", "environments/dev/links", "", 200, "listed"},
		{"GET", "services", "", 200, `"environmentNames":["dev"]`},
		{"GET", "deployments?environmentId=dev", "", 200, `"environmentName":"dev"`},
		{"GET", "deployments?environmentId=nowhere", "", 404, "nowhere"},
		{"GET", "deployment-requests?environmentId=dev", "", 200, `"deploymentRequests":[]`},
		{"GET", "deployment-requests?environmentId=nowhere", "", 404, "nowhere"},
		{"GET", "applications/purged/decommissions?environment=dev", "", 200, `"environmentName":"dev"`},
		{"GET", "applications/nobody/decommissions?environment=dev", "", 404, "nobody"},
		{"POST", "applications/both/redeploy?environment=dev", "", 409, "no ACTIVE deployment"},
		{"POST", "applications/both/start?environment=dev", "", 409, "no ACTIVE deployment"},
		{"POST", "applications/both/rollback?environment=dev", `{"version":"1","reason":"r"}`, 409, "no ACTIVE deployment"},
		{"POST", "applications/both/restart?environment=dev", "", 409, "never reached"},
		{"POST", "applications/both/scale?environment=dev", `{"replicas":1}`, 409, "never reached"},
		{"POST", "applications/both/retire", "", 400, "dev, live"},
		{"POST", "applications/both/retire?environment=nowhere", "", 404, "nowhere"},
		{"POST", "applications/both/decommission", "", 400, "dev, live"},
		// Only the place that is named is touched: in live the application is deployed.
		{"POST", "applications/both/decommission?environment=live", "", 409, "still deployed"},
		{"POST", "applications/both/decommission?environment=dev", "", 200, `"environmentName":"dev"`},
		{"POST", "applications/retired/decommission?environment=dev", "", 200, `"previousStatus":"DECOMMISSIONED"`},
		// A name nobody has purges nothing, although the body names a repository.
		{"POST", "applications/both/decommission?environment=dev", `{"repositories":[]}`, 400, "repositories is empty"},
		{"POST", "applications/nobody/decommission?environment=dev", `{"repositories":["both"]}`, 404, "nobody"},
		{"POST", "applications/dev:nobody/decommission", `{"repositories":["both"]}`, 404, "No such environment: dev"},
		{"PATCH", "environments/live", `{"name":"prod"}`, 409, "is in use"},
		{"PATCH", "environments/dev", `{"name":"prod"}`, 200, p.dev},
		{"DELETE", "environments/dev", "", 404, "dev"},
		{"DELETE", "environments/prod", "", 204, ""},
	} {
		var body []byte
		if c.body != "" {
			body = []byte(c.body)
		}
		rec := call(t, p.hh.mux, c.method, base+c.path, body, nil)
		if rec.Code != c.status || !strings.Contains(rec.Body.String(), c.says) {
			t.Errorf("%s %s: %d %s", c.method, c.path, rec.Code, rec.Body)
		}
	}
	runs, err := store.New(p.hh.pool).ListDecommissionsByAppAndEnv(context.Background(), store.ListDecommissionsByAppAndEnvParams{ApplicationName: "nobody", EnvironmentID: &p.dev})
	if err != nil || len(runs) != 0 {
		t.Errorf("runs of nobody: %v, %v", runs, err)
	}
}

// The roles are those of the operation, for a name as for an id, and nobody without them learns
// which names exist.
func TestANameGivesNoRight(t *testing.T) {
	idp := newFakeIdp(t)
	p := newPlaces(t, idp.validator())
	agent := bearer(idp.mint(t, "agent", auth.Audience, "qits:agent"))
	for _, ref := range []string{p.dev + ":retired", "retired", "nobody"} {
		for _, action := range []string{"retire", "decommission", "redeploy", "rollback"} {
			path := "/deployments/api/applications/" + ref + "/" + action
			if !strings.Contains(ref, ":") {
				path += "?environment=dev"
			}
			if rec := call(t, p.hh.mux, "POST", path, nil, agent); rec.Code != http.StatusForbidden {
				t.Errorf("%s: %d %s", path, rec.Code, rec.Body)
			}
			if rec := call(t, p.hh.mux, "POST", path, nil, nil); rec.Code != http.StatusUnauthorized {
				t.Errorf("%s without a token: %d %s", path, rec.Code, rec.Body)
			}
		}
	}
	if rec := call(t, p.hh.mux, "GET", "/deployments/api/applications/retired/decommissions?environment=dev", nil, agent); rec.Code != 200 {
		t.Errorf("an agent may read: %d %s", rec.Code, rec.Body)
	}
}

func TestNamesWithoutADatabase(t *testing.T) {
	hh := newHarness(t, closedPool(t), nil, true)
	for _, path := range []string{"POST applications/both/retire?environment=dev", "DELETE environments/dev"} {
		method, rest, _ := strings.Cut(path, " ")
		if rec := call(t, hh.mux, method, "/deployments/api/"+rest, nil, nil); rec.Code < 500 {
			t.Errorf("%s: %d %s", path, rec.Code, rec.Body)
		}
	}
}

func TestGrantsAndPreviewParameters(t *testing.T) {
	p := newPlaces(t, nil)
	for _, c := range []struct {
		path   string
		status int
		says   string
	}{
		{"egress-grants?application=both", 200, `"routes":[],"refused":[],"refusedText":null`},
		{"egress-grants?application=both&principal=application:both", 400, "both"},
		{"settings/preview/both/dev?includeExtras=true", 200, `"text":"`},
		{"settings/preview/both/dev?includeExtras=maybe", 400, "maybe"},
	} {
		rec := call(t, p.hh.mux, "GET", "/deployments/api/"+c.path, nil, nil)
		if rec.Code != c.status || !strings.Contains(rec.Body.String(), c.says) {
			t.Errorf("%s: %d %s", c.path, rec.Code, rec.Body)
		}
	}
}
