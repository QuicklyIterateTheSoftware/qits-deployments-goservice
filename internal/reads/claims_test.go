package reads

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// Ported from PdDatabaseClaimApiTest, PdIdpClientClaimApiTest and
// PdApplicationDecommissionHistoryTest, plus fresh ListDeployments / deploymentToDTO tests.

func resource(t *testing.T, s *Service, p store.InsertResourceParams) {
	t.Helper()
	p.ID = ids.New().String()
	if p.Password == "" {
		p.Password = "pw-" + p.ID
	}
	if p.Server == "" {
		p.Server = "private"
	}
	p.CreatedAt = time.Now().UTC()
	if _, err := store.New(s.Pool).InsertResource(context.Background(), p); err != nil {
		t.Fatal(err)
	}
}

func TestDatabaseClaims(t *testing.T) {
	s := newReads(t)
	resource(t, s, store.InsertResourceParams{ApplicationName: "app-b", EnvironmentName: ptr("dev"), ResourceName: "db", ResourceType: "postgresql",
		DatabaseName: ptr("qits_dev_b"), RoleName: ptr("qits_dev_b"), Server: "private", Password: "secret-b"})
	resource(t, s, store.InsertResourceParams{ApplicationName: "app-a", ResourceName: "db", ResourceType: "postgresql",
		DatabaseName: ptr("qits_a"), RoleName: ptr("qits_a"), Password: "secret-a"})
	// Not databases: a monitor role (no database) and an idp client.
	resource(t, s, store.InsertResourceParams{ApplicationName: "app-a", EnvironmentName: ptr("dev"), ResourceName: "monitor", ResourceType: "postgresql"})
	resource(t, s, store.InsertResourceParams{ApplicationName: "app-a", EnvironmentName: ptr("dev"), ResourceName: "idp", ResourceType: "idp-client", ClientID: ptr("c1")})

	got, err := s.ListDatabaseClaims(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := []DatabaseClaimDTO{
		{Database: "qits_a", ApplicationName: "app-a", EnvironmentName: nil, ResourceName: "db", RoleName: ptr("qits_a"), Server: "private"},
		{Database: "qits_dev_b", ApplicationName: "app-b", EnvironmentName: ptr("dev"), ResourceName: "db", RoleName: ptr("qits_dev_b"), Server: "private"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("claims = %+v, want ordered by database, platform row with no environment", got)
	}
	raw, _ := json.Marshal(got)
	if bytes.Contains(raw, []byte("secret-")) || bytes.Contains(raw, []byte("password")) {
		t.Fatalf("no password ever reaches the wire: %s", raw)
	}
}

func TestIdpClientClaims(t *testing.T) {
	s := newReads(t)
	resource(t, s, store.InsertResourceParams{ApplicationName: "app-z", EnvironmentName: ptr("dev"), ResourceName: "idp", ResourceType: "idp-client",
		ClientID: ptr("dev-app-z"), Password: "client-secret-z"})
	resource(t, s, store.InsertResourceParams{ApplicationName: "app-p", ResourceName: "idp", ResourceType: "idp-client",
		ClientID: ptr("app-p"), Password: "client-secret-p"})
	resource(t, s, store.InsertResourceParams{ApplicationName: "app-n", ResourceName: "idp2", ResourceType: "idp-client", Password: "client-secret-n"})
	resource(t, s, store.InsertResourceParams{ApplicationName: "app-z", EnvironmentName: ptr("dev"), ResourceName: "db", ResourceType: "postgresql", DatabaseName: ptr("qits_z")})

	got, err := s.ListIdpClientClaims(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("only idp clients are listed: %+v", got)
	}
	byApp := map[string]IdpClientClaimDTO{}
	for _, c := range got {
		byApp[c.ApplicationName] = c
		if c.CreatedAt.Location() != time.UTC {
			t.Fatalf("createdAt is UTC: %v", c.CreatedAt)
		}
	}
	if c := byApp["app-z"]; c.ClientID != "dev-app-z" || c.EnvironmentName == nil || *c.EnvironmentName != "dev" {
		t.Fatalf("tiered row = %+v", c)
	}
	if c := byApp["app-p"]; c.ClientID != "app-p" || c.EnvironmentName != nil {
		t.Fatalf("platform row = %+v", c)
	}
	if c := byApp["app-n"]; c.ClientID != "" {
		t.Fatalf("a row with no client id yet reads empty: %+v", c)
	}
	if got[0].ClientID != "app-p" || got[1].ClientID != "dev-app-z" {
		t.Fatalf("ordered by client id: %+v", got)
	}
	raw, _ := json.Marshal(got)
	if bytes.Contains(raw, []byte("client-secret")) {
		t.Fatalf("no secret ever reaches the wire: %s", raw)
	}
}

func decommission(t *testing.T, s *Service, app string, envID *string, at time.Time, outcome string, removed []byte, failure *string, repos []byte) {
	t.Helper()
	if repos == nil {
		repos = []byte(`[]`)
	}
	if err := store.New(s.Pool).InsertDecommission(context.Background(), store.InsertDecommissionParams{
		ID: ids.New().String(), ApplicationName: app, EnvironmentID: envID, Actor: ptr("operator"), DecommissionedAt: at,
		Repositories: repos, PurgeOutcome: outcome, Removed: removed, FailureDetail: failure,
	}); err != nil {
		t.Fatal(err)
	}
}

func TestAFailedPurgeAndItsRetryReadBackAsTwoRunsOldestFirst(t *testing.T) {
	s := newReads(t)
	tier := "tier-1"
	t0 := time.Now().UTC().Add(-time.Hour)
	// Inserted newest first: the ordering comes from decommissioned_at.
	decommission(t, s, "history-a", &tier, t0.Add(time.Minute), "PURGED",
		[]byte(`[{"type":"oci","repository":"oci","name":"qits/history-a","versions":["2026.1.0","2026.2.0"]}]`), nil, []byte(`["history-a"]`))
	decommission(t, s, "history-a", &tier, t0, "FAILED", nil, ptr("qits-artifacts answered 500 to POST https://registry/x"), nil)

	got, err := s.ListDecommissions(context.Background(), tier+":history-a")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].PurgeOutcome != "FAILED" || got[1].PurgeOutcome != "PURGED" {
		t.Fatalf("got %+v", got)
	}
	for _, d := range got {
		if d.ApplicationName != "history-a" || *d.EnvironmentID != tier || *d.Actor != "operator" || d.ID == "" || d.DecommissionedAt.Location() != time.UTC {
			t.Fatalf("row = %+v", d)
		}
	}
	if !strings.Contains(*got[0].FailureDetail, "answered 500") || got[0].Removed != nil || len(got[0].Repositories) != 0 || got[0].Repositories == nil {
		t.Fatalf("FAILED: a reason and no list (null, not empty): %+v", got[0])
	}
	raw, _ := json.Marshal(got[0])
	if !bytes.Contains(raw, []byte(`"removed":null`)) {
		t.Fatalf("removed is present and null on the wire: %s", raw)
	}
	want := []RemovedArtifactDTO{{Type: "oci", Repository: "oci", Name: "qits/history-a", Versions: []string{"2026.1.0", "2026.2.0"}}}
	if got[1].FailureDetail != nil || !reflect.DeepEqual(got[1].Removed, want) || !reflect.DeepEqual(got[1].Repositories, []string{"history-a"}) {
		t.Fatalf("PURGED: what went and no reason: %+v", got[1])
	}
}

func TestAPurgeThatFoundNothingIsAnEmptyListNotANull(t *testing.T) {
	s := newReads(t)
	tier := "tier-1"
	decommission(t, s, "history-empty", &tier, time.Now().UTC(), "PURGED", []byte(`[]`), nil, []byte(`null`))
	got, err := s.ListDecommissions(context.Background(), tier+":history-empty")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Removed == nil || len(got[0].Removed) != 0 {
		t.Fatalf("removed = %#v, want []", got)
	}
	if got[0].Repositories == nil {
		t.Fatal("a JSON null repository list reads back as []")
	}
}

func TestARunOfTheSameNameOnAnotherTierIsNotListed(t *testing.T) {
	s := newReads(t)
	tier, other := "tier-1", "tier-2"
	now := time.Now().UTC()
	decommission(t, s, "history-tiers", &other, now, "PURGED", []byte(`[]`), nil, nil)
	decommission(t, s, "history-tiers", &tier, now, "PURGED", []byte(`[]`), nil, nil)
	decommission(t, s, "history-tiers", &tier, now.Add(time.Second), "PURGED", []byte(`[]`), nil, nil)
	got, err := s.ListDecommissions(context.Background(), tier+":history-tiers")
	if err != nil || len(got) != 2 {
		t.Fatalf("tier = %+v %v", got, err)
	}
	got, err = s.ListDecommissions(context.Background(), other+":history-tiers")
	if err != nil || len(got) != 1 || *got[0].EnvironmentID != other {
		t.Fatalf("other = %+v %v", got, err)
	}
}

func TestAnIdWithNoRunsIsAnEmptyListAndAMalformedIdIsA400(t *testing.T) {
	s := newReads(t)
	got, err := s.ListDecommissions(context.Background(), "tier-1:history-never-deployed")
	if err != nil || got == nil || len(got) != 0 {
		t.Fatalf("got %#v %v, want []", got, err)
	}
	_, err = s.ListDecommissions(context.Background(), "history-not-an-id")
	wantStatus(t, err, http.StatusBadRequest)
	if !strings.Contains(err.Error(), "is not an application id") {
		t.Fatalf("message = %q", err)
	}
	_, err = s.ListDecommissions(context.Background(), "tier-1:Not_A_Name")
	wantStatus(t, err, http.StatusBadRequest)
	if !strings.Contains(err.Error(), "application name") {
		t.Fatalf("message = %q", err)
	}
}

func TestListDeployments(t *testing.T) {
	s := newReads(t)
	e := env(t, s, "deps-env")
	other := env(t, s, "deps-other")
	finished := time.Now().Add(-time.Minute)
	first := deploy(t, s, dep{app: "svc", status: "DECOMMISSIONED", envID: &e, version: ptr("2026.1.0"), sha: ptr(shaA),
		container: ptr("deps-env-svc"), detail: ptr("replaced"), finished: &finished, retired: ptr("OLD_A,OLD_B")})
	second := deploy(t, s, dep{app: "svc", status: "ACTIVE", envID: &e, version: ptr("2026.2.0"), retired: ptr("  ")})
	deploy(t, s, dep{app: "svc", status: "ACTIVE", envID: &other})

	got, err := s.ListDeployments(context.Background(), " "+e+" ")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].ID != second || got[1].ID != first {
		t.Fatalf("newest first, only this tier: %+v", got)
	}
	d := got[1]
	if d.ApplicationID != e+":svc" || d.ApplicationName != "svc" || *d.Version != "2026.1.0" || *d.CommitSha != shaA ||
		d.Status != "DECOMMISSIONED" || *d.ContainerName != "deps-env-svc" || *d.Detail != "replaced" ||
		d.FinishedAt == nil || d.FinishedAt.Location() != time.UTC || d.CreatedAt.Location() != time.UTC ||
		!reflect.DeepEqual(d.RetiredSettings, []string{"OLD_A", "OLD_B"}) {
		t.Fatalf("dto = %+v", d)
	}
	if got[0].FinishedAt != nil || got[0].RetiredSettings != nil {
		t.Fatalf("unfinished, blank retired settings read null: %+v", got[0])
	}
}

func TestListDeploymentsRefusals(t *testing.T) {
	s := newReads(t)
	_, err := s.ListDeployments(context.Background(), " ")
	wantStatus(t, err, http.StatusBadRequest)
	_, err = s.ListDeployments(context.Background(), "nope")
	wantStatus(t, err, http.StatusNotFound)
	e := env(t, s, "deps-empty")
	got, err := s.ListDeployments(context.Background(), e)
	if err != nil || got == nil || len(got) != 0 {
		t.Fatalf("got %#v %v, want []", got, err)
	}
}

func TestDeploymentToDTOWithoutAnEnvironment(t *testing.T) {
	d := deploymentToDTO(store.PdDeployment{ID: "x", ApplicationName: "svc", Status: "ACTIVE"})
	if d.ApplicationID != ":svc" || d.RetiredSettings != nil || d.FinishedAt != nil {
		t.Fatalf("dto = %+v", d)
	}
}

func TestReadDatabaseErrorsSurface(t *testing.T) {
	ctx := context.Background()
	s := closedReads(t)
	_, err := s.ListDeployments(ctx, "x")
	wantPlainError(t, err)
	_, err = s.ListDecommissions(ctx, "tier:app")
	wantPlainError(t, err)
	_, err = s.ListDatabaseClaims(ctx)
	wantPlainError(t, err)
	_, err = s.ListIdpClientClaims(ctx)
	wantPlainError(t, err)
	_, err = s.ListPins(ctx)
	wantPlainError(t, err)

	live := newReads(t)
	e := env(t, live, "deps-hidden")
	hideTable(t, live, "pd_deployment")
	_, err = live.ListDeployments(ctx, e)
	wantPlainError(t, err)
}
