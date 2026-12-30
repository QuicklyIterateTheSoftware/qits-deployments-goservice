package api

import (
	"encoding/json"
	"net/http"
	"slices"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm/swarmtest"
)

func TestListServiceHomesExposesStorageAndUnmovedVolumes(t *testing.T) {
	pool := migratedPool(t)
	s := newHarness(t, pool, nil, true)
	s.h.Deploy.Driver = s.h.Driver

	s.docker.Put("dev-legacy", &swarmtest.Service{
		Image: "x/legacy:1", DeploymentID: "dep-1", Tasks: "Running 1 hour ago",
		Mounts: []string{"legacy-data|/data"},
		Labels: map[string]string{domain.LabelApplication: "env-1:legacy", domain.LabelAppName: "legacy"},
	})
	s.docker.Put("dev-modern", &swarmtest.Service{
		Image: "x/modern:1", DeploymentID: "dep-2", Tasks: "Running 1 hour ago",
		Mounts: []string{"/srv/qits/modern/data|/data"},
		Labels: map[string]string{domain.LabelApplication: "env-1:modern", domain.LabelAppName: "modern"},
	})

	rec := doJSON(t, s.mux, http.MethodGet, "/deployments/api/service-homes", nil, "qits:admin")
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var list apigen.ServiceHomeList
	if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	byName := map[string]apigen.ServiceHome{}
	for _, item := range list.Services {
		byName[item.Service] = item
	}
	if got := byName["dev-legacy"]; got.Storage != apigen.ServiceStorageDockerVolume || !slices.Equal(got.UnmovedVolumes, []string{"legacy-data"}) {
		t.Fatalf("dev-legacy=%+v", got)
	}
	if got := byName["dev-modern"]; got.Storage != apigen.ServiceStorageDirectory || len(got.UnmovedVolumes) != 0 {
		t.Fatalf("dev-modern=%+v", got)
	}
}

func TestRedeployRejectsInvalidCutoverStorageQueryParam(t *testing.T) {
	pool := migratedPool(t)
	s := newHarness(t, pool, nil, true)
	rec := doJSON(t, s.mux, http.MethodPost, "/deployments/api/applications/env-1:app/redeploy?cutoverStorage=maybe", nil, "qits:admin")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s, want 400", rec.Code, rec.Body.String())
	}
}
