package topology

import (
	"context"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

func TestApplicationsExposeEffectiveRollbackFloor(t *testing.T) {
	s, _, _ := newService(t)
	ctx, q := context.Background(), store.New(s.Pool)
	if _, err := s.Pool.Exec(ctx, "TRUNCATE pd_deployment, pd_deployment_request, pd_decommission, pd_auto_resolve, pd_owed_release, pd_project"); err != nil {
		t.Fatal(err)
	}
	dev := mustCreate(t, s, CreateEnvironmentRequest{Name: "floor-dev"})
	t0 := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)

	seed := func(app, status, ver, container, floor, reason string, at time.Time) {
		var cPtr, fPtr, rPtr *string
		if container != "" {
			cPtr = &container
		}
		if floor != "" {
			fPtr = &floor
		}
		if reason != "" {
			rPtr = &reason
		}
		if _, err := q.InsertDeployment(ctx, store.InsertDeploymentParams{
			ID: ids.New().String(), ApplicationName: app, EnvironmentID: &dev.ID,
			Status: status, ContainerName: cPtr, Version: &ver, CreatedAt: at,
			RollbackFloor: fPtr, RollbackFloorReason: rPtr,
		}); err != nil {
			t.Fatal(err)
		}
	}

	// 1. floor-calver: unpadded calver 2026.1228.124203 > 2026.1228.52710, even after rollback to 52710.
	seed("floor-calver", "DECOMMISSIONED", "2026.1228.124203", "floor-dev-calver", "2026.1228.52710", "phone migration", t0)
	seed("floor-calver", "ACTIVE", "2026.1228.52710", "floor-dev-calver", "", "", t0.Add(time.Minute))
	// FAILED higher version must be ignored.
	seed("floor-calver", "FAILED", "2026.1228.200000", "", "2026.1228.200000", "failed", t0.Add(2*time.Minute))
	// Never-ran DECOMMISSIONED higher version must be ignored.
	seed("floor-calver", "DECOMMISSIONED", "2026.1228.210000", "", "2026.1228.210000", "skipped", t0.Add(3*time.Minute))

	// 2. floor-cleared: newer served version without floor clears older floor.
	seed("floor-cleared", "DECOMMISSIONED", "1.0.0", "floor-dev-cleared", "1.0.0", "old floor", t0)
	seed("floor-cleared", "ACTIVE", "2.0.0", "floor-dev-cleared", "", "", t0.Add(time.Minute))

	// 3. floor-decomm: decommission resets earlier floor.
	seed("floor-decomm", "DECOMMISSIONED", "5.0.0", "floor-dev-decomm", "5.0.0", "before retire", t0)
	if err := q.InsertDecommission(ctx, store.InsertDecommissionParams{
		ID: ids.New().String(), ApplicationName: "floor-decomm", EnvironmentID: &dev.ID,
		DecommissionedAt: t0.Add(10 * time.Minute), Repositories: []byte(`[]`), PurgeOutcome: "PURGED",
	}); err != nil {
		t.Fatal(err)
	}
	seed("floor-decomm", "ACTIVE", "1.0.0", "floor-dev-decomm", "", "", t0.Add(20*time.Minute))

	// 4. floor-scaled: SCALED_TO_ZERO still counts as served; tie-break on highest seq for same version.
	seed("floor-scaled", "SCALED_TO_ZERO", "2.0.0", "floor-dev-scaled", "1.5.0", "first deploy", t0)
	seed("floor-scaled", "SCALED_TO_ZERO", "2.0.0", "floor-dev-scaled", "1.8.0", "redeploy higher seq", t0.Add(time.Minute))

	for _, app := range []string{"floor-calver", "floor-cleared", "floor-decomm", "floor-scaled"} {
		if _, _, err := s.UpsertService(ctx, app, UpsertServiceRequest{EnvironmentIds: []string{dev.ID}}); err != nil {
			t.Fatal(err)
		}
	}

	want := map[string][2]string{
		"floor-calver":  {"2026.1228.52710", "phone migration"},
		"floor-cleared": {"", ""},
		"floor-decomm":  {"", ""},
		"floor-scaled":  {"1.8.0", "redeploy higher seq"},
	}
	check := func(t *testing.T, label string, apps []ApplicationDTO) {
		t.Helper()
		seen := 0
		for _, a := range apps {
			w, ok := want[a.Name]
			if !ok {
				continue
			}
			seen++
			var gotFloor, gotReason string
			if a.RollbackFloor != nil {
				gotFloor = *a.RollbackFloor
			}
			if a.RollbackFloorReason != nil {
				gotReason = *a.RollbackFloorReason
			}
			if gotFloor != w[0] || gotReason != w[1] {
				t.Errorf("%s %s: got (%q, %q), want (%q, %q)", label, a.Name, gotFloor, gotReason, w[0], w[1])
			}
		}
		if seen != len(want) {
			t.Errorf("%s: saw %d of %d apps", label, seen, len(want))
		}
	}

	all, err := s.AllApplications(ctx)
	if err != nil {
		t.Fatal(err)
	}
	check(t, "AllApplications", all)

	env, err := s.GetEnvironment(ctx, dev.ID)
	if err != nil {
		t.Fatal(err)
	}
	check(t, "GetEnvironment", env.Applications)
}
