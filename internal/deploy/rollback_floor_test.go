package deploy

import (
	"net/http"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

func TestRollbackFloorRecordingAndEnforcement(t *testing.T) {
	t.Run("normal release records floor on main and independently on variant", func(t *testing.T) {
		h := newHarness(t)
		h.spec("2026.1228.124203",
			"routes: /app\nvariants: private\nrollback_floor: 2026.1228.52710\nrollback_floor_reason: main db migration\n")
		h.git.file("2026.1228.124203", ".config/qits/deployments.private.yml",
			"application: qits-x-private\nexposure: private\n", "sha-v")
		h.announce(rel{app: "qits-x", version: "2026.1228.124203"})

		mainRows := h.deployments("qits-x")
		if len(mainRows) != 1 || mainRows[0].Status != "ACTIVE" {
			t.Fatalf("main rows: %+v", mainRows)
		}
		if deref(mainRows[0].RollbackFloor) != "2026.1228.52710" || deref(mainRows[0].RollbackFloorReason) != "main db migration" {
			t.Fatalf("main floor = (%q, %q)", deref(mainRows[0].RollbackFloor), deref(mainRows[0].RollbackFloorReason))
		}

		varRows := h.deployments("qits-x-private")
		if len(varRows) != 1 || varRows[0].Status != "ACTIVE" {
			t.Fatalf("variant rows: %+v", varRows)
		}
		if varRows[0].RollbackFloor != nil || varRows[0].RollbackFloorReason != nil {
			t.Fatalf("variant must not inherit main floor, got (%q, %q)", deref(varRows[0].RollbackFloor), deref(varRows[0].RollbackFloorReason))
		}
	})

	t.Run("manual approval and redeploy record rollback floor", func(t *testing.T) {
		h := newHarness(t)
		h.spec("2026.1228.124203",
			"routes: /app\nrollback_floor: 2026.1228.100000\nrollback_floor_reason: approved floor\n")
		h.announce(rel{app: "qits-x", version: "2026.1228.124203", hold: true})
		reqs := h.requests("qits-x")
		if len(reqs) != 1 {
			t.Fatalf("expected 1 held request, got %d", len(reqs))
		}
		if _, err := h.e.ApproveRequest(h.ctx, reqs[0].ID, "alice"); err != nil {
			t.Fatal(err)
		}
		h.drain()
		rows := h.deployments("qits-x")
		if len(rows) != 1 || rows[0].Status != "ACTIVE" {
			t.Fatalf("approved rows: %+v", rows)
		}
		if deref(rows[0].RollbackFloor) != "2026.1228.100000" || deref(rows[0].RollbackFloorReason) != "approved floor" {
			t.Fatalf("approved floor = (%q, %q)", deref(rows[0].RollbackFloor), deref(rows[0].RollbackFloorReason))
		}

		res, err := h.e.Redeploy(h.ctx, h.appID("qits-x"))
		if err != nil {
			t.Fatal(err)
		}
		h.drain()
		redep := h.deployment(res.DeploymentID)
		if redep.Status != "ACTIVE" || deref(redep.RollbackFloor) != "2026.1228.100000" || deref(redep.RollbackFloorReason) != "approved floor" {
			t.Fatalf("redeploy floor = (%s, %q, %q)", redep.Status, deref(redep.RollbackFloor), deref(redep.RollbackFloorReason))
		}
	})

	t.Run("refuses below floor with 409 and reason, orders unpadded calver numerically, and permits equal floor", func(t *testing.T) {
		h := newHarness(t)
		h.seedDeployment(depSeed{app: "qits-x", status: "DECOMMISSIONED", version: "2026.1228.52710", container: "dev-qits-x"})
		h.seedDeployment(depSeed{app: "qits-x", status: "DECOMMISSIONED", version: "2026.1228.124203", container: "dev-qits-x"})
		active := h.seedDeployment(depSeed{
			app: "qits-x", status: "ACTIVE", version: "2026.1228.150000", container: "dev-qits-x",
			rollbackFloor: "2026.1228.124203", rollbackFloorReason: "phone migration (qits-5348)",
		})
		h.seedRequest(reqSeed{app: "qits-x", version: "2026.1228.150000", repo: "repo-qits-x", settled: true, depID: active.ID})

		// Even with GitHost returning 503, floor check runs before GitHost read and returns 409.
		h.git.answer("2026.1228.52710", specPath, 503, "")
		_, err := h.e.Rollback(h.ctx, h.appID("qits-x"), &RollbackRequest{Version: "2026.1228.52710", Reason: "trying older"}, "alice")
		if statusOf(t, err) != http.StatusConflict {
			t.Fatalf("expected 409, got %v", err)
		}
		want := "qits-x cannot be rolled back to 2026.1228.52710: its rollback floor is 2026.1228.124203 (phone migration (qits-5348))"
		if err.Error() != want {
			t.Fatalf("got %q, want %q", err.Error(), want)
		}

		// Rolling back TO the floor itself (== 0) is permitted.
		h.spec("2026.1228.124203", "routes: /app\n")
		if _, err := h.e.Rollback(h.ctx, h.appID("qits-x"), &RollbackRequest{Version: "2026.1228.124203", Reason: "to floor"}, "alice"); err != nil {
			t.Fatalf("rollback to exact floor should succeed: %v", err)
		}
	})

	t.Run("two-hop rollback does not clear higher served version floor, but newer version clears it", func(t *testing.T) {
		h := newHarness(t)
		h.spec("1.0.0", "routes: /app\n")
		h.spec("2.0.0", "routes: /app\n")
		h.spec("3.0.0", "routes: /app\nrollback_floor: 2.0.0\nrollback_floor_reason: V0045 dropped old ids\n")
		h.spec("4.0.0", "routes: /app\n")

		h.announce(rel{app: "qits-x", version: "1.0.0"})
		h.announce(rel{app: "qits-x", version: "2.0.0"})
		h.announce(rel{app: "qits-x", version: "3.0.0"})

		// Roll back 3.0.0 -> 2.0.0 (exact floor, allowed; 2.0.0 itself declares no floor).
		if _, err := h.e.Rollback(h.ctx, h.appID("qits-x"), &RollbackRequest{Version: "2.0.0", Reason: "bug in v3"}, "alice"); err != nil {
			t.Fatalf("rollback 3.0.0 -> 2.0.0 failed: %v", err)
		}
		h.drain()

		// Second hop 2.0.0 -> 1.0.0 MUST still be refused because 3.0.0 served this place.
		_, err := h.e.Rollback(h.ctx, h.appID("qits-x"), &RollbackRequest{Version: "1.0.0", Reason: "second hop"}, "alice")
		if statusOf(t, err) != http.StatusConflict {
			t.Fatalf("two-hop rollback should be refused with 409, got %v", err)
		}
		mustContain(t, err.Error(), "its rollback floor is 2.0.0 (V0045 dropped old ids)")

		// Newer 4.0.0 without a floor intentionally clears 3.0.0's floor once ACTIVE.
		h.announce(rel{app: "qits-x", version: "4.0.0"})
		if _, err := h.e.Rollback(h.ctx, h.appID("qits-x"), &RollbackRequest{Version: "1.0.0", Reason: "floor cleared by v4"}, "alice"); err != nil {
			t.Fatalf("rollback after v4 cleared floor should succeed: %v", err)
		}
	})

	t.Run("failed or never-ran deployments do not impose a floor, and decommission resets it", func(t *testing.T) {
		h := newHarness(t)
		t0 := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)

		// Pre-decommission v5 with high floor.
		h.seedDeployment(depSeed{
			app: "qits-x", status: "DECOMMISSIONED", version: "5.0.0", container: "dev-qits-x",
			created: t0, rollbackFloor: "5.0.0", rollbackFloorReason: "pre-retire floor",
		})
		if err := h.q.InsertDecommission(h.ctx, store.InsertDecommissionParams{
			ID: ids.New().String(), ApplicationName: "qits-x", EnvironmentID: &h.env.ID,
			DecommissionedAt: t0.Add(10 * time.Minute), Repositories: []byte(`[]`), PurgeOutcome: "PURGED",
		}); err != nil {
			t.Fatal(err)
		}

		// Post-decommission served versions 1.0.0 and 2.0.0 (no floor), plus FAILED 3.0.0 and never-ran DECOMMISSIONED 4.0.0 with floors.
		h.seedDeployment(depSeed{app: "qits-x", status: "DECOMMISSIONED", version: "1.0.0", container: "dev-qits-x", created: t0.Add(20 * time.Minute)})
		active := h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: "2.0.0", container: "dev-qits-x", created: t0.Add(30 * time.Minute)})
		h.seedDeployment(depSeed{app: "qits-x", status: "FAILED", version: "3.0.0", created: t0.Add(40 * time.Minute), rollbackFloor: "3.0.0", rollbackFloorReason: "failed row"})
		h.seedDeployment(depSeed{app: "qits-x", status: "DECOMMISSIONED", version: "4.0.0", created: t0.Add(50 * time.Minute), rollbackFloor: "4.0.0", rollbackFloorReason: "never ran"})
		h.seedRequest(reqSeed{app: "qits-x", version: "2.0.0", repo: "repo-qits-x", settled: true, depID: active.ID})
		h.spec("1.0.0", "routes: /app\n")

		if _, err := h.e.Rollback(h.ctx, h.appID("qits-x"), &RollbackRequest{Version: "1.0.0", Reason: "safe"}, "alice"); err != nil {
			t.Fatalf("expected rollback to succeed after decommission and non-served higher rows, got %v", err)
		}
	})
}
