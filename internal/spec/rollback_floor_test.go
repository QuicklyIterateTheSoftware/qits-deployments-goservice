package spec

import (
	"strings"
	"testing"
)

func TestRollbackFloorParse(t *testing.T) {
	t.Run("accepts valid calver and semver floors with reason", func(t *testing.T) {
		for _, tc := range []struct {
			name, floor, reason, wantReason string
		}{
			{"calver 6-digit", "2026.1227.161351", "V0045 (qits-5404) dropped old project ids", "V0045 (qits-5404) dropped old project ids"},
			{"calver unpadded 5-digit", "2026.1228.52710", "qits-events requires declared retention", "qits-events requires declared retention"},
			{"semver", "1.0.0", "schema change", "schema change"},
			{"two-segment", "1.0", "minimum release", "minimum release"},
			{"quoted reason with spaces", "2026.1228.124203", `"  migration V0045 dropped columns  "`, "migration V0045 dropped columns"},
			{"18-digit segment", "1.123456789012345678", "max segment width", "max segment width"},
			{"64-char floor", "123456789012345678.123456789012345678.123456789012345678.1234567", "max length", "max length"},
			{"500-char reason", "1.2.3", strings.Repeat("a", 500), strings.Repeat("a", 500)},
		} {
			t.Run(tc.name, func(t *testing.T) {
				raw := "routes: /app\nrollback_floor: " + tc.floor + "\nrollback_floor_reason: " + tc.reason + "\n"
				got, err := Parse(raw, "deployments.yml")
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if got.RollbackFloor != tc.floor || got.RollbackFloorReason != tc.wantReason {
					t.Fatalf("got (%q, %q), want (%q, %q)", got.RollbackFloor, got.RollbackFloorReason, tc.floor, tc.wantReason)
				}
			})
		}
	})

	t.Run("accepts floor independently in variant files", func(t *testing.T) {
		raw := "application: qits-edge-private\nexposure: private\nrollback_floor: 2026.1228.103657\nrollback_floor_reason: variant wire break\n"
		got, err := ParseVariant(raw, "deployments.private.yml")
		if err != nil {
			t.Fatalf("ParseVariant failed: %v", err)
		}
		if err := CheckVariant(got, "private", "qits-edge", "deployments.private.yml"); err != nil {
			t.Fatalf("CheckVariant failed: %v", err)
		}
		if got.RollbackFloor != "2026.1228.103657" || got.RollbackFloorReason != "variant wire break" {
			t.Fatalf("got (%q, %q)", got.RollbackFloor, got.RollbackFloorReason)
		}
	})

	t.Run("rejects missing pair", func(t *testing.T) {
		if _, err := Parse("routes: /app\nrollback_floor: 1.2.3\n", "deployments.yml"); err == nil || !strings.Contains(err.Error(), "rollback_floor requires rollback_floor_reason") {
			t.Fatalf("expected pairing error for floor without reason, got %v", err)
		}
		if _, err := Parse("routes: /app\nrollback_floor_reason: migration dropped column\n", "deployments.yml"); err == nil || !strings.Contains(err.Error(), "rollback_floor_reason requires rollback_floor") {
			t.Fatalf("expected pairing error for reason without floor, got %v", err)
		}
	})

	t.Run("rejects invalid rollback_floor", func(t *testing.T) {
		for _, bad := range []string{
			"",
			"2026",
			"1.2.3-rc1",
			"v1.2.3",
			"1..2",
			".1.2",
			"1.2.",
			"1.1234567890123456789",                                             // 19 digits
			"123456789012345678.123456789012345678.123456789012345678.12345678", // 65 chars
		} {
			raw := "rollback_floor: " + bad + "\nrollback_floor_reason: some reason\n"
			if _, err := Parse(raw, "deployments.yml"); err == nil {
				t.Errorf("rollback_floor %q should have been rejected", bad)
			}
		}
	})

	t.Run("rejects invalid rollback_floor_reason", func(t *testing.T) {
		for _, bad := range []string{
			"",
			`"   "`,
			strings.Repeat("x", 501),
			"\"bad\tcontrol\"",
			"\"bad\x07bell\"",
		} {
			raw := "rollback_floor: 1.2.3\nrollback_floor_reason: " + bad + "\n"
			if _, err := Parse(raw, "deployments.yml"); err == nil {
				t.Errorf("rollback_floor_reason %q should have been rejected", bad)
			}
		}
	})
}
