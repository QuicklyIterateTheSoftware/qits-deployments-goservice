package domain

import "testing"

func TestCompareVersions(t *testing.T) {
	if CompareVersions("2026.1228.52710", "2026.1228.124203") >= 0 {
		t.Fatal("unpadded calver 2026.1228.52710 must be older than 2026.1228.124203")
	}
	if CompareVersions("2026.1228.124203", "2026.1228.52710") <= 0 {
		t.Fatal("2026.1228.124203 must be newer than 2026.1228.52710")
	}
	if CompareVersions("2026.1220.100000", "2026.1220.95959") <= 0 {
		t.Fatal("2026.1220.100000 must be newer than 2026.1220.95959")
	}
	if CompareVersions("1.2.0", "1.2") <= 0 {
		t.Fatal("1.2.0 must be newer than 1.2")
	}
	if CompareVersions("2026.1.1", "2026.1.1") != 0 {
		t.Fatal("equal versions must return 0")
	}
	if CompareVersions("", "1.0") >= 0 || CompareVersions("1.0", "") <= 0 {
		t.Fatal("empty version must sort before non-empty")
	}
	if !IsNewerVersion("2026.1228.124203", "2026.1228.52710") {
		t.Fatal("IsNewerVersion should be true")
	}
}

func TestEffectiveRollbackFloor(t *testing.T) {
	if f, r := EffectiveRollbackFloor(nil); f != "" || r != "" {
		t.Fatalf("empty rows: got (%q, %q)", f, r)
	}

	// Highest served version wins even when rolled back to an older version without a floor.
	rows := []ServedFloorRow{
		{Version: "2026.1228.52710", Seq: 30, RollbackFloor: "", RollbackFloorReason: ""},
		{Version: "2026.1228.124203", Seq: 20, RollbackFloor: "2026.1228.52710", RollbackFloorReason: "phone migration"},
	}
	if f, r := EffectiveRollbackFloor(rows); f != "2026.1228.52710" || r != "phone migration" {
		t.Fatalf("unpadded calver highest version: got (%q, %q)", f, r)
	}

	// A newer version declaring no floor intentionally clears the floor.
	rows = append(rows, ServedFloorRow{Version: "2026.1228.130000", Seq: 40})
	if f, r := EffectiveRollbackFloor(rows); f != "" || r != "" {
		t.Fatalf("cleared by newer version: got (%q, %q)", f, r)
	}

	// Tie-break on highest Seq for the same version.
	tied := []ServedFloorRow{
		{Version: "1.2.0", Seq: 10, RollbackFloor: "1.1.0", RollbackFloorReason: "old reason"},
		{Version: "1.2.0", Seq: 25, RollbackFloor: "1.0.0", RollbackFloorReason: "updated reason"},
	}
	if f, r := EffectiveRollbackFloor(tied); f != "1.0.0" || r != "updated reason" {
		t.Fatalf("tie-break on seq: got (%q, %q)", f, r)
	}
}
