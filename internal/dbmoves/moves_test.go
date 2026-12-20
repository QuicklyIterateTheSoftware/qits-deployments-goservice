package dbmoves

import (
	"testing"
)

func TestSelfMoveStepRoundTrip(t *testing.T) {
	step := SelfMoveStep{
		ID: "m1", Environment: "dev", Resource: "db",
		SourceServer: "public", SourceHost: "dev-qits-oci-postgresql", SourceNetwork: "qits-net", SourceDatabase: "qits_deployments",
		TargetServer: "private", TargetHost: "dev-qits-oci-postgresql-private", TargetNetwork: "qits-private", TargetDatabase: "qits_deployments",
		Image: "postgres:18", AdminUser: "postgres", TimeoutSeconds: 600,
	}
	encoded := step.Encode()
	got, err := ParseSelfMoveStep(encoded)
	if err != nil {
		t.Fatalf("ParseSelfMoveStep failed: %v", err)
	}
	if got != step {
		t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, step)
	}
}

func TestCheckMoveSpace(t *testing.T) {
	// 1 GiB DB, 1.1x = 1.1 GiB, reserve 5 GiB -> streamed needs 6.1 GiB, volume needs 7.2 GiB.
	const giB = int64(1024 * 1024 * 1024)
	if err := CheckMoveSpace(giB, 7*giB, 1.1, 5*giB, true); err != nil {
		t.Fatalf("expected streamed move to fit in 7 GiB: %v", err)
	}
	if err := CheckMoveSpace(giB, 7*giB, 1.1, 5*giB, false); err == nil {
		t.Fatal("expected volume move (2x copy + 5 GiB reserve = 7.2 GiB) to be refused in 7 GiB")
	}
}
