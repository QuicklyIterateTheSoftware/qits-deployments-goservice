package spec

import (
	"strings"
	"testing"
)

// Ported from DeploymentSpecParserTest (qits-3259): the reader rule checked where
// the effective application name is known, and the repository pins.

func variantVolumes(t *testing.T, yaml string) []VolumeSpec {
	t.Helper()
	s, err := ParseVariant(yaml, source)
	if err != nil {
		t.Fatalf("ParseVariant(%q): %v", yaml, err)
	}
	return s.Volumes
}

func TestNoApplicationButTheGatewayMayReadTheTunnelKeyWhereItsNameIsKnown(t *testing.T) {
	key := variantVolumes(t, "volumes: shared:qits-edge-private-wireguard:/k:ro\n")
	err := CheckVolumeReaders(key, "qits-ci", "", source)
	if err == nil || !strings.Contains(err.Error(), "qits-ci is not one of them") ||
		!strings.Contains(err.Error(), "only qits-gateway and variants of qits-edge may mount") {
		t.Fatalf("refusal %v", err)
	}
	// The owner's variants keep their mount; the gateway is its reader.
	if err := CheckVolumeReaders(key, "qits-edge-private", "qits-edge", source); err != nil {
		t.Fatal(err)
	}
	if err := CheckVolumeReaders(key, "qits-gateway", "", source); err != nil {
		t.Fatal(err)
	}
	// The certificate volume binds no readers.
	if err := CheckVolumeReaders(variantVolumes(t, "volumes: shared:qits-edge-letsencrypt:/c:ro\n"), "qits-mirror", "", source); err != nil {
		t.Fatal(err)
	}
}

func TestGuardedVolumesNeedTheirApplicationsRepository(t *testing.T) {
	key := variantVolumes(t, "volumes: shared:qits-edge-private-wireguard:/k:ro\n")
	// The gateway's own repository may read the tunnel key; the same name from another may not.
	if err := CheckVolumeRepository(key, "qits-gateway", "", "qits/qits-gateway-service", source); err != nil {
		t.Fatal(err)
	}
	squat := CheckVolumeRepository(key, "qits-gateway", "", "qits/evil-service", source)
	if squat == nil || !strings.Contains(squat.Error(), "only the repository qits/qits-gateway-service may release") {
		t.Fatalf("squat %v", squat)
	}
	if CheckVolumeRepository(key, "qits-gateway", "", "", source) == nil {
		t.Fatal("a release that names no repository is refused a guarded mount")
	}
	// A variant of the owner reads it from the owner's repository only.
	if err := CheckVolumeRepository(key, "qits-edge-private", "qits-edge", "qits/qits-edge-service", source); err != nil {
		t.Fatal(err)
	}
	if CheckVolumeRepository(key, "qits-edge-private", "qits-edge", "qits/evil-service", source) == nil {
		t.Fatal("the owner's variant from another repository")
	}
	// A read-write mount of the certificate volume needs the owner's repository too...
	writes := variantVolumes(t, "volumes: shared:qits-edge-letsencrypt:/c\n")
	if err := CheckVolumeRepository(writes, "qits-edge-private", "qits-edge", "qits/qits-edge-service", source); err != nil {
		t.Fatal(err)
	}
	if CheckVolumeRepository(writes, "qits-edge-private", "qits-edge", "other/qits-edge-service", source) == nil {
		t.Fatal("a writer from another project")
	}
	// ...and its read-only mount keeps today's rule: any repository.
	if err := CheckVolumeRepository(variantVolumes(t, "volumes: shared:qits-edge-letsencrypt:/c:ro\n"), "qits-mirror", "", "qits/qits-mirror-service", source); err != nil {
		t.Fatal(err)
	}
}
