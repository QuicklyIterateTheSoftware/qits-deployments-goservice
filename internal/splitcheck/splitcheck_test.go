package splitcheck

import (
	"context"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

type fakeDriver struct {
	services []domain.LabelledService
	attached map[string]map[string]bool
	ok       bool
}

func (f fakeDriver) LabelledServices(context.Context) ([]domain.LabelledService, bool) {
	return f.services, f.ok
}

func (f fakeDriver) AttachedNetworks(context.Context, []string) map[string]map[string]bool {
	return f.attached
}

func TestSplitCheckBridgedAndMisplaced(t *testing.T) {
	c := &Checker{
		Driver: fakeDriver{
			ok: true,
			services: []domain.LabelledService{
				{Service: "dev-good", Labels: map[string]string{domain.LabelPlacement: "qits-private", domain.LabelExposure: string(spec.ExposurePrivate)}},
				{Service: "dev-bridge", Labels: map[string]string{domain.LabelPlacement: "qits-private", domain.LabelExposure: string(spec.ExposurePrivate)}},
				{Service: "dev-iso", Labels: map[string]string{domain.LabelExposure: string(spec.ExposureIsolated)}},
			},
			attached: map[string]map[string]bool{
				"dev-good":   {"qits-private": true},
				"dev-bridge": {"qits-net": true, "qits-private": true},
				"dev-iso":    {"qits-net": true},
			},
		},
		FlatNetwork:    "qits-net",
		PrivateNetwork: "qits-private",
		Every:          10 * time.Minute,
	}

	if _, err := c.Latest(); err == nil {
		t.Fatal("expected 503 error before first run")
	}

	now := time.Date(2026, 12, 20, 17, 0, 0, 0, time.UTC)
	res, ok := c.Run(context.Background(), now)
	if !ok {
		t.Fatal("expected run ok")
	}
	if res.Ok {
		t.Fatal("expected split check to fail with bridged + misplaced services")
	}
	if len(res.Bridged) != 1 || res.Bridged[0].Service != "dev-bridge" {
		t.Fatalf("unexpected bridged: %+v", res.Bridged)
	}
	if len(res.Misplaced) != 2 || res.Misplaced[0].Service != "dev-bridge" || res.Misplaced[1].Service != "dev-iso" || res.Misplaced[1].Placement != NonePlacement {
		t.Fatalf("unexpected misplaced: %+v", res.Misplaced)
	}
	if _, err := c.Latest(); err != nil {
		t.Fatalf("expected cached result, got %v", err)
	}
}
