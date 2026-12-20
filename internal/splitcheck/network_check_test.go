package splitcheck

import (
	"bytes"
	"context"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

const (
	flat    = "qits-net"
	private = "qits-private"
)

func placed(service, placement string) domain.LabelledService {
	labels := map[string]string{domain.LabelAppName: service}
	if placement != "" {
		labels[domain.LabelPlacement] = placement
	}
	return domain.LabelledService{Service: service, Labels: labels}
}

func isolated(service string) domain.LabelledService {
	return domain.LabelledService{Service: service, Labels: map[string]string{
		domain.LabelAppName:  service,
		domain.LabelExposure: string(spec.ExposureIsolated),
	}}
}

func set(names ...string) map[string]bool {
	m := map[string]bool{}
	for _, n := range names {
		m[n] = true
	}
	return m
}

// Ported from NetworkCheckTest.
func TestCheckNetworks(t *testing.T) {
	tests := []struct {
		name          string
		services      []domain.LabelledService
		attached      map[string]map[string]bool
		wantBridged   []Bridged
		wantMisplaced []Misplaced
	}{
		{
			name:     "every service on its one placement is clean",
			services: []domain.LabelledService{placed("dev-qits-ci", flat), placed("dev-qits-stt", private)},
			attached: map[string]map[string]bool{"dev-qits-ci": set(flat), "dev-qits-stt": set(private)},
		},
		{
			name:          "a service on both networks is bridged and misplaced whatever its label",
			services:      []domain.LabelledService{placed("dev-qits-edge", flat), placed("dev-qits-ci", flat)},
			attached:      map[string]map[string]bool{"dev-qits-edge": set(private, flat), "dev-qits-ci": set(flat)},
			wantBridged:   []Bridged{{Service: "dev-qits-edge", Networks: []string{flat, private}}},
			wantMisplaced: []Misplaced{{Service: "dev-qits-edge", Placement: flat, Networks: []string{flat, private}}},
		},
		{
			name:     "a service on another network than its label is misplaced, sorted by service",
			services: []domain.LabelledService{placed("dev-qits-stt", private), placed("dev-qits-docs", private)},
			attached: map[string]map[string]bool{
				"dev-qits-stt": set(flat),
				// A leftover attachment beside the right one is a difference too.
				"dev-qits-docs": set(private, "qits-platform"),
			},
			wantMisplaced: []Misplaced{
				{Service: "dev-qits-docs", Placement: private, Networks: []string{"qits-platform", private}},
				{Service: "dev-qits-stt", Placement: private, Networks: []string{flat}},
			},
		},
		{
			name:        "a service without a placement is only ever bridged",
			services:    []domain.LabelledService{placed("dev-unplaced", ""), placed("dev-bridged", "")},
			attached:    map[string]map[string]bool{"dev-unplaced": set(private), "dev-bridged": set(flat, private)},
			wantBridged: []Bridged{{Service: "dev-bridged", Networks: []string{flat, private}}},
		},
		{
			name:     "a service whose networks could not be read is in neither list",
			services: []domain.LabelledService{placed("dev-unread", flat)},
			attached: map[string]map[string]bool{},
		},
		{
			name:     "an isolated service on no network is clean",
			services: []domain.LabelledService{isolated("dev-qits-public")},
			attached: map[string]map[string]bool{"dev-qits-public": set()},
		},
		{
			name:          "an isolated service on any network is misplaced",
			services:      []domain.LabelledService{isolated("dev-qits-public")},
			attached:      map[string]map[string]bool{"dev-qits-public": set(private)},
			wantMisplaced: []Misplaced{{Service: "dev-qits-public", Placement: NonePlacement, Networks: []string{private}}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bridged, misplaced := CheckNetworks(tt.services, tt.attached, flat, private)
			if tt.wantBridged == nil {
				tt.wantBridged = []Bridged{}
			}
			if tt.wantMisplaced == nil {
				tt.wantMisplaced = []Misplaced{}
			}
			if !reflect.DeepEqual(bridged, tt.wantBridged) {
				t.Errorf("bridged = %+v, want %+v", bridged, tt.wantBridged)
			}
			if !reflect.DeepEqual(misplaced, tt.wantMisplaced) {
				t.Errorf("misplaced = %+v, want %+v", misplaced, tt.wantMisplaced)
			}
		})
	}
}

// --- PdSplitCheckTest -------------------------------------------------------------------------

var t1 = time.Date(2026, 11, 16, 9, 0, 0, 0, time.UTC)

type scriptedDriver struct {
	services []domain.LabelledService
	ok       bool
	attached map[string]map[string]bool
	asked    [][]string
}

func (d *scriptedDriver) LabelledServices(context.Context) ([]domain.LabelledService, bool) {
	return d.services, d.ok
}

func (d *scriptedDriver) AttachedNetworks(_ context.Context, services []string) map[string]map[string]bool {
	d.asked = append(d.asked, services)
	return d.attached
}

func service(app, exposure, placement, host string) domain.LabelledService {
	labels := map[string]string{
		domain.LabelAppName:   app,
		domain.LabelExposure:  exposure,
		domain.LabelPlacement: placement,
	}
	if host != "" {
		labels[domain.LabelRoutes] = "/" + host
		labels[domain.LabelHosts] = host
	}
	return domain.LabelledService{Service: "dev-" + app, Labels: labels}
}

// cleanEstate: two private apps with a host, one public app, all in place.
func cleanEstate() *scriptedDriver {
	return &scriptedDriver{
		ok: true,
		services: []domain.LabelledService{
			service("qits-sc-stt", "private", private, "sc-stt"),
			service("qits-sc-docs", "private", private, "sc-docs"),
			service("qits-sc-web", "public", flat, "sc-web"),
		},
		attached: map[string]map[string]bool{
			"dev-qits-sc-stt":  set(private),
			"dev-qits-sc-docs": set(private),
			"dev-qits-sc-web":  set(flat),
		},
	}
}

func newChecker(d Driver, buf *bytes.Buffer) *Checker {
	c := &Checker{Driver: d, FlatNetwork: flat, PrivateNetwork: private, Every: 10 * time.Minute}
	if buf != nil {
		c.Log = slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return c
}

func latest(t *testing.T, c *Checker) Result {
	t.Helper()
	v, err := c.Latest()
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	return v.(Result)
}

func TestCleanEstatePassesWithoutAnyPublicEdge(t *testing.T) {
	var buf bytes.Buffer
	d := cleanEstate()
	c := newChecker(d, &buf)
	res, ok := c.Run(context.Background(), t1)
	if !ok || !res.OK {
		t.Fatalf("run = %+v, %v", res, ok)
	}
	if res.CheckedAt != "2026-11-16T09:00:00Z" {
		t.Errorf("checkedAt = %q", res.CheckedAt)
	}
	if res.PrivateApps == nil || len(res.PrivateApps) != 0 {
		t.Errorf("privateApps = %#v, want empty non-nil", res.PrivateApps)
	}
	if want := []string{"dev-qits-sc-stt", "dev-qits-sc-docs", "dev-qits-sc-web"}; !reflect.DeepEqual(d.asked, [][]string{want}) {
		t.Errorf("asked networks of %v", d.asked)
	}
	if !strings.Contains(buf.String(), "split check ok") {
		t.Errorf("log = %s", buf.String())
	}
}

func TestBridgedOrMisplacedServiceFailsTheCheck(t *testing.T) {
	var buf bytes.Buffer
	d := cleanEstate()
	d.attached["dev-qits-sc-web"] = set(flat, private)
	d.attached["dev-qits-sc-stt"] = set(flat)
	c := newChecker(d, &buf)
	res, ok := c.Run(context.Background(), t1)
	if !ok || res.OK {
		t.Fatalf("run = %+v, %v", res, ok)
	}
	if want := []Bridged{{Service: "dev-qits-sc-web", Networks: []string{flat, private}}}; !reflect.DeepEqual(res.Bridged, want) {
		t.Errorf("bridged = %+v", res.Bridged)
	}
	var names []string
	for _, m := range res.Misplaced {
		names = append(names, m.Service)
	}
	if !reflect.DeepEqual(names, []string{"dev-qits-sc-stt", "dev-qits-sc-web"}) {
		t.Errorf("misplaced = %v", names)
	}
	for _, s := range []string{"network bridge detected", "network misplaced detected", "split check FAILED"} {
		if !strings.Contains(buf.String(), s) {
			t.Errorf("log lacks %q: %s", s, buf.String())
		}
	}
}

func TestRuntimeThatCannotBeReadChecksNothingAndKeepsTheLastResult(t *testing.T) {
	d := cleanEstate()
	c := newChecker(d, &bytes.Buffer{})
	first, ok := c.Run(context.Background(), t1)
	if !ok {
		t.Fatal("first run failed")
	}
	d.ok = false
	d.services = nil
	if _, ok := c.Run(context.Background(), t1.Add(time.Second)); ok {
		t.Fatal("unreadable runtime must check nothing")
	}
	if got := latest(t, c); !reflect.DeepEqual(got, first) {
		t.Errorf("latest = %+v, want %+v", got, first)
	}
}

func TestRunWithoutDriverChecksNothing(t *testing.T) {
	c := &Checker{}
	if _, ok := c.Run(context.Background(), t1); ok {
		t.Fatal("no driver must check nothing")
	}
	if _, err := c.Latest(); err == nil {
		t.Fatal("expected 503 before the first check")
	}
}

func TestObservationChecksAtMostOncePerWindow(t *testing.T) {
	c := newChecker(cleanEstate(), nil) // default logger
	every := c.Every
	ctx := context.Background()

	c.Observe(ctx, t1)
	if got := latest(t, c).CheckedAt; got != t1.Format(time.RFC3339) {
		t.Fatalf("the first pass checks: %q", got)
	}
	c.Observe(ctx, t1.Add(every-time.Second))
	if got := latest(t, c).CheckedAt; got != t1.Format(time.RFC3339) {
		t.Fatalf("inside the window: no check, got %q", got)
	}
	c.Observe(ctx, t1.Add(every))
	if got := latest(t, c).CheckedAt; got != t1.Add(every).Format(time.RFC3339) {
		t.Fatalf("the window is over: %q", got)
	}
}

func TestObservationDefaultsToTenMinutesAndForgetResets(t *testing.T) {
	c := newChecker(cleanEstate(), &bytes.Buffer{})
	c.Every = 0
	ctx := context.Background()
	c.Observe(ctx, t1)
	c.Observe(ctx, t1.Add(10*time.Minute-time.Second))
	if got := latest(t, c).CheckedAt; got != t1.Format(time.RFC3339) {
		t.Fatalf("default window not honoured: %q", got)
	}
	c.Observe(ctx, t1.Add(10*time.Minute))
	if got := latest(t, c).CheckedAt; got != t1.Add(10*time.Minute).Format(time.RFC3339) {
		t.Fatalf("default window over: %q", got)
	}

	c.Forget()
	if _, err := c.Latest(); err == nil {
		t.Fatal("Forget must clear the last result")
	}
	// Forget also clears the cadence: the next pass checks at once.
	c.Observe(ctx, t1.Add(10*time.Minute+time.Second))
	if got := latest(t, c).CheckedAt; got != t1.Add(10*time.Minute+time.Second).Format(time.RFC3339) {
		t.Fatalf("after Forget: %q", got)
	}
}

func TestCheckedAtIsUTCMillis(t *testing.T) {
	c := newChecker(cleanEstate(), &bytes.Buffer{})
	at := time.Date(2026, 11, 16, 10, 0, 0, 123456789, time.FixedZone("CET", 3600))
	res, _ := c.Run(context.Background(), at)
	if res.CheckedAt != "2026-11-16T09:00:00.123Z" {
		t.Errorf("checkedAt = %q", res.CheckedAt)
	}
}
