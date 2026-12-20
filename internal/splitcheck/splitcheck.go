// Package splitcheck implements the public/private network split verification matching
// qits-deployments-service's NetworkCheck and SplitCheck.
package splitcheck

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

// NonePlacement is the placement reported for an isolated service attached to any network.
const NonePlacement = "none"

// Driver reads running services' labels and attached networks from Swarm.
type Driver interface {
	LabelledServices(ctx context.Context) ([]domain.LabelledService, bool)
	AttachedNetworks(ctx context.Context, services []string) map[string]map[string]bool
}

// Result matches Java's SplitCheckDto byte-for-byte.
type Result struct {
	CheckedAt   string       `json:"checkedAt"`
	OK          bool         `json:"ok"`
	Bridged     []Bridged    `json:"bridged"`
	Misplaced   []Misplaced  `json:"misplaced"`
	PrivateApps []PrivateApp `json:"privateApps"`
}

// Bridged matches SplitCheckDto.Bridged.
type Bridged struct {
	Service  string   `json:"service"`
	Networks []string `json:"networks"`
}

// Misplaced matches SplitCheckDto.Misplaced.
type Misplaced struct {
	Service   string   `json:"service"`
	Placement string   `json:"placement"`
	Networks  []string `json:"networks"`
}

// PrivateApp matches SplitCheckDto.PrivateApp (kept empty since public edge retired).
type PrivateApp struct {
	Application string  `json:"application"`
	Host        string  `json:"host"`
	Status      *int    `json:"status"`
	Error       *string `json:"error"`
}

// CheckNetworks evaluates network bridging and placement drift matching NetworkCheck.check.
func CheckNetworks(services []domain.LabelledService, attached map[string]map[string]bool, flatNet, privateNet string) ([]Bridged, []Misplaced) {
	bridged := make([]Bridged, 0)
	misplaced := make([]Misplaced, 0)
	for _, svc := range services {
		nets, ok := attached[svc.Service]
		if !ok {
			continue
		}
		sorted := make([]string, 0, len(nets))
		for n := range nets {
			sorted = append(sorted, n)
		}
		slices.Sort(sorted)

		if nets[flatNet] && nets[privateNet] {
			bridged = append(bridged, Bridged{Service: svc.Service, Networks: sorted})
		}
		if svc.Label(domain.LabelExposure) == string(spec.ExposureIsolated) {
			if len(nets) > 0 {
				misplaced = append(misplaced, Misplaced{
					Service:   svc.Service,
					Placement: NonePlacement,
					Networks:  sorted,
				})
			}
			continue
		}
		if placement := svc.Label(domain.LabelPlacement); placement != "" {
			if len(nets) != 1 || !nets[placement] {
				misplaced = append(misplaced, Misplaced{
					Service:   svc.Service,
					Placement: placement,
					Networks:  sorted,
				})
			}
		}
	}
	slices.SortFunc(bridged, func(a, b Bridged) int { return strings.Compare(a.Service, b.Service) })
	slices.SortFunc(misplaced, func(a, b Misplaced) int { return strings.Compare(a.Service, b.Service) })
	return bridged, misplaced
}

// Checker holds the latest split-check observation and cadence.
type Checker struct {
	Driver         Driver
	FlatNetwork    string
	PrivateNetwork string
	Every          time.Duration
	Log            *slog.Logger

	mu      sync.Mutex
	last    *Result
	lastRun time.Time
}

func (c *Checker) log() *slog.Logger {
	if c.Log != nil {
		return c.Log
	}
	return slog.Default()
}

// Latest implements api.SplitChecker for GET /deployments/api/split-check.
func (c *Checker) Latest() (any, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.last == nil {
		return nil, domain.ServiceUnavailable("No split check has run since this process started")
	}
	cp := *c.last
	return cp, nil
}

// Forget clears cached state (for tests).
func (c *Checker) Forget() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.last = nil
	c.lastRun = time.Time{}
}

// Observe runs a check if Every has elapsed since lastRun.
func (c *Checker) Observe(ctx context.Context, now time.Time) {
	c.mu.Lock()
	prev := c.lastRun
	every := c.Every
	c.mu.Unlock()
	if every <= 0 {
		every = 10 * time.Minute
	}
	if !prev.IsZero() && now.Before(prev.Add(every)) {
		return
	}
	c.Run(ctx, now)
}

// Run performs one split check at now and caches the result.
func (c *Checker) Run(ctx context.Context, now time.Time) (Result, bool) {
	if c.Driver == nil {
		return Result{}, false
	}
	services, ok := c.Driver.LabelledServices(ctx)
	if !ok {
		c.log().Debug("The services' labels could not be read; the split check waits for the next pass")
		return Result{}, false
	}
	names := make([]string, len(services))
	for i, s := range services {
		names[i] = s.Service
	}
	attached := c.Driver.AttachedNetworks(ctx, names)
	bridged, misplaced := CheckNetworks(services, attached, c.FlatNetwork, c.PrivateNetwork)
	for _, b := range bridged {
		c.log().Error("network bridge detected", "service", b.Service, "networks", b.Networks)
	}
	for _, m := range misplaced {
		c.log().Error("network misplaced detected", "service", m.Service, "placement", m.Placement, "networks", m.Networks)
	}
	res := Result{
		CheckedAt:   now.UTC().Truncate(time.Millisecond).Format(time.RFC3339Nano),
		OK:          len(bridged) == 0 && len(misplaced) == 0,
		Bridged:     bridged,
		Misplaced:   misplaced,
		PrivateApps: []PrivateApp{},
	}
	c.mu.Lock()
	c.last = &res
	c.lastRun = now
	c.mu.Unlock()
	if res.OK {
		c.log().Info("split check ok", "services", len(names))
	} else {
		c.log().Error("split check FAILED", "bridged", len(bridged), "misplaced", len(misplaced))
	}
	return res, true
}
