package swarm

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

// ResolverMoveKind describes how a private service's DNS config must be updated.
type ResolverMoveKind string

const (
	ResolverMoveNone     ResolverMoveKind = "NONE"
	ResolverMoveRolling  ResolverMoveKind = "ROLLING"
	ResolverMoveRecreate ResolverMoveKind = "RECREATE"
)

// ResolverMovePlan is the planned transition from live DNS servers to wanted DNS servers.
type ResolverMovePlan struct {
	Kind      ResolverMoveKind
	Removals  []string
	Additions []string
}

// ResolverDriftDTO matches Java's ResolverDriftDto byte-for-byte.
type ResolverDriftDTO struct {
	CheckedAt            string                `json:"checkedAt"`
	ResolverApplications []string              `json:"resolverApplications"`
	Wanted               []string              `json:"wanted"`
	Why                  *string               `json:"why"`
	Services             []ResolverServiceItem `json:"services"`
}

// ResolverServiceItem is one service's resolver drift verdict.
type ResolverServiceItem struct {
	Service     string   `json:"service"`
	Application string   `json:"application"`
	Live        []string `json:"live"`
	Verdict     string   `json:"verdict"` // unreadable|none|unknown|match|rolling|recreate
}

// CanonicalSerial lowercases a hex serial, strips non-hex chars, and strips leading zeros.
func CanonicalSerial(serial string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(serial) {
		if (r >= '0' && r <= '9') || (r >= 'a' && r <= 'f') {
			b.WriteRune(r)
		}
	}
	s := strings.TrimLeft(b.String(), "0")
	if s == "" && b.Len() > 0 {
		return "0"
	}
	return s
}

// ParseResolvConf extracts deduplicated, non-loopback IP literals from a resolv.conf file,
// honoring Docker's `# ExtServers: [...]` comment line first, matching SwarmDeploymentDriver.
func ParseResolvConf(content string) []string {
	var raw []string
	for _, line := range strings.Split(content, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "# ExtServers:") {
			if start := strings.Index(trimmed, "["); start >= 0 {
				if end := strings.Index(trimmed[start+1:], "]"); end >= 0 {
					inside := trimmed[start+1 : start+1+end]
					for _, tok := range strings.Fields(inside) {
						tok = strings.TrimPrefix(tok, "host(")
						tok = strings.TrimSuffix(tok, ")")
						raw = append(raw, tok)
					}
					break
				}
			}
		}
	}
	if len(raw) == 0 {
		for _, line := range strings.Split(content, "\n") {
			fields := strings.Fields(line)
			if len(fields) >= 2 && fields[0] == "nameserver" {
				raw = append(raw, fields[1])
			}
		}
	}
	seen := map[string]bool{}
	out := make([]string, 0, len(raw))
	for _, cand := range raw {
		addr, err := netip.ParseAddr(strings.TrimSpace(cand))
		if err != nil {
			continue
		}
		if addr.IsLoopback() {
			continue
		}
		s := addr.String()
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

// FilterUpstreams drops the resolver VIP and any address inside privateSubnet (e.g. 10.231.0.0/20).
func FilterUpstreams(candidates []string, vip, privateSubnet string) []string {
	var prefix netip.Prefix
	if privateSubnet != "" {
		if p, err := netip.ParsePrefix(privateSubnet); err == nil {
			prefix = p
		}
	}
	out := make([]string, 0, len(candidates))
	for _, c := range candidates {
		if c == vip {
			continue
		}
		addr, err := netip.ParseAddr(c)
		if err != nil {
			continue
		}
		if prefix.IsValid() && prefix.Contains(addr) {
			continue
		}
		out = append(out, c)
	}
	return out
}

// PlanResolverMove computes NONE / ROLLING / RECREATE matching SwarmDeploymentDriver.resolverMove.
// wanted must have vip as wanted[0].
func PlanResolverMove(live, wanted []string) ResolverMovePlan {
	if len(wanted) == 0 {
		if len(live) == 0 {
			return ResolverMovePlan{Kind: ResolverMoveNone}
		}
		return ResolverMovePlan{Kind: ResolverMoveRolling, Removals: slices.Clone(live)}
	}
	vip := wanted[0]
	if slices.Equal(live, wanted) {
		return ResolverMovePlan{Kind: ResolverMoveNone}
	}
	liveSet := toSet(live)
	wantedSet := toSet(wanted)
	sameSet := len(liveSet) == len(wantedSet)
	if sameSet {
		for k := range liveSet {
			if !wantedSet[k] {
				sameSet = false
				break
			}
		}
	}
	if sameSet && len(live) > 0 && live[0] == vip {
		return ResolverMovePlan{Kind: ResolverMoveNone}
	}

	var removals, additions []string
	for _, s := range live {
		if !wantedSet[s] {
			removals = append(removals, s)
		}
	}
	for _, s := range wanted {
		if !liveSet[s] {
			additions = append(additions, s)
		}
	}

	// docker service update sorts DNS Nameservers lexicographically after applying add/rm.
	sortedWanted := slices.Clone(wanted)
	slices.Sort(sortedWanted)
	if !sameSet && len(sortedWanted) > 0 && sortedWanted[0] == vip {
		return ResolverMovePlan{
			Kind:      ResolverMoveRolling,
			Removals:  removals,
			Additions: additions,
		}
	}
	return ResolverMovePlan{
		Kind:      ResolverMoveRecreate,
		Removals:  removals,
		Additions: additions,
	}
}

// ResolverDrift evaluates DNS drift across all private non-resolver labelled services.
func (d *Driver) ResolverDrift(ctx context.Context) (ResolverDriftDTO, bool) {
	services, ok := d.LabelledServices(ctx)
	if !ok {
		return ResolverDriftDTO{}, false
	}
	slices.SortFunc(services, func(a, b domain.LabelledService) int {
		return strings.Compare(a.Service, b.Service)
	})

	wanted, upstreamMissing := d.WantedDNS(ctx)
	var why *string
	if len(wanted) == 0 {
		msg := "no resolver VIP found on " + d.Cfg.PrivateNetwork
		if upstreamMissing {
			msg = "resolver VIP found, but no upstream DNS servers could be derived"
		}
		why = &msg
		wanted = []string{}
	}

	items := make([]ResolverServiceItem, 0)
	for _, svc := range services {
		app := svc.Label(domain.LabelAppName)
		if app == "" || slices.Contains(d.Cfg.ResolverApplications, app) {
			continue
		}
		exp := svc.Label(domain.LabelExposure)
		if exp == string(spec.ExposurePublic) || exp == string(spec.ExposureIsolated) {
			continue
		}
		live, ok := d.InspectDNS(ctx, svc.Service)
		if !ok {
			items = append(items, ResolverServiceItem{
				Service:     svc.Service,
				Application: app,
				Live:        []string{},
				Verdict:     "unreadable",
			})
			continue
		}
		if live == nil {
			live = []string{}
		}
		var verdict string
		switch {
		case len(live) == 0:
			verdict = "none"
		case len(wanted) == 0:
			verdict = "unknown"
		default:
			plan := PlanResolverMove(live, wanted)
			switch plan.Kind {
			case ResolverMoveNone:
				verdict = "match"
			case ResolverMoveRolling:
				verdict = "rolling"
			default:
				verdict = "recreate"
			}
		}
		items = append(items, ResolverServiceItem{
			Service:     svc.Service,
			Application: app,
			Live:        live,
			Verdict:     verdict,
		})
	}
	return ResolverDriftDTO{
		CheckedAt:            time.Now().UTC().Truncate(time.Second).Format(time.RFC3339),
		ResolverApplications: slices.Clone(d.Cfg.ResolverApplications),
		Wanted:               wanted,
		Why:                  why,
		Services:             items,
	}, true
}

// AlignResolvers applies rolling DNS updates to all rolling-eligible drifted services (skipping self).
// It waits for none of them, so they all restart at once, stop-first ones included.
func (d *Driver) AlignResolvers(ctx context.Context) int {
	drift, ok := d.ResolverDrift(ctx)
	if !ok || len(drift.Wanted) == 0 {
		return 0
	}
	own, err := d.SelfServiceName(ctx)
	if err != nil {
		d.log().Warn("no service is aligned to the resolver, since one of them may be the deployer's own", "error", err)
		return 0
	}
	aligned := 0
	for _, item := range drift.Services {
		if item.Verdict != "rolling" {
			continue
		}
		if own != "" && (item.Service == own || "qits_"+item.Service == own) {
			continue
		}
		plan := PlanResolverMove(item.Live, drift.Wanted)
		if plan.Kind != ResolverMoveRolling {
			continue
		}
		if d.moveResolvers(ctx, item.Service, plan) == nil {
			aligned++
		}
	}
	return aligned
}

// moveResolvers issues one rolling update that changes a service's DNS servers and nothing else.
func (d *Driver) moveResolvers(ctx context.Context, service string, plan ResolverMovePlan) error {
	args := []string{"service", "update", "--detach"}
	for _, rm := range plan.Removals {
		args = append(args, "--dns-rm", rm)
	}
	for _, add := range plan.Additions {
		args = append(args, "--dns-add", add)
	}
	res, err := d.docker(ctx, append(args, service)...)
	if err != nil {
		return err
	}
	if res.ExitCode != 0 {
		return fmt.Errorf("docker service update %s failed: %s", service, res.Combined())
	}
	return nil
}

// ErrUpdateInProgress is AlignResolver's answer when it touched nothing because another update runs.
var ErrUpdateInProgress = errors.New("another update is in progress")

// AlignResolver moves one service to the wanted DNS servers and waits for swarm's verdict. The
// servers are part of the task's spec, so swarm replaces every task, one at a time and in the
// service's own update order, and puts the old spec back when a new task does not go healthy.
func (d *Driver) AlignResolver(ctx context.Context, item ResolverServiceItem, wanted []string, timeout time.Duration) error {
	plan := PlanResolverMove(item.Live, wanted)
	if plan.Kind != ResolverMoveRolling {
		return fmt.Errorf("the resolvers of %s cannot be moved by a rolling update", item.Service)
	}
	issued := issuedUpdate{at: time.Now()}
	issued.before, issued.beforeRead = d.updateStatus(ctx, item.Service)
	if inProgress(issued.before) {
		return fmt.Errorf("%s: %w", item.Service, ErrUpdateInProgress)
	}
	if err := d.moveResolvers(ctx, item.Service, plan); err != nil {
		return err
	}
	if n, ok := d.DesiredReplicas(ctx, item.Service); ok && n == 0 {
		return nil // no task to replace, and swarm writes no status
	}
	// Not AwaitConverged: until swarm reports this update it takes a healthy task for success, and
	// here the task being replaced carries the same deployment.
	deadline, extended := time.Now().Add(timeout), false
	for {
		st, ok := d.updateStatus(ctx, item.Service)
		ours := ok && issued.covers(st)
		if ours {
			switch st.State {
			case "completed":
				return nil
			case "rollback_completed", "rollback_paused", "paused":
				return fmt.Errorf("the update of %s ended %s: %s", item.Service, st.State, st.Message)
			}
		}
		if time.Now().After(deadline) {
			if !ours || st.State != "rollback_started" || extended {
				return fmt.Errorf("the update of %s did not finish within %s", item.Service, timeout)
			}
			extended, deadline = true, time.Now().Add(timeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(convergePollInterval):
		}
	}
}

func inProgress(st updateStatus) bool {
	return st.State == "updating" || st.State == "rollback_started"
}

// MayBeUpdating reports whether an update of the service is under way or its status cannot be read.
func (d *Driver) MayBeUpdating(ctx context.Context, service string) bool {
	st, ok := d.updateStatus(ctx, service)
	return !ok || inProgress(st)
}

// ResolverServes reports whether the resolver application's one service runs a healthy task and no
// update of it is under way.
func (d *Driver) ResolverServes(ctx context.Context, app string) bool {
	res, err := d.docker(ctx, "service", "ls", "-q", "--filter", "label="+domain.LabelAppName+"="+app)
	if err != nil || res.ExitCode != 0 {
		return false
	}
	ids := strings.Fields(res.Stdout)
	if len(ids) != 1 {
		return false
	}
	return !d.MayBeUpdating(ctx, ids[0]) && d.Observe(ctx, ids[0]).Healthy()
}

// HoldsOldResolver reports whether a service's DNS servers name an address of the private network
// that is not the resolver's. Upstreams are never in that network, so it is an earlier address of
// the resolver.
func (d *Driver) HoldsOldResolver(live []string, vip string) bool {
	private, err := netip.ParsePrefix(d.Cfg.PrivateNetworkSubnet)
	if err != nil {
		return false
	}
	return slices.ContainsFunc(live, func(s string) bool {
		addr, err := netip.ParseAddr(s)
		return err == nil && s != vip && private.Contains(addr)
	})
}

func toSet(items []string) map[string]bool {
	m := make(map[string]bool, len(items))
	for _, s := range items {
		m[s] = true
	}
	return m
}
