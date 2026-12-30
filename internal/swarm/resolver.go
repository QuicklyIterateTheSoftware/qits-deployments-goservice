package swarm

import (
	"context"
	"net/netip"
	"slices"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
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

// The shapes of the API, as docs/openapi.yml has them.
type (
	ResolverDriftDTO    = apigen.ResolverDriftDto
	ResolverServiceItem = apigen.DriftedService
)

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

	// The Docker command line, which other tools use, sorts the servers when it changes some of them.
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

// ResolverDrift evaluates DNS drift across all private non-resolver labelled services in the platform's own swarm. One
// elsewhere cannot have the resolver of this swarm as its server, so it is left out, silent or not.
func (d *Driver) ResolverDrift(ctx context.Context) (none ResolverDriftDTO, _ bool) {
	services, unknown, ok := d.KnownServices(ctx)
	if !ok {
		return none, false
	}
	own, err := d.swarmID(ctx)
	if err != nil {
		return none, false
	}
	services = slices.DeleteFunc(services, func(s domain.LabelledService) bool { return d.elsewhere(s.Service, own) })
	unknown = slices.DeleteFunc(unknown, func(u domain.UnknownService) bool { return d.elsewhere(u.Service, own) })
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
	for _, u := range unknown {
		_, app, _ := strings.Cut(u.Application, ":")
		if !slices.Contains(d.Cfg.ResolverApplications, app) {
			items = append(items, ResolverServiceItem{Service: u.Service, Application: app, Live: []string{}, Verdict: "unreadable"})
		}
	}
	slices.SortFunc(items, func(a, b ResolverServiceItem) int { return strings.Compare(a.Service, b.Service) })
	return ResolverDriftDTO{
		CheckedAt:            time.Now().UTC().Truncate(time.Second).Format(time.RFC3339),
		ResolverApplications: slices.Clone(d.Cfg.ResolverApplications),
		Wanted:               wanted,
		Why:                  why,
		Services:             items,
	}, true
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
