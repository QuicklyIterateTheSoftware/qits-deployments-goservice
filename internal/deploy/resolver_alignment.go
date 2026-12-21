package deploy

// After a new address of qits-dns (qits-4356, Java reapplyBehindPrivateEdge). Removing and creating
// qits-dns gives its service a new virtual IP, while the private services keep the old one as their
// first DNS server. Every observation compares the address with the one the services were aligned
// to, whatever changed it: a deployment, a rollback, or something before this process started.
//
// An alignment replaces the service's tasks in its own update_order, so services are moved one per
// observation. Each holds the deploy worker for one rollout, and queued deployments run between
// two of them.

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

const (
	// maxAlignTries bounds the alignments of one service for one address.
	maxAlignTries = 3
	// maxAlignFailures in a row end the alignment: the cause is then not the single service, and
	// each further try could interrupt one that still runs.
	maxAlignFailures = 3
	// maxAlignedAddresses bounds the addresses that services are moved to within an hour.
	maxAlignedAddresses = 3
)

// resolverAlignment is what the alignment remembers. A restart loses it, and the next observations
// find the services that still hold an old address again.
type resolverAlignment struct {
	seen     string // the address the last observation read
	settled  string // the address with nothing left to do, whether aligned or given up
	target   string // the address the services are being moved to
	tries    map[string]int
	failures int         // in a row
	starts   []time.Time // when services were first moved to an address
}

// AlignBehindResolver moves at most one private service from an old address of the resolver to its
// current one, and waits for it. It runs on the worker, so no deployment is under way.
func (e *Engine) AlignBehindResolver(ctx context.Context) {
	if e.Driver == nil {
		return
	}
	a := &e.alignment
	vip, app, ok := e.Driver.ResolverVIP(ctx)
	if !ok || vip != a.seen {
		a.seen = vip // two observations in a row must read the same address
		return
	}
	if vip == a.settled || !e.Driver.ResolverServes(ctx, app) {
		return
	}
	if vip != a.target {
		a.target, a.tries, a.failures = vip, map[string]int{}, 0
	}
	drift, ok := e.Driver.ResolverDrift(ctx)
	if !ok {
		return
	}
	if len(drift.Wanted) == 0 || drift.Wanted[0] != vip {
		e.log().Warn("the resolver has a new address, but no resolver list can be made now; nothing is aligned", "address", vip, "why", deref(drift.Why))
		return
	}

	// Updating the deployer's own service would stop this process, so it has to know which it is.
	own := e.Driver.SelfServiceName(ctx)
	if own == "" {
		e.log().Warn("the deployer cannot tell its own service, so nothing is aligned to the resolver's new address", "address", vip)
		return
	}
	var open []swarm.ResolverServiceItem
	var left []string
	for _, item := range drift.Services {
		switch {
		case item.Verdict != "unreadable" && !e.Driver.HoldsOldResolver(item.Live, vip):
		case item.Service == own, "qits_"+item.Service == own, item.Verdict == "recreate", a.tries[item.Service] >= maxAlignTries:
			left = append(left, item.Service)
		default:
			open = append(open, item)
		}
	}
	if len(open) == 0 {
		a.settled = vip
		if len(left) > 0 {
			e.log().Warn("services keep an old address of the resolver until their next deployment; for the deployer that is its own", "address", vip, "services", left)
		} else {
			e.log().Info("every private service asks the resolver at its current address", "address", vip)
		}
		return
	}
	// The ones tried least first, so a failing service does not keep the others waiting.
	next := slices.MinFunc(open, func(x, y swarm.ResolverServiceItem) int {
		return cmp.Or(cmp.Compare(a.tries[x.Service], a.tries[y.Service]), strings.Compare(x.Service, y.Service))
	})
	if len(a.tries) == 0 {
		a.starts = slices.DeleteFunc(a.starts, func(t time.Time) bool { return time.Since(t) > time.Hour })
		if len(a.starts) >= maxAlignedAddresses {
			a.settled = vip
			e.log().Error(fmt.Sprintf("the resolver's address changed more than %d times within an hour, so no service is moved to %s: once it is stable, run `qits deployments resolver-drift align`", maxAlignedAddresses, vip))
			return
		}
		a.starts = append(a.starts, time.Now())
	}
	a.tries[next.Service]++
	if next.Verdict == "unreadable" {
		return
	}
	err := e.Driver.AlignResolver(ctx, next, drift.Wanted, e.resumeTimeout(ctx, next.Service))
	if ctx.Err() != nil {
		return
	}
	if err == nil {
		a.failures = 0
		e.log().Info("aligned a service to the resolver's new address", "service", next.Service, "address", vip, "left", len(open)-1)
		return
	}
	a.failures++
	e.log().Warn("could not align a service to the resolver's new address", "service", next.Service, "address", vip, "try", a.tries[next.Service], "error", err)
	if a.failures >= maxAlignFailures && len(open) > 1 {
		a.settled = vip
		e.log().Error(fmt.Sprintf("%d alignments in a row failed, so the other services keep the old address of the resolver: check qits-dns, then run `qits deployments resolver-drift align`", a.failures), "address", vip, "left", len(open))
	}
}
