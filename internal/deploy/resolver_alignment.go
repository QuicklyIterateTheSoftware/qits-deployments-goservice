package deploy

// After a new address of qits-dns (qits-4356, Java reapplyBehindPrivateEdge). Removing and creating
// qits-dns gives its service a new virtual IP, while the private services keep the old one as their
// first DNS server. Every observation compares the address with the one the services were aligned
// to, whatever changed it: a deployment, a rollback, or something before this process started.
//
// An alignment replaces the service's tasks, so only a service that swarm updates start-first is
// moved, and one per observation. Every other one gets the new address from its next deployment.
// A move is a deployment of the same version: nodes-control finds the present address for it.

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

const (
	// maxAlignTries bounds the alignments of one service for one address.
	maxAlignTries = 3
	// maxAlignFailures in a row pause the alignment: the cause is then not the single service. Until
	// one succeeds, each later check tries one service.
	maxAlignFailures = 3
	// maxAlignedAddresses bounds the addresses that services are moved to within an hour.
	maxAlignedAddresses = 3
	// alignCheckEvery is the time to the next check once there is nothing to do now.
	alignCheckEvery = 10 * time.Minute
)

// resolverAlignment is what the alignment remembers. A restart loses it, the tries and limits too,
// and the next observations find the services that still hold an old address again. That is accepted:
// only start-first services are touched, and those keep serving through a failed update.
type resolverAlignment struct {
	seen     string    // the address the last observation read
	target   string    // the address the services are being moved to
	rest     time.Time // no check of target before this
	named    bool      // the services left to their next deployment were logged for target
	tries    map[string]int
	failures int         // in a row
	starts   []time.Time // when services were first moved to an address
	under    alignmentMove
}

// alignmentMove is the last move, until its deployment has ended.
type alignmentMove struct{ service, deployment string }

// AlignBehindResolver moves at most one private service from an old address of the resolver to its
// current one. It runs on the worker, and not while Swarm watches a deployment, so none
// is under way.
func (e *Engine) AlignBehindResolver(ctx context.Context) {
	if e.Driver == nil || len(e.watches) > 0 {
		return
	}
	a := &e.alignment
	vip, app, ok := e.Driver.ResolverVIP(ctx)
	if !ok || vip != a.seen {
		a.seen = vip // two observations in a row must read the same address
		return
	}
	if (vip == a.target && time.Now().Before(a.rest)) || !e.Driver.ResolverServes(ctx, app) {
		return
	}
	if vip != a.target && a.under.service == "" {
		// An address that comes back starts afresh too: services were moved away from it.
		*a = resolverAlignment{seen: vip, target: vip, tries: map[string]int{}, starts: a.starts}
	}
	drift, ok := e.Driver.ResolverDrift(ctx)
	// One in another swarm asks at the first address of the shared network, which stays when qits-dns gets a new one.
	drift.Services = slices.DeleteFunc(drift.Services, func(i swarm.ResolverServiceItem) bool { return e.Driver.HomeOf(i.Service).Swarm != "" })
	if !ok || !e.settleAlignment(ctx, drift) {
		return
	}
	if len(drift.Wanted) == 0 || drift.Wanted[0] != vip {
		e.log().Warn("the resolver has a new address, but no resolver list can be made now; nothing is aligned", "address", vip, "why", deref(drift.Why))
		return
	}

	// Updating the deployer's own service would stop this process, so it has to know which it is.
	own, err := e.Driver.SelfServiceName(ctx)
	if own == "" {
		e.log().Warn("the deployer cannot tell its own service, so nothing is aligned to the resolver's new address", "address", vip, "error", err)
		return
	}
	var open []swarm.ResolverServiceItem
	var names, left []string // of open, and of those left to their next deployment
	unreadable := false
	for _, item := range drift.Services {
		if item.Verdict == "unreadable" {
			unreadable = true
			continue
		}
		if !e.Driver.HoldsOldResolver(item.Live, vip) {
			continue
		}
		// Swarm's own default is stop-first, so an order that is not set or not read is no start-first.
		order, _, _ := e.Driver.UpdateShape(ctx, item.Service)
		switch {
		case item.Service == own, "qits_"+item.Service == own, item.Verdict != "rolling", e.Driver.HomeOf(item.Service).State != homes.Nodes, order != spec.UpdateOrderStartFirst:
			left = append(left, item.Service)
		case a.tries[item.Service] < maxAlignTries:
			open, names = append(open, item), append(names, item.Service)
		}
	}
	if len(left) > 0 && !unreadable && !a.named {
		a.named = true
		e.log().Warn("services keep an old address of the resolver: their next deployment gives them the new one", "address", vip, "services", left)
	}
	if len(open) == 0 {
		// An update that still runs may yet be rolled back to the old address.
		if !unreadable && !slices.ContainsFunc(drift.Services, func(i swarm.ResolverServiceItem) bool { return e.Driver.MayBeUpdating(ctx, i.Service) }) {
			a.rest = time.Now().Add(alignCheckEvery)
		}
		return
	}
	if len(a.tries) == 0 {
		a.starts = slices.DeleteFunc(a.starts, func(t time.Time) bool { return time.Since(t) > time.Hour })
		if len(a.starts) >= maxAlignedAddresses {
			a.rest = a.starts[0].Add(time.Hour)
			e.log().Error(fmt.Sprintf("services were moved to %d addresses of the resolver within an hour, so none is moved to %s for now: the next deployment of each gives it the current address", maxAlignedAddresses, vip), "services", names, "until", a.rest)
			return
		}
	}
	// The ones tried least first, so a failing service does not keep the others waiting.
	slices.SortStableFunc(open, func(x, y swarm.ResolverServiceItem) int {
		return cmp.Compare(a.tries[x.Service], a.tries[y.Service])
	})
	for _, next := range open {
		if e.Driver.MayBeUpdating(ctx, next.Service) {
			continue // a later observation comes back to it
		}
		if len(a.tries) == 0 {
			a.starts = append(a.starts, time.Now())
		}
		a.tries[next.Service]++
		deployment, err := e.redeployAtNodes(ctx, e.Driver.HomeOf(next.Service))
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			e.alignmentFailed(next.Service, names, err.Error())
			return
		}
		a.under = alignmentMove{service: next.Service, deployment: deployment}
		return
	}
}

// settleAlignment takes what became of the last move, and reports whether the next one may begin.
func (e *Engine) settleAlignment(ctx context.Context, drift swarm.ResolverDriftDTO) bool {
	a := &e.alignment
	if a.under.service == "" {
		return true
	}
	row, err := store.New(e.Pool).GetDeploymentByID(ctx, a.under.deployment)
	switch {
	case err != nil && !errors.Is(err, pgx.ErrNoRows), err == nil && (row.Status == "QUEUED" || row.Status == "STARTING"):
		return false
	case err == nil && row.Status != "FAILED" && row.Status != "ROLLED_BACK":
		a.failures = 0
		e.log().Info("aligned a service to the resolver's new address", "service", a.under.service, "address", a.target)
		a.under = alignmentMove{}
		return true
	}
	var behind []string
	for _, item := range drift.Services {
		if e.Driver.HoldsOldResolver(item.Live, a.target) {
			behind = append(behind, item.Service)
		}
	}
	service := a.under.service
	a.under = alignmentMove{}
	e.alignmentFailed(service, behind, deref(row.Detail))
	return time.Now().After(a.rest)
}

// alignmentFailed counts a move that failed. behind are the services that keep the old address.
func (e *Engine) alignmentFailed(service string, behind []string, why string) {
	a := &e.alignment
	a.failures++
	e.log().Warn("could not align a service to the resolver's new address; its next deployment gives it too", "service", service, "address", a.target, "try", a.tries[service], "of", maxAlignTries, "error", why)
	if a.failures >= maxAlignFailures {
		a.rest = time.Now().Add(alignCheckEvery)
	}
	if a.failures == maxAlignFailures {
		e.log().Error(fmt.Sprintf("%d alignments in a row failed, so services keep an old address of the resolver: check qits-dns; the next deployment of each gives it the new address", a.failures), "address", a.target, "services", behind)
	}
}
