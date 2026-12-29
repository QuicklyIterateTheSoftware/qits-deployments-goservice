package deploy

// qits-5570: once the new version of a service is healthy, docker watches it for swarm.Config.UpdateMonitor
// and rolls it back when it ends in that time. The worker does not wait for that: it starts the next
// deployment, and settles the watched one, whose row is STARTING until then, when docker has its verdict.
// So one deployment starts at a time, and everything but the waiting itself stays on the worker.
//
// The worker does wait where the two could touch each other: see makeWay for the deployment that begins
// and neededFor for the one that is healthy.

import (
	"context"
	"net/url"
	"slices"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

// maxWatched is how many deployments are watched while the next one starts. Each may still have its old
// container beside the new one, for as long as that takes to stop, so with the one that starts three
// services run twice. The three largest of the platform may use 3 GiB in all (qits-stt 1.5, qits-release and
// qits-projects 0.75 each); its node has 15 GiB, of which 10 were free on 2026-12-27. A third
// one would save about 20 s in a wave of 25 deployments, as most of its time are those that all wait for.
const maxWatched = 2

// watch is a deployment whose new version is healthy, or about to be, and that docker has no verdict on.
type watch struct {
	environmentID, app string
	verdict            swarm.ConvergeResult       // set before it is sent to Engine.ended
	settle             func(swarm.ConvergeResult) // run by the worker, once
}

// converge waits for docker's verdict on the update of s, and settles other deployments meanwhile. With
// beside it waits only until the new version is healthy: when docker watches it then, it returns the watch,
// whose settle the caller sets.
func (e *Engine) converge(ctx context.Context, s swarm.ServiceSpec, timeout time.Duration, beside bool) (swarm.ConvergeResult, *watch) {
	w := &watch{environmentID: s.EnvironmentID, app: s.ApplicationName}
	healthy := make(chan struct{})
	var onHealthy func()
	if beside {
		onHealthy = func() { close(healthy) }
	}
	go func() {
		w.verdict = e.Driver.AwaitWatched(ctx, s, timeout, onHealthy) // ends with ctx
		e.ended <- w
	}()
	for {
		select {
		case <-healthy:
			e.watches = append(e.watches, w)
			return swarm.ConvergeResult{}, w
		case other := <-e.ended:
			if other == w {
				return w.verdict, nil
			}
			e.settleWatch(other)
		}
	}
}

func (e *Engine) settleWatch(w *watch) {
	e.watches = slices.DeleteFunc(e.watches, func(o *watch) bool { return o == w })
	w.settle(w.verdict)
}

// settleEnded settles what docker has a verdict on by now.
func (e *Engine) settleEnded() {
	for {
		select {
		case w := <-e.ended:
			e.settleWatch(w)
		default:
			return
		}
	}
}

// settleWatches waits until no watched deployment is left that which picks.
func (e *Engine) settleWatches(which func(*watch) bool) {
	for slices.ContainsFunc(e.watches, which) {
		e.settleWatch(<-e.ended)
	}
}

func (e *Engine) settlePlace(ctx context.Context, environmentID, app string) {
	e.flushSettlementsWhere(ctx, func(p pendingSettlement) bool {
		return p.environmentID == environmentID && p.app == app
	})
	e.settleWatches(func(w *watch) bool { return w.environmentID == environmentID && w.app == app })
	e.settleVerdicts(ctx)
}

func (e *Engine) watched(environmentID, app string) bool {
	return slices.ContainsFunc(e.watches, func(w *watch) bool { return w.environmentID == environmentID && w.app == app })
}

// EnqueueAlone is Enqueue for an operation that must not run while a deployment is being watched.
func (e *Engine) EnqueueAlone(fn func(context.Context)) {
	e.Enqueue(func(ctx context.Context) {
		e.flushSettlements(ctx)
		e.settleWatches(func(*watch) bool { return true })
		e.settleVerdicts(ctx)
		if !stopping(ctx) {
			fn(ctx)
		}
	})
}

// makeWay waits, before a deployment begins, for the watched ones that must be settled first:
//   - one of the same application, or of one whose name or host it takes over;
//   - one with public endpoints or ports, when it has some too: who has which is decided by what is ACTIVE;
//   - every one, when it is this deployer, whose update ends the process, or the resolver; when its update
//     stops something that others need, for which docker would roll a watched one back; and when it holds
//     the public name, since it is handed what the others claim there;
//   - any, while there are more than maxWatched.
//
// It also announces what is still to be announced, so that nothing older is heard after this deployment.
func (e *Engine) makeWay(ctx context.Context, app string, tier store.PdEnvironment, projectNamed, version string, s spec.Spec) {
	defer e.settleVerdicts(ctx)
	if !e.hasPendingSettlements() {
		e.settleEnded()
		if len(e.watches) == 0 && !e.hasPendingSettlements() {
			return
		}
	}
	alone := s.PublicName
	if !alone {
		own, err := e.isOwnService(ctx, domain.WireAlias(tier.Name, app))
		alone = own || err != nil
	}
	if !alone {
		project, _ := e.projectOf(ctx, projectNamed, app, tier.ID) // without it the deployment is refused
		alone = e.isResolver(app, s) || s.UpdateOrder == spec.UpdateOrderStopFirst && e.neededFor(app, tier, project, s) != ""
	}
	public := e.hasEndpoints(ctx, tier.ID, app, version, s)
	matches := func(environmentID, targetApp string) bool {
		if alone {
			return true
		}
		if environmentID != tier.ID {
			return false
		}
		return targetApp == app || targetApp == s.RenamedFrom || targetApp == s.TakesHostFrom ||
			public && e.hasEndpoints(ctx, tier.ID, targetApp, "", spec.Spec{})
	}
	flush := func() {
		e.flushSettlementsWhere(ctx, func(p pendingSettlement) bool { return matches(p.environmentID, p.app) })
	}
	flush()
	e.settleEnded()
	e.settleWatches(func(w *watch) bool {
		return len(e.watches) > maxWatched || matches(w.environmentID, w.app)
	})
	flush() // postgres may not have answered for one that was settled just now
}

func (e *Engine) isResolver(app string, s spec.Spec) bool {
	return s.DNSResolver || e.Driver != nil && e.Driver.IsResolver(app)
}

// hasEndpoints counts what a watched deployment declares too, since that is stored before it begins.
func (e *Engine) hasEndpoints(ctx context.Context, environmentID, app, version string, s spec.Spec) bool {
	if e.Endpoints == nil || len(s.Publishes) > 0 {
		return len(s.Publishes) > 0
	}
	has, err := e.Endpoints.HasAny(ctx, environmentID, app, version)
	return has || err != nil
}

// neededFor is what other services need this one for while they start, or this deployer while it starts
// them; "" for nothing. The next deployment waits until such a one is settled. Its deployments.yml says it,
// or that it serves an address this deployer itself calls for a deployment or hands to services as a
// resource. Only the database server has neither and is known by its name.
func (e *Engine) neededFor(app string, tier store.PdEnvironment, project domain.Project, s spec.Spec) string {
	switch {
	case e.isResolver(app, s):
		return "names"
	case s.PublicIngress:
		return "the public hosts"
	case len(s.Publishes) > 0:
		return "the way in from outside the swarm" // qits-gateway
	case app == resources.PrivatePostgresApp:
		return "databases"
	}
	if host := project.Host(tier.Name, browserHostOf(app, s), e.PlatformDomain); host != "" && slices.Contains(e.calledHosts(), host) {
		return "https://" + host
	}
	return ""
}

// calledHosts are the hosts of the registry, of qits-idp, of the git host, of qits-projects, of
// qits-certificates and, while it has a service, of nodes-control.
func (e *Engine) calledHosts() []string {
	var hosts []string
	if registry, err := domain.RegistryHost(e.PlatformDomain); err == nil {
		hosts = append(hosts, registry)
	}
	var urls []string
	if idp, err := domain.IdpURL(e.PlatformDomain); err == nil {
		urls = append(urls, idp)
	}
	if e.GitHost != nil {
		urls = append(urls, e.GitHost.BaseURL)
	}
	if e.Projects != nil {
		urls = append(urls, e.Projects.BaseURL)
	}
	if e.Certs != nil && e.Certs.Client != nil {
		urls = append(urls, e.Certs.Client.PublicCertURL)
	}
	if e.Driver != nil && e.Driver.Nodes != nil && len(e.Driver.Nodes.Homes.Away()) > 0 {
		urls = append(urls, e.Driver.Nodes.Client.BaseURL)
	}
	for _, raw := range urls {
		if u, err := url.Parse(raw); err == nil && u.Hostname() != "" {
			hosts = append(hosts, u.Hostname())
		}
	}
	return hosts
}

// keepsHost reports whether a deployment leaves the application's host as it is. One that takes or gives up
// a host, also by a move to another project, is settled before the next begins, which may take that host and
// would keep it after a rollback.
func (e *Engine) keepsHost(ctx context.Context, app, environmentID, deploymentID, host string, project domain.Project) bool {
	before, err := e.lastActive(ctx, app, environmentID, deploymentID)
	if err != nil || before == nil || deref(before.BrowserHost) != host {
		return false
	}
	was, err := e.projectOfRow(ctx, *before)
	return err == nil && was.Slug == project.Slug
}
