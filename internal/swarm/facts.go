package swarm

// What runs in the swarms, as nodes-control says it (qits-5768): this service has no access to Docker. The acting
// manager of each reports what Swarm has every few seconds, and nodes-control says when it last did (contract, 16.3).
//
// What is not known is never taken for "there is none": a report that is too old, a service whose facts are
// missing, and a nodes-control that does not answer are all an error or a false here. Nothing is changed or
// removed on such an answer. It is asked again.
//
// A service runs in the platform's own swarm, or in the one that its home names (qits-5935). What cannot be read of
// that one makes only the services there unknown.

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

// factsHold is how old a report of the acting manager may be. It reports every few seconds.
const factsHold = time.Minute

// facts are what one look at nodes-control said: of the platform's own swarm, and of each other one that a home names.
type facts struct {
	place
	others map[string]*place // by the id of the swarm
	// last are the services of the platform's own swarm as they were said last, while it is silent.
	last map[string]fact
}

// place is a swarm and what runs there.
type place struct {
	swarm    nodescontrol.Swarm
	services map[string]fact // by name in Docker
	silent   error           // why it is not known what runs there; services are then what was said last
}

// fact is what is known of one service.
type fact struct {
	name string
	// svc is the service at nodes-control. It is nil for one that nodes-control does not have.
	svc *nodescontrol.Service
	// orphan says that the service has the label of nodes-control, which has no request for it, as after it lost
	// its database. Nothing else is known of it.
	orphan bool
	live   *nodescontrol.Live // nil while it is not known
	// application is what nodes-control says of one that it does not have: <environment id>:<name>.
	application string
}

// has reports whether nodes-control writes the service.
func (f fact) has() bool { return f.svc != nil || f.orphan }

// leaves reports whether the service is being removed, and Swarm does not show it any more. Its name stays taken until
// its tasks have ended.
func (f fact) leaves() bool { return f.live == nil && f.svc != nil && f.svc.Wanted == "ended" }

func (f fact) labels() map[string]string {
	if f.live == nil {
		return nil
	}
	if f.live.Labels == nil {
		return map[string]string{}
	}
	return f.live.Labels
}

// notThere are the states of a service at nodes-control that Swarm has not, while live is null.
func notThere(s nodescontrol.Service) bool {
	switch s.State {
	case nodescontrol.StateGone:
		return true
	case "waiting", "pulling":
		return s.Generation <= 1 && (s.Result == nil || s.Result.Operation == nodescontrol.OperationDeploy)
	}
	// A first definition that failed before Swarm had the service.
	return s.Generation <= 1 && s.Result != nil && s.Result.Operation == nodescontrol.OperationDeploy && s.Result.Outcome == nodescontrol.OutcomeFailed
}

// lookup is one question for what runs.
type lookup struct {
	after int64         // how many changes this process had asked for when it began
	done  chan struct{} // closed when it has ended, and the rest is set
	at    time.Time
	facts *facts
	err   error
}

// look asks nodes-control once what runs. An error means that it is not known for the platform's own swarm. There may
// be facts all the same, of other ones: lookAt has those. An answer is used again for Pace.Fresh, which is less than it
// may be old anyway, unless this process has asked for a change since. That there was none is remembered for
// Pace.Failed, so that who asks for many services does not wait for each. Who asks at the same moment shares one
// question, which goes on when one of them leaves.
func (d *Driver) look(ctx context.Context) (*facts, error) {
	n := d.Nodes
	if !d.HasNodes() {
		return nil, notKnown{errors.New("nodes-control is not configured, so it is not known what runs")}
	}
	n.lookMu.Lock()
	changes := n.changes.Load()
	l := n.looked
	switch {
	case l != nil && l.err != nil && (l.facts == nil || l.after == changes) && time.Since(l.at) < n.Pace.Failed:
	case l != nil && l.err == nil && l.after == changes && time.Since(l.at) < n.Pace.Fresh:
	case n.looking != nil && n.looking.after == changes:
		l = n.looking
	default:
		l = &lookup{after: changes, done: make(chan struct{})}
		n.looking = l
		go d.lookUp(context.WithoutCancel(ctx), l)
	}
	n.lookMu.Unlock()
	select {
	case <-l.done:
		return l.facts, l.err
	case <-ctx.Done():
		return nil, notKnown{ctx.Err()}
	}
}

// lookUp gets the answer of l. Each of its calls has a time limit of its own.
func (d *Driver) lookUp(ctx context.Context, l *lookup) {
	n := d.Nodes
	f, err := d.lookNow(ctx)
	n.lookMu.Lock()
	defer n.lookMu.Unlock()
	defer close(l.done)
	l.facts = f
	if l.at = time.Now(); err != nil {
		l.err = notKnown{fmt.Errorf("it is not known what runs: %w", err)}
	}
	if n.looking != l {
		return // a change was asked for since, and a later question is under way or has its answer
	}
	n.looked, n.looking = l, nil
	if f != nil {
		d.tellOfSilent(f.others)
	}
	if err == nil {
		if n.blindTold {
			d.log().Info("it is known again what runs", "after", time.Since(n.blindSince).Round(time.Second).String())
		}
		n.blindSince, n.blindTold = time.Time{}, false
		return
	}
	if n.blindSince.IsZero() {
		n.blindSince = time.Now()
	}
	if !n.blindTold && time.Since(n.blindSince) > n.Pace.Away {
		n.blindTold = true
		d.log().Warn("it is not known what runs, so nothing is concluded, changed or removed until it is; it is asked again", "since", n.blindSince.UTC(), "error", err)
	}
}

// silence is since when another swarm than the platform's own says nothing, and whether that was told.
type silence struct {
	since time.Time
	told  bool
}

// tellOfSilent says once of each other swarm that it has said nothing for long, and once that it does again. The
// caller holds lookMu.
func (d *Driver) tellOfSilent(others map[string]*place) {
	n := d.Nodes
	for id, p := range others {
		was, silent := n.silent[id]
		switch {
		case p.silent == nil && was.told:
			d.log().Info("it is known again what runs in a swarm", "swarm", id, "node", p.swarm.NodeName(), "after", time.Since(was.since).Round(time.Second).String())
			fallthrough
		case p.silent == nil:
			delete(n.silent, id)
			continue
		case !silent:
			was.since = time.Now()
		}
		if !was.told && time.Since(was.since) > n.Pace.Away {
			was.told = true
			d.log().Warn("it is not known what runs in a swarm, so its services stay as they are and their deployments wait; those elsewhere go on, and it is asked again",
				"swarm", id, "node", p.swarm.NodeName(), "since", was.since.UTC(), "error", p.silent)
		}
		if n.silent == nil {
			n.silent = map[string]silence{}
		}
		n.silent[id] = was
	}
}

// silentSwarm is the error for a service in another swarm than the platform's own, of which it is not known what runs
// there. nodes-control itself answers, so nobody waits on the worker for the swarm.
type silentSwarm struct{ notKnown }

func isSilentSwarm(err error) bool {
	var s silentSwarm
	return errors.As(err, &s)
}

// elsewhere reports whether a service is at home in another swarm than own, the platform's.
func (d *Driver) elsewhere(service, own string) bool {
	id := d.Nodes.Homes.Of(service).Swarm
	return id != "" && id != own
}

// placeOf is where a service runs, or would, and what is known there. all and err are the answer of look.
func (d *Driver) placeOf(all *facts, err error, service string) (*place, error) {
	switch {
	case all == nil:
		return nil, err
	case !d.elsewhere(service, all.swarm.ID):
		return &all.place, err
	}
	id := d.Nodes.Homes.Of(service).Swarm
	p := all.others[id]
	if p == nil {
		return nil, silentSwarm{notKnown{fmt.Errorf("it is not known yet what runs in the swarm %s", id)}}
	}
	if p.silent != nil {
		return nil, silentSwarm{notKnown{fmt.Errorf("it is not known what runs in the swarm of %s, %s: %w", service, cmp.Or(p.swarm.NodeName(), id), p.silent)}}
	}
	return p, nil
}

// lookAt is look for one service: the swarm where it runs, or would.
func (d *Driver) lookAt(ctx context.Context, service string) (*place, error) {
	all, err := d.look(ctx)
	return d.placeOf(all, err, service)
}

// lookPatiently is look and lookAt for the deploy worker, which waits a little for nodes-control rather than to begin
// again. It does not wait for another swarm than the platform's own, nor for that one with a service of another. When
// all has nothing of the platform's own swarm, that is because it is not known.
func (d *Driver) lookPatiently(ctx context.Context, service string) (all *facts, p *place, err error) {
	if !d.HasNodes() {
		_, err = d.look(ctx)
		return nil, nil, err
	}
	err = d.ask(ctx, d.Nodes.Pace, func() (err error) {
		if all, err = d.look(ctx); all != nil && d.elsewhere(service, all.swarm.ID) {
			return nil
		}
		return err
	})
	if err != nil {
		return nil, nil, err
	}
	p, err = d.placeOf(all, nil, service)
	return all, p, err
}

// says is nil when the acting manager of a swarm has said lately what runs there. now is the clock of nodes-control.
func says(swarm nodescontrol.Swarm, now time.Time) error {
	switch {
	case swarm.LiveAt == nil && !slices.Contains(swarm.Abilities, nodescontrol.AbilityLive):
		return errors.New("the agent of the acting manager is too old to say what runs: it has to be updated")
	case swarm.LiveAt == nil:
		return errors.New("the acting manager has not said yet what runs")
	case now.Sub(*swarm.LiveAt) > factsHold:
		return fmt.Errorf("the acting manager last said what runs at %s", swarm.LiveAt.UTC().Format(time.RFC3339))
	}
	return nil
}

// lookNow makes the same calls for one swarm as for several.
func (d *Driver) lookNow(ctx context.Context) (*facts, error) {
	n := d.Nodes
	swarms, now, err := n.Client.Swarms(ctx)
	if err != nil {
		return nil, err
	}
	swarm, err := d.findSwarm(ctx, swarms)
	if err != nil {
		return nil, err
	}
	f := &facts{place: place{swarm: swarm, silent: says(swarm, now)}, others: map[string]*place{}}
	ids := []string{swarm.ID}
	for _, h := range n.Homes.All() {
		if h.Swarm == "" || slices.Contains(ids, h.Swarm) {
			continue
		}
		ids = append(ids, h.Swarm)
		p := &place{swarm: nodescontrol.Swarm{ID: h.Swarm}, silent: errors.New("nodes-control does not know this swarm")}
		if i := slices.IndexFunc(swarms, func(s nodescontrol.Swarm) bool { return s.ID == h.Swarm }); i >= 0 {
			p.swarm, p.silent = swarms[i], says(swarms[i], now)
		}
		f.others[h.Swarm] = p
	}
	if f.silent != nil && len(f.others) == 0 {
		return nil, f.silent
	}
	services, err := n.Client.Services(ctx, ids...)
	if err != nil {
		return nil, err
	}
	f.gather(services)
	for _, p := range f.others {
		p.gather(services)
	}
	known := map[string]bool{}
	for _, s := range services {
		known[s.ID] = true
	}
	lost := func(h homes.Home) bool { return h.ID != "" && !known[h.ID] && h.State != homes.TakingOver }
	if slices.ContainsFunc(n.Homes.Away(), lost) {
		orphans, err := n.Client.OrphanServices(ctx)
		if err != nil {
			return nil, err
		}
		for _, h := range n.Homes.Away() {
			name, orphan := orphans[h.ID]
			if !orphan || known[h.ID] {
				continue
			}
			p := &f.place
			if other := f.others[h.Swarm]; other != nil {
				p = other
			}
			if _, there := p.services[name]; !there {
				p.services[name] = fact{name: name, orphan: true}
			}
		}
	}
	if f.silent != nil {
		f.last, f.services = f.services, nil // nobody may read them by mistake
	}
	return f, f.silent
}

// gather sets what runs in p, of all services that nodes-control has.
func (p *place) gather(services []nodescontrol.Service) {
	p.services = map[string]fact{}
	for _, u := range p.swarm.Unmanaged {
		p.services[u.Name] = fact{name: u.Name, live: u.Live, application: u.Application}
	}
	for i := range services {
		s := &services[i]
		if s.Swarm != p.swarm.ID || s.Name == nil || s.Live == nil && notThere(*s) {
			continue // one without a name is being taken over
		}
		if _, there := p.services[*s.Name]; there && s.State == nodescontrol.StateGone {
			continue // it runs without the label of nodes-control
		}
		p.services[*s.Name] = fact{name: *s.Name, svc: s, live: s.Live}
	}
}

// listed is a service of the platform. dark says that the swarm that it runs in is another one than the platform's own
// and silent: the fact is then what was said last, and it is not even known whether the service is there.
type listed struct {
	fact
	dark bool
}

// list are the services of the platform by name: those in its own swarm, and in another one those that are at home there.
// What else runs there is not this deployer's. So is a service in the platform's own swarm whose namesake is at home
// elsewhere: it is seen again once that one has no home any more.
func (d *Driver) list(all *facts) []listed {
	var out []listed
	for name, f := range all.services {
		if !d.elsewhere(name, all.swarm.ID) {
			out = append(out, listed{fact: f})
		}
	}
	for _, h := range d.Nodes.Homes.All() {
		if !d.elsewhere(h.Service, all.swarm.ID) {
			continue
		}
		p, err := d.placeOf(all, nil, h.Service)
		if err != nil {
			f := fact{name: h.Service}
			if silent := all.others[h.Swarm]; silent != nil {
				if last, said := silent.services[h.Service]; said {
					f = last
				}
			}
			out = append(out, listed{fact: f, dark: true})
		} else if f, there := p.services[h.Service]; there {
			out = append(out, listed{fact: f})
		}
	}
	slices.SortFunc(out, func(a, b listed) int { return strings.Compare(a.name, b.name) })
	return out
}

// NodesOf says the node in whose swarm a service runs, "" while that is not known. A silent swarm has it too. It asks
// nodes-control once for all.
func (d *Driver) NodesOf(ctx context.Context) func(service string) string {
	all, _ := d.look(ctx)
	return func(service string) string {
		if all == nil {
			return ""
		}
		if !d.elsewhere(service, all.swarm.ID) {
			return all.swarm.NodeName()
		}
		if p := all.others[d.Nodes.Homes.Of(service).Swarm]; p != nil {
			return p.swarm.NodeName()
		}
		return ""
	}
}

// StorageOf reports each service's stateful storage layout ("docker-volume", "directory", or "")
// and any Docker named volumes still mounted by its live tasks. It reads the cached look snapshot
// without extra calls to nodes-control.
func (d *Driver) StorageOf(ctx context.Context) func(service string) (storage string, unmovedVolumes []string) {
	all, _ := d.look(ctx)
	return func(service string) (string, []string) {
		if all == nil {
			return "", nil
		}
		p := &all.place
		if d.elsewhere(service, all.swarm.ID) {
			p = all.others[d.Nodes.Homes.Of(service).Swarm]
		}
		if p == nil {
			return "", nil
		}
		f, there := p.services[service]
		if !there {
			return "", nil
		}
		var volumes []string
		hasDir := false
		if f.live != nil {
			for _, m := range f.live.Mounts {
				switch m.Type {
				case "volume":
					if m.Source != "" {
						volumes = append(volumes, m.Source)
					}
				case "bind":
					if strings.HasPrefix(m.Source, "/srv/") {
						hasDir = true
					}
				}
			}
		}
		if f.svc != nil && len(f.svc.Directories) > 0 {
			hasDir = true
		}
		slices.Sort(volumes)
		volumes = slices.Compact(volumes)
		if len(volumes) > 0 {
			return "docker-volume", volumes
		}
		if hasDir {
			return "directory", nil
		}
		return "", nil
	}
}

// swarmID is how nodes-control knows the platform's own swarm.
func (d *Driver) swarmID(ctx context.Context) (string, error) {
	n := d.Nodes
	if n == nil {
		return "", errors.New("nodes-control is not configured")
	}
	n.mu.Lock()
	known := cmp.Or(n.Swarm, n.seen)
	n.mu.Unlock()
	if known != "" {
		return known, nil
	}
	var swarm nodescontrol.Swarm
	err := d.ask(ctx, n.Pace, func() error {
		swarms, _, err := n.Client.Swarms(ctx)
		if err == nil {
			swarm, err = d.findSwarm(ctx, swarms)
		}
		return err
	})
	if err != nil {
		return "", notKnown{err}
	}
	return swarm.ID, nil
}

// swarmIDOf is how nodes-control knows the swarm that a service runs in, or would.
func (d *Driver) swarmIDOf(ctx context.Context, service string) (string, error) {
	if d.Nodes != nil {
		if id := d.Nodes.Homes.Of(service).Swarm; id != "" {
			return id, nil
		}
	}
	return d.swarmID(ctx)
}

// findSwarm is the platform's own swarm: the one that is set, else the only one. Of several it is the one
// with a service that is at home there by this deployer's own table, as one whose home names no swarm, else the one with this deployer's own service. Another
// platform may have a service of that name, so two of them are no answer.
func (d *Driver) findSwarm(ctx context.Context, swarms []nodescontrol.Swarm) (none nodescontrol.Swarm, _ error) {
	n := d.Nodes
	n.mu.Lock()
	want := cmp.Or(n.Swarm, n.seen)
	n.mu.Unlock()
	if want == "" && len(swarms) == 1 {
		want = swarms[0].ID
	}
	if want == "" {
		var byHome, byName, byHand []string
		away := slices.DeleteFunc(n.Homes.Away(), func(h homes.Home) bool { return h.Swarm != "" })
		for _, s := range swarms {
			services, err := n.Client.Services(ctx, s.ID)
			if err != nil {
				return none, err
			}
			if slices.ContainsFunc(services, func(v nodescontrol.Service) bool {
				return slices.ContainsFunc(away, func(h homes.Home) bool { return h.ID == v.ID })
			}) {
				byHome = append(byHome, s.ID)
			}
			if slices.ContainsFunc(services, func(v nodescontrol.Service) bool { return v.Name != nil && d.isOwnName(*v.Name) }) {
				byName = append(byName, s.ID)
			}
			if slices.ContainsFunc(s.Unmanaged, func(u nodescontrol.UnmanagedService) bool { return d.isOwnName(u.Name) }) {
				byHand = append(byHand, s.ID)
			}
		}
		for _, found := range [][]string{byHome, byName, byHand} {
			if len(found) == 1 {
				want = found[0]
			}
			if len(found) > 0 {
				break
			}
		}
	}
	if want == "" {
		return none, fmt.Errorf("nodes-control has %d swarms, and which is this one is not known: set QITS_DEPLOYMENTS_NODES_SWARM", len(swarms))
	}
	i := slices.IndexFunc(swarms, func(s nodescontrol.Swarm) bool { return s.ID == want })
	if i < 0 {
		return none, fmt.Errorf("nodes-control does not know the swarm %s", want)
	}
	n.mu.Lock()
	n.seen = want
	n.mu.Unlock()
	return swarms[i], nil
}

// AwaitLive waits until the swarm shows a deployment as the one of its service, which it does a moment after
// nodes-control has the result. False when it does not.
func (d *Driver) AwaitLive(ctx context.Context, service, deployment string) bool {
	if !d.HasNodes() {
		return false
	}
	is := func(f fact, _ bool) bool { return f.labels()[domain.LabelDeployment] == deployment }
	f, there, err := d.settled(ctx, d.LiveName(ctx, service), is)
	return err == nil && is(f, there)
}

// CompareSecrets are the secrets that s would change on its live service, by name. Nobody says their values.
func (d *Driver) CompareSecrets(ctx context.Context, s ServiceSpec) (map[string]bool, error) {
	c, err := d.Compare(ctx, s)
	if err != nil {
		return nil, err
	}
	if c.Found == nil {
		return nil, notKnown{errors.New("nodes-control has no comparison")}
	}
	out := map[string]bool{}
	for _, ch := range c.Changes {
		if ch.Field == "secrets" && ch.Name != nil {
			out[*ch.Name] = true
		}
	}
	return out, nil
}

// changed has the next look ask again, since this process asked for a change.
func (d *Driver) changed() { d.Nodes.changes.Add(1) }

// find is what is known of the service of exactly this name, where it runs.
func (d *Driver) find(ctx context.Context, name string) (f fact, there bool, err error) {
	p, err := d.lookAt(ctx, name)
	if err != nil {
		return fact{}, false, err
	}
	f, there = p.services[name]
	return f, there, nil
}

// findLive is find for the service or its hand-started copy, when only that is there.
func (d *Driver) findLive(ctx context.Context, name string) (f fact, there bool, err error) {
	all, lookErr := d.look(ctx) // one for both: the copy may go while its successor comes
	p, err := d.placeOf(all, lookErr, name)
	if err != nil {
		return fact{}, false, err
	}
	if f, there = p.services[name]; there && !f.leaves() {
		return f, true, nil
	}
	if p, err = d.placeOf(all, lookErr, copyOf(name)); err != nil {
		return fact{}, false, err
	}
	if twin, has := p.services[copyOf(name)]; has {
		return twin, true, nil
	}
	return f, there, nil
}

// serviceMissing reports whether it is known that there is no service of exactly this name.
func (d *Driver) serviceMissing(ctx context.Context, name string) bool {
	_, there, err := d.find(ctx, name)
	return err == nil && !there
}

// ServiceGone reports whether it is known that there is no service name, nor its hand-started copy.
func (d *Driver) ServiceGone(ctx context.Context, name string) bool {
	_, there, err := d.findLive(ctx, name)
	return err == nil && !there
}

// LiveName is the name that Docker has a service under: name, or that of its hand-started copy when only that exists.
func (d *Driver) LiveName(ctx context.Context, name string) string {
	if f, there, err := d.findLive(ctx, name); err == nil && there {
		return f.name
	}
	return name
}

// LabelledServices are all services with their labels, by name. False while they are not known in full: one that is
// left out looks removed, and its certificate unused. It is for who needs every service of the platform. ServicesInReach
// is for who can do without those of a silent swarm, and KnownServices for who looks for one.
func (d *Driver) LabelledServices(ctx context.Context) ([]domain.LabelledService, bool) {
	known, dark, ok := d.ServicesInReach(ctx)
	if len(dark) > 0 {
		d.log().Warn("what a service has is not known, so nothing is concluded from the list of services", "service", domain.UnknownNames(dark))
		return nil, false
	}
	return known, ok
}

// ServicesInReach are the services with their labels, by name, and apart from them those in a swarm that says nothing:
// none of these may be taken for removed. False while it is not known which services there are, or what one has in a
// swarm that does answer.
func (d *Driver) ServicesInReach(ctx context.Context) (known []domain.LabelledService, dark []domain.UnknownService, ok bool) {
	known, unknown, ok := d.KnownServices(ctx)
	if !ok {
		return nil, nil, false
	}
	near := slices.DeleteFunc(slices.Clone(unknown), func(u domain.UnknownService) bool { return u.Dark })
	if len(near) > 0 {
		d.log().Warn("what a service has is not known, so nothing is concluded from the list of services", "service", domain.UnknownNames(near))
		return nil, nil, false
	}
	return known, unknown, true
}

// InReach is a driver whose list leaves out the services of a silent swarm. It is for who looks at each service for
// itself, and concludes nothing from one that is missing.
type InReach struct{ *Driver }

// LabelledServices are the known ones of ServicesInReach.
func (r InReach) LabelledServices(ctx context.Context) ([]domain.LabelledService, bool) {
	known, _, ok := r.ServicesInReach(ctx)
	return known, ok
}

// LastSaid is ServicesInReach with the services of a silent swarm as they were last: only this deployer changes their
// labels, and not while the swarm is silent. unsaid are those of which nothing was ever said. It is for who asks what is
// taken already, such as a host.
func (d *Driver) LastSaid(ctx context.Context) (said []domain.LabelledService, unsaid []domain.UnknownService, ok bool) {
	if all, err := d.look(ctx); err != nil && all != nil {
		said, unsaid = d.lastSaidOfAll(all)
		return said, unsaid, true
	}
	said, dark, ok := d.ServicesInReach(ctx)
	if !ok || len(dark) == 0 {
		return said, nil, ok
	}
	all, err := d.look(ctx)
	if err != nil {
		return nil, nil, false
	}
	last := map[string]fact{}
	for _, f := range d.list(all) {
		last[f.name] = f.fact
	}
	for _, u := range dark {
		if f := last[u.Service]; f.live != nil {
			said = append(said, domain.LabelledService{Service: f.name, Labels: f.labels()})
		} else {
			unsaid = append(unsaid, u)
		}
	}
	slices.SortFunc(said, func(a, b domain.LabelledService) int { return strings.Compare(a.Service, b.Service) })
	return said, unsaid, true
}

// lastSaidOfAll is LastSaid while the platform's own swarm is silent, and with it maybe others.
func (d *Driver) lastSaidOfAll(all *facts) (said []domain.LabelledService, unsaid []domain.UnknownService) {
	list := d.list(all) // has only those elsewhere
	listed := map[string]bool{}
	for _, f := range list {
		listed[f.name] = true
	}
	add := func(f fact) {
		switch {
		case f.svc != nil && f.svc.Consumer != nodescontrol.Consumer || f.leaves():
		case f.live == nil:
			unsaid = append(unsaid, d.unknown(f))
		default:
			said = append(said, domain.LabelledService{Service: f.name, Labels: f.labels()})
		}
	}
	for _, f := range list {
		add(f.fact)
	}
	for name, f := range all.last {
		if !d.elsewhere(name, all.swarm.ID) {
			listed[name] = true
			add(f)
		}
	}
	for _, h := range d.Nodes.Homes.Away() {
		if !listed[h.Service] && !d.elsewhere(h.Service, all.swarm.ID) {
			unsaid = append(unsaid, d.unknown(fact{name: h.Service}))
		}
	}
	slices.SortFunc(said, func(a, b domain.LabelledService) int { return strings.Compare(a.Service, b.Service) })
	slices.SortFunc(unsaid, func(a, b domain.UnknownService) int { return strings.Compare(a.Service, b.Service) })
	return said, unsaid
}

// KnownServices are the services with their labels, by name, and those that are there and of which that is not known,
// with all that are at home in a silent swarm. None of the latter may be taken for removed. False while it is not known
// which services there are.
func (d *Driver) KnownServices(ctx context.Context) (known []domain.LabelledService, unknown []domain.UnknownService, ok bool) {
	all, err := d.look(ctx)
	if err != nil {
		d.log().Debug("the services are not known", "error", err)
		return nil, nil, false
	}
	known = make([]domain.LabelledService, 0, len(all.services))
	for _, f := range d.list(all) {
		switch {
		case f.dark:
			u := d.unknown(f.fact)
			u.Dark = true
			unknown = append(unknown, u)
		case f.svc != nil && f.svc.Consumer != nodescontrol.Consumer || f.leaves():
		case f.live == nil:
			unknown = append(unknown, d.unknown(f.fact))
		default:
			known = append(known, domain.LabelledService{Service: f.name, Labels: f.labels()})
		}
	}
	return known, unknown, true
}

func (d *Driver) unknown(f fact) domain.UnknownService {
	return domain.UnknownService{Service: f.name, Application: cmp.Or(d.Nodes.Homes.Of(f.name).Application, f.application)}
}

// serviceLabels are the labels of a service. False while they are not known.
func (d *Driver) serviceLabels(ctx context.Context, service string) (map[string]string, bool) {
	f, there, err := d.find(ctx, service)
	return f.labels(), err == nil && there && f.live != nil
}

// NotAtNodes are the services that nodes-control does not have. False while they are not known. Those of a silent swarm
// are left out.
func (d *Driver) NotAtNodes(ctx context.Context) ([]string, bool) {
	all, err := d.look(ctx)
	if err != nil {
		return nil, false
	}
	var out []string
	for _, f := range d.list(all) {
		if !f.dark && !f.has() {
			out = append(out, f.name)
		}
	}
	return out, true
}

// RunningImage is the image and the deployment of a service, or of its hand-started copy.
func (d *Driver) RunningImage(ctx context.Context, name string) (RunningImageInfo, bool) {
	f, there, err := d.findLive(ctx, name)
	if err != nil || !there || f.live == nil {
		return RunningImageInfo{}, false
	}
	info := RunningImageInfo{Image: f.live.Image, DeploymentID: strings.TrimSpace(f.labels()[domain.LabelDeployment])}
	if f.svc != nil {
		info.Updating = underWay(*f.svc)
	}
	return info, true
}

// underWay reports whether nodes-control or Swarm is at work on a service.
func underWay(s nodescontrol.Service) bool {
	switch s.State {
	case "waiting", "pulling", "updating", "rolling-back", nodescontrol.StateEnding, nodescontrol.StateSwarmAway:
		return true
	}
	return s.Result != nil && s.Result.Outcome == nodescontrol.OutcomePending
}

// Observe is what the tasks of a service do, or those of its hand-started copy.
func (d *Driver) Observe(ctx context.Context, name string) Poll {
	f, there, err := d.findLive(ctx, name)
	switch {
	case err != nil:
		return Poll{Gone: err.Error(), Unanswered: true}
	case !there:
		return Poll{Gone: "there is no service " + name}
	case f.live == nil || f.live.Replicas == nil:
		return Poll{Gone: "what " + f.name + " has is not known", Unanswered: true}
	case *f.live.Replicas == 0:
		return Poll{State: "exited/unhealthy"}
	case f.svc == nil:
		return Poll{Gone: "how " + f.name + " goes is not known, since nodes-control does not have it", Unanswered: true}
	case f.svc.State == nodescontrol.StateSwarmAway || f.svc.Running == nil:
		return Poll{Gone: "how " + f.name + " goes is not known", Unanswered: true}
	case *f.svc.Running > 0:
		return Poll{State: "running/healthy"}
	}
	svc, err := d.detail(ctx, f.name)
	if err != nil {
		return Poll{Gone: err.Error(), Unanswered: true}
	}
	state := "exited/unhealthy"
	for _, t := range svc.Tasks {
		switch {
		case t.Wanted != "running" || slices.Contains(endedTask, t.State):
		case t.State == "running":
			return Poll{State: "running/healthy"}
		default:
			state = "starting/unhealthy"
		}
	}
	return Poll{State: state}
}

// endedTask are the states that a task does not leave.
var endedTask = []string{"complete", "shutdown", "failed", "rejected", "remove", "orphaned"}

// ServesDeployment reports whether all tasks of s's service run that deployment and are healthy, and nothing is under
// way.
func (d *Driver) ServesDeployment(ctx context.Context, s ServiceSpec) bool {
	f, there, err := d.find(ctx, s.ServiceName)
	if err != nil || !there || f.live == nil || f.svc == nil || f.svc.State != "running" || underWay(*f.svc) {
		return false
	}
	want := s.Replicas
	if want <= 0 {
		want = spec.DefaultReplicas
	}
	if f.svc.Running == nil || *f.svc.Running < want || s.DeploymentID != "" && f.labels()[domain.LabelDeployment] != s.DeploymentID {
		return false
	}
	// After a version that failed, those of the version before may still be the ones that run.
	svc, err := d.detail(ctx, f.name)
	if err != nil || svc.Live == nil {
		return false
	}
	serving := 0
	for _, t := range svc.Tasks {
		if t.Wanted == "running" && t.State == "running" && taskOfLive(svc, t) {
			serving++
		}
	}
	return serving >= want
}

// DesiredReplicas is how many tasks a service is to have. False while it is not known.
func (d *Driver) DesiredReplicas(ctx context.Context, name string) (int, bool) {
	f, there, err := d.find(ctx, name)
	if err != nil || !there || f.live == nil || f.live.Replicas == nil {
		return -1, false
	}
	return *f.live.Replicas, true
}

// TaskNode is the hostname of the node that runs the service's only task. False while it is not known, also with tasks
// on several nodes.
func (d *Driver) TaskNode(ctx context.Context, service string) (string, bool) {
	svc, err := d.detail(ctx, service)
	if err != nil {
		return "", false
	}
	node := ""
	for _, t := range svc.Tasks {
		if t.Wanted != "running" || t.State != "running" {
			continue
		}
		if t.Node == nil || node != "" && node != t.Node.Hostname {
			return "", false
		}
		node = t.Node.Hostname
	}
	return node, node != ""
}

// UpdateShape reads what decides how long an update of a live service may take. What is not known is left at its zero
// value.
func (d *Driver) UpdateShape(ctx context.Context, name string) (order spec.UpdateOrder, grace time.Duration, replicas int) {
	if svc, err := d.detail(ctx, name); err == nil && svc.Inspect != nil {
		if c := svc.Inspect.Spec.UpdateConfig; c != nil {
			order = spec.UpdateOrder(c.Order)
		}
		if g := svc.Inspect.Spec.TaskTemplate.ContainerSpec.StopGracePeriod; g != nil {
			grace = *g
		}
	}
	if n, ok := d.DesiredReplicas(ctx, name); ok {
		replicas = n
	}
	return order, grace, replicas
}

// detail is a service with its tasks and what docker service inspect says. nodes-control has both only for its own.
func (d *Driver) detail(ctx context.Context, service string) (nodescontrol.Service, error) {
	f, there, err := d.find(ctx, service)
	switch {
	case err != nil:
		return nodescontrol.Service{}, err
	case !there:
		return nodescontrol.Service{}, fmt.Errorf("there is no service %s", service)
	case f.svc == nil:
		return nodescontrol.Service{}, notKnown{fmt.Errorf("nodes-control does not have %s, so it does not say more of it", service)}
	}
	svc, found, err := d.Nodes.Client.Get(ctx, f.svc.ID)
	if err == nil && !found {
		err = fmt.Errorf("nodes-control does not have %s any more", service)
	}
	if err != nil {
		return svc, notKnown{err}
	}
	return svc, nil
}

// inspected is what docker service inspect says of a service, for the deploy worker. It is there a moment after a
// service was made or taken over, so that is waited for.
func (d *Driver) inspected(ctx context.Context, service string) (svc nodescontrol.Service, err error) {
	for until := time.Now().Add(d.Nodes.Pace.Patience); ; {
		if svc, err = d.detail(ctx, service); err == nil && svc.Inspect != nil {
			return svc, nil
		}
		if err == nil {
			err = notKnown{fmt.Errorf("nodes-control does not say yet what the service %s is made of", service)}
		}
		if !errors.Is(err, ErrNotKnown) || isSilentSwarm(err) || time.Now().After(until) || d.Nodes.quiet.Load() {
			return svc, err
		}
		if !pause(ctx, d.Nodes.Pace.Poll) {
			return svc, ctx.Err()
		}
	}
}

// mount is what a service mounts at a path.
type mount struct {
	source   string
	readOnly bool
}

// mountsIn maps the path of each mount to its source.
func mountsIn(in *nodescontrol.Inspect) map[string]mount {
	out := map[string]mount{}
	for _, m := range in.Spec.TaskTemplate.ContainerSpec.Mounts {
		out[m.Target] = mount{source: m.Source, readOnly: m.ReadOnly}
	}
	return out
}

func sourcesOf(mounts map[string]mount) map[string]string {
	out := make(map[string]string, len(mounts))
	for path, m := range mounts {
		out[path] = m.source
	}
	return out
}

func aliasesIn(in *nodescontrol.Inspect) (out []string) {
	for _, n := range in.Spec.TaskTemplate.Networks {
		out = append(out, n.Aliases...)
	}
	return out
}

func secretsIn(in *nodescontrol.Inspect) map[string]string {
	out := map[string]string{}
	for _, s := range in.Spec.TaskTemplate.ContainerSpec.Secrets {
		if s.File != nil && s.SecretName != "" {
			out[s.SecretName] = s.File.Name
		}
	}
	return out
}

// LiveEnvironment is the environment that a service, or its hand-started copy, was defined with, and the names of its
// secret variables, whose values nobody says. False while it is not known.
func (d *Driver) LiveEnvironment(ctx context.Context, name string) (env map[string]string, secretNames []string, ok bool) {
	f, there, err := d.findLive(ctx, name)
	if err != nil || !there || f.svc == nil || f.svc.Image == nil {
		return nil, nil, false
	}
	return f.svc.Environment, f.svc.SecretNames, true
}

// PublishedPort is a port that a service publishes on the host.
type PublishedPort struct {
	Service, EnvironmentID, Application string
	Port                                string // <published>/<protocol>, as spec.PublishSpec.PortKey
}

// PublishedPorts are the published ports of the services, and the services of which not every port is known. False while
// it is not known which services there are.
func (d *Driver) PublishedPorts(ctx context.Context) (out []PublishedPort, unknown []domain.UnknownService, ok bool) {
	all, err := d.look(ctx)
	if err != nil {
		return nil, nil, false
	}
	for _, f := range d.list(all) {
		if f.dark {
			unknown = append(unknown, d.unknown(f.fact))
			continue
		}
		if f.leaves() {
			continue
		}
		if f.live == nil || slices.ContainsFunc(f.live.Ports, func(p nodescontrol.LivePort) bool { return p.Published == nil }) {
			unknown = append(unknown, d.unknown(f.fact))
		}
		if f.live == nil {
			continue
		}
		for _, p := range f.live.Ports {
			if p.Published == nil {
				continue
			}
			out = append(out, PublishedPort{
				Service: f.name, EnvironmentID: strings.TrimSpace(f.labels()[domain.LabelEnvironment]), Application: strings.TrimSpace(f.labels()[domain.LabelAppName]),
				Port: port{published: *p.Published, protocol: p.Protocol}.key(),
			})
		}
	}
	slices.SortFunc(out, func(a, b PublishedPort) int { return strings.Compare(a.Service+a.Port, b.Service+b.Port) })
	return out, unknown, true
}

// AttachedNetworks implements splitcheck.Driver: the networks of each service, without Swarm's own ingress. A service is
// left out while they, or the name of one, are not known.
func (d *Driver) AttachedNetworks(ctx context.Context, services []string) map[string]map[string]bool {
	out := map[string]map[string]bool{}
	all, err := d.look(ctx)
	for _, name := range services {
		p, err := d.placeOf(all, err, name)
		if err != nil {
			continue
		}
		if nets, known := networksOf(p.services[name].live); known {
			out[name] = nets
		}
	}
	return out
}

func networksOf(live *nodescontrol.Live) (map[string]bool, bool) {
	if live == nil {
		return nil, false
	}
	out := map[string]bool{}
	for _, n := range live.Networks {
		if n.Name == nil {
			return nil, false
		}
		if *n.Name != "ingress" {
			out[*n.Name] = true
		}
	}
	return out, true
}

// InspectDNS are the DNS servers of a service. False while they are not known.
func (d *Driver) InspectDNS(ctx context.Context, service string) ([]string, bool) {
	f, there, err := d.find(ctx, service)
	if err != nil || !there || f.live == nil {
		return nil, false
	}
	return f.live.DNS, true
}

// resolver is the one service of the first resolver application that has one, and its address in the private network. It
// is in the platform's own swarm, and serves the services there.
func (d *Driver) resolver(all *facts) (f fact, address, app string, ok bool) {
	for _, app := range d.Cfg.ResolverApplications {
		var found []fact
		for _, f := range all.services {
			if _, name, _ := strings.Cut(d.unknown(f).Application, ":"); f.live == nil && !f.leaves() && name == app {
				return fact{}, "", "", false // it may be this one
			}
			if f.labels()[domain.LabelAppName] == app {
				found = append(found, f)
			}
		}
		if len(found) == 0 {
			continue
		}
		if len(found) > 1 {
			return fact{}, "", "", false
		}
		for _, n := range found[0].live.Networks {
			if n.Name != nil && *n.Name == d.Cfg.PrivateNetwork && n.Address != nil {
				return found[0], *n.Address, app, true
			}
		}
	}
	return fact{}, "", "", false
}

// ResolverVIP is the address of the resolver in the private network, and its application.
func (d *Driver) ResolverVIP(ctx context.Context) (vip string, resolverApp string, ok bool) {
	all, err := d.look(ctx)
	if err != nil {
		return "", "", false
	}
	_, vip, resolverApp, ok = d.resolver(all)
	return vip, resolverApp, ok
}

// WantedDNS are the servers of a private service that is not the resolver: the address of the resolver, then those of
// the machine. upstreamMissing says that only the latter are not known.
func (d *Driver) WantedDNS(ctx context.Context) (wanted []string, upstreamMissing bool) {
	all, err := d.look(ctx)
	if err != nil {
		return nil, false
	}
	_, vip, _, ok := d.resolver(all)
	if !ok {
		return nil, false
	}
	upstreams := FilterUpstreams(all.swarm.UpstreamDNS, vip, d.Cfg.PrivateNetworkSubnet)
	if len(upstreams) == 0 {
		return nil, true
	}
	return append([]string{vip}, upstreams...), false
}

// ResolverServes reports whether the resolver application's one service runs a healthy task, and nothing is under way.
func (d *Driver) ResolverServes(ctx context.Context, app string) bool {
	all, err := d.look(ctx)
	if err != nil {
		return false
	}
	f, _, found, ok := d.resolver(all)
	return ok && found == app && !d.MayBeUpdating(ctx, f.name) && d.Observe(ctx, f.name).Healthy()
}

// MayBeUpdating reports whether something is under way at a service, or that is not known.
func (d *Driver) MayBeUpdating(ctx context.Context, service string) bool {
	f, there, err := d.find(ctx, service)
	return err != nil || !there || f.svc == nil || underWay(*f.svc)
}

// VolumeExists asks whether a machine of the platform's own swarm has the named volume. It is unknown while a machine
// cannot say.
func (d *Driver) VolumeExists(ctx context.Context, name string) (VolumeState, string) {
	return d.volumeExistsFor(ctx, "", name)
}

// volumeExistsFor is VolumeExists for the swarm that a service runs in, or would.
func (d *Driver) volumeExistsFor(ctx context.Context, service, name string) (VolumeState, string) {
	swarmID, err := d.swarmIDOf(ctx, service)
	if err != nil {
		return VolumeUnknown, err.Error()
	}
	nodes, err := d.Nodes.Client.VolumeNodes(ctx, swarmID, name)
	if err != nil {
		return VolumeUnknown, err.Error()
	}
	if len(nodes) > 0 {
		return VolumePresent, ""
	}
	p, err := d.lookAt(ctx, service)
	if err != nil {
		return VolumeUnknown, err.Error()
	}
	for _, n := range p.swarm.Nodes {
		if n.Node == nil {
			return VolumeUnknown, "the machine " + n.Hostname + " has no agent that says which volumes it has"
		}
		if n.State != "ready" {
			return VolumeUnknown, "the machine " + n.Hostname + " is " + n.State
		}
	}
	return VolumeAbsent, ""
}

// SelfServiceName is the name of the service that this process runs as, "" when it was not told (Config.Self).
func (d *Driver) SelfServiceName(ctx context.Context) (string, error) {
	if d.Cfg.Self == "" {
		return "", errors.New("this deployer was not told which service it runs as: set " + domain.EnvEnvironment + " and " + domain.EnvApplication)
	}
	return d.LiveName(ctx, d.Cfg.Self), nil
}

func (d *Driver) isOwnName(name string) bool {
	return d.Cfg.Self != "" && (name == d.Cfg.Self || name == copyOf(d.Cfg.Self))
}

// IsSelf reports whether name is the service that this process runs as, or its hand-started copy. Both are counted as
// that also when both are there. An error means that it cannot be told, which is not a no.
func (d *Driver) IsSelf(ctx context.Context, name string) (bool, error) {
	if d.Cfg.Self == "" {
		_, err := d.SelfServiceName(ctx)
		return false, err
	}
	return d.isOwnName(name), nil
}

// OwnServiceIn names this process's own service when it belongs to the environment, else "". An error means that it
// cannot be told.
func (d *Driver) OwnServiceIn(ctx context.Context, environmentID string) (string, error) {
	own, err := d.SelfServiceName(ctx)
	if err != nil {
		return "", err
	}
	labels, ok := d.serviceLabels(ctx, own)
	if !ok {
		return "", fmt.Errorf("which environment %s belongs to is not known", own)
	}
	if strings.TrimSpace(labels[domain.LabelEnvironment]) != environmentID {
		return "", nil
	}
	return own, nil
}
