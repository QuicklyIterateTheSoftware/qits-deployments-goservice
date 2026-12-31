package swarm

// The two copies of a service that moves to the swarm of another node (qits-5939). For a while both run under the same
// name, each in its own swarm and with its own id at nodes-control. Its home names one of them only, so everything here
// goes by the id. Nothing here writes a home but SettleMoved.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
)

// Copy is one copy of a service. Swarm is how nodes-control knows its swarm, also for the platform's own.
type Copy struct{ Service, Swarm, ID string }

// Estate is what nodes-control says of its machines, their swarms and the networks that they share.
type Estate struct {
	Nodes  []nodescontrol.Node
	Swarms []nodescontrol.Swarm
	Shares []nodescontrol.Share
	Own    string    // the platform's own swarm
	Now    time.Time // by the clock of nodes-control
}

// Estate asks for it. An error that is Unanswered says nothing about it.
func (d *Driver) Estate(ctx context.Context) (e Estate, err error) {
	c := d.Nodes.Client
	if e.Nodes, _, err = c.Nodes(ctx); err != nil {
		return e, err
	}
	if e.Swarms, e.Now, err = c.Swarms(ctx); err != nil {
		return e, err
	}
	if e.Shares, err = c.Shares(ctx); err != nil {
		return e, err
	}
	own, err := d.findSwarm(ctx, e.Swarms)
	if err != nil {
		return e, notKnown{err}
	}
	e.Own = own.ID
	return e, nil
}

// Swarm is the one with that id.
func (e Estate) Swarm(id string) (nodescontrol.Swarm, bool) {
	i := slices.IndexFunc(e.Swarms, func(s nodescontrol.Swarm) bool { return s.ID == id })
	if i < 0 {
		return nodescontrol.Swarm{}, false
	}
	return e.Swarms[i], true
}

// SwarmOf is the swarm that a node belongs to.
func (e Estate) SwarmOf(node string) (nodescontrol.Swarm, bool) {
	i := slices.IndexFunc(e.Swarms, func(s nodescontrol.Swarm) bool { return hasNode(s, node) })
	if i < 0 {
		return nodescontrol.Swarm{}, false
	}
	return e.Swarms[i], true
}

// ShareOf is the network that the nodes of a swarm share.
func (e Estate) ShareOf(s nodescontrol.Swarm) (nodescontrol.Share, error) {
	return shareOf(s, e.Shares)
}

// Silent is why it is not known what runs in a swarm, nil when it is.
func (e Estate) Silent(s nodescontrol.Swarm) error { return says(s, e.Now) }

// SwarmSilence is why it is not known what runs in a swarm now, nil when it is. err is that nodes-control itself did not
// answer, which says nothing about the swarm.
func (d *Driver) SwarmSilence(ctx context.Context, id string) (silent, err error) {
	swarms, now, err := d.Nodes.Client.Swarms(ctx)
	if err != nil {
		return nil, err
	}
	e := Estate{Swarms: swarms, Now: now}
	s, known := e.Swarm(id)
	if !known {
		return fmt.Errorf("nodes-control does not know the swarm %s now", id), nil
	}
	return e.Silent(s), nil
}

// NodesIn are the machines of a swarm.
func (e Estate) NodesIn(s nodescontrol.Swarm) []nodescontrol.Node {
	return slices.DeleteFunc(slices.Clone(e.Nodes), func(n nodescontrol.Node) bool { return !hasNode(s, n.ID) })
}

func hasNode(s nodescontrol.Swarm, node string) bool {
	return slices.ContainsFunc(s.Nodes, func(n nodescontrol.SwarmNode) bool { return n.Node != nil && n.Node.ID == node })
}

// Unanswered reports whether an error says nothing about what was asked: nodes-control or a swarm is silent, or busy.
func Unanswered(err error) bool {
	var refusal *nodescontrol.Problem
	return err != nil && (errors.As(err, &refusal) && nodescontrol.Silent(err) || errors.Is(err, ErrNotKnown) || domain.IsNotReached(err) ||
		nodescontrol.Is(err, nodescontrol.CodeNodeAway) || nodescontrol.Is(err, nodescontrol.CodeNoAnswer) || nodescontrol.Is(err, nodescontrol.CodeUpdateRunning))
}

// CopyState is what a copy does.
type CopyState struct {
	There   bool
	State   string
	Running bool   // as many tasks run as are wanted, at least one, and nothing is under way
	Address string // in its network, "" while it has none
}

// Copy asks how a copy does. Of one in a silent swarm it is an error that is Unanswered.
func (d *Driver) Copy(ctx context.Context, c Copy) (CopyState, error) {
	s, found, err := d.Nodes.Client.Get(ctx, c.ID)
	switch {
	case err != nil || !found:
		return CopyState{}, err
	case s.State == nodescontrol.StateSwarmAway:
		return CopyState{There: true, State: s.State}, notKnown{fmt.Errorf("no manager of the swarm of %s has called nodes-control for a minute", c.Service)}
	}
	out := CopyState{There: true, State: s.State}
	if s.Live == nil {
		return out, nil
	}
	out.Running = s.State == "running" && s.Running != nil && *s.Running > 0
	if nets := s.Live.Networks; len(nets) == 1 && nets[0].Address != nil {
		out.Address = *nets[0].Address
	}
	return out, nil
}

// CopyVerdict is the result of one definition of a copy.
type CopyVerdict struct {
	Found   bool // nodes-control has the copy
	Asked   bool // and a request with that word
	Pending bool
	Healthy bool
	Why     string // of one that failed
}

// CopyVerdict asks for the result of the definition with that word.
func (d *Driver) CopyVerdict(ctx context.Context, c Copy, s ServiceSpec, word string) (v CopyVerdict, _ error) {
	results, found, err := d.Nodes.Client.Results(ctx, c.ID, word)
	if err != nil {
		return v, err
	}
	r, asked := deployResult(results, word)
	v.Found, v.Asked = found, asked
	switch {
	case !asked:
	case r.Outcome == nodescontrol.OutcomePending:
		v.Pending = true
	case r.Outcome == nodescontrol.OutcomeHealthy:
		v.Healthy = true
	default:
		v.Why = d.verdict(s, r).Event
	}
	return v, nil
}

// DefineCopy is s as the copy to, with word as what nodes-control knows this definition by: it decides each word once, so
// every other definition of the same version needs one of its own (contract, section 16.1). While name waits, qits-dns
// answers with this copy only when no other one has an address. from is the copy that runs: what it has in its environment
// and s does not state, the new one gets too.
func (d *Driver) DefineCopy(ctx context.Context, s ServiceSpec, from, to Copy, nameWaits bool, word string) (req nodescontrol.Request, err error) {
	e, err := d.Estate(ctx)
	if err != nil {
		return req, err
	}
	own, _ := e.Swarm(e.Own)
	there, known := e.Swarm(to.Swarm)
	if !known {
		return req, notKnown{fmt.Errorf("nodes-control does not know the swarm %s now", to.Swarm)}
	}
	if err := e.Silent(there); err != nil {
		return req, notKnown{err}
	}
	services, err := d.Nodes.Client.Services(ctx, own.ID, there.ID)
	if err != nil {
		return req, err
	}
	all := &facts{place: place{swarm: own}}
	all.gather(services)
	where := &all.place
	if there.ID != own.ID {
		where = &place{swarm: there}
		where.gather(services)
	}
	if f, taken := where.services[to.Service]; taken && (f.svc == nil || f.svc.ID != to.ID) {
		return req, fmt.Errorf("%s has another service %s already", there.NodeName(), to.Service)
	}
	inspect := func(c Copy) (nodescontrol.Service, error) {
		svc, found, err := d.Nodes.Client.Get(ctx, c.ID)
		if err == nil && (!found || svc.Inspect == nil) {
			err = notKnown{fmt.Errorf("nodes-control has not said yet what %s has", c.Service)}
		}
		return svc, err
	}
	environment := map[string]string{}
	if from.ID != "" {
		running, err := inspect(from)
		if err != nil {
			return req, err
		}
		if running.Environment != nil {
			environment = running.Environment
		}
	}
	def, err := d.definitionIn(ctx, s, to.Service, target{all: all, where: where, elsewhere: there.ID != own.ID, environment: environment,
		inspected: func() (nodescontrol.Service, error) { return inspect(to) }})
	if err != nil {
		return req, err
	}
	req = def.req
	req.Deployment = word
	if nameWaits {
		req.Labels[domain.LabelNameWaits] = "true"
	}
	return req, nil
}

// PutCopy requests a definition of a copy.
func (d *Driver) PutCopy(ctx context.Context, c Copy, req nodescontrol.Request) error {
	_, err := d.Nodes.Client.Put(ctx, c.ID, req)
	d.changed()
	return err
}

// CompareCopy says what a definition would change. It changes nothing.
func (d *Driver) CompareCopy(ctx context.Context, req nodescontrol.Request) (nodescontrol.Comparison, error) {
	return d.Nodes.Client.Compare(ctx, req)
}

// RemoveCopy asks for the removal of a copy, and reports whether nodes-control has it no more.
func (d *Driver) RemoveCopy(ctx context.Context, c Copy) (gone bool, err error) {
	defer d.changed()
	if found, err := d.Nodes.Client.Remove(ctx, c.ID); err != nil || !found {
		return err == nil, err
	}
	_, found, err := d.Nodes.Client.Get(ctx, c.ID)
	return err == nil && !found, err
}

// MountsOf are the volumes and the paths of the machine that a copy has.
func (d *Driver) MountsOf(ctx context.Context, c Copy) (volumes, paths []string, err error) {
	svc, found, err := d.Nodes.Client.Get(ctx, c.ID)
	if err != nil {
		return nil, nil, err
	}
	hasLiveMounts := svc.Live != nil && len(svc.Live.Mounts) > 0
	if !found || (svc.Inspect == nil && len(svc.Directories) == 0 && !hasLiveMounts) {
		return nil, nil, notKnown{fmt.Errorf("nodes-control has not said what %s mounts", c.Service)}
	}
	if svc.Inspect != nil {
		for _, m := range svc.Inspect.Spec.TaskTemplate.ContainerSpec.Mounts {
			if m.Type == "bind" {
				paths = append(paths, m.Source)
			} else {
				volumes = append(volumes, m.Source)
			}
		}
	} else if hasLiveMounts {
		for _, m := range svc.Live.Mounts {
			if m.Type == "bind" {
				paths = append(paths, m.Source)
			} else {
				volumes = append(volumes, m.Source)
			}
		}
	}
	for _, dir := range svc.Directories {
		if dir.Source != "" {
			paths = append(paths, dir.Source)
		}
	}
	slices.Sort(volumes)
	slices.Sort(paths)
	return slices.Compact(volumes), slices.Compact(paths), nil
}

// OldFirst reports whether the old task of s ends before the new one starts.
func (d *Driver) OldFirst(s ServiceSpec) bool { return string(d.policyOf(s).order) == "stop-first" }

// SettleMoved stores that the service is at home in the swarm of that copy. It changes nothing when that is so already.
func (d *Driver) SettleMoved(ctx context.Context, c Copy, own, application, by string) error {
	home := homes.Home{Service: c.Service, Application: application, State: homes.Nodes, ID: c.ID, Swarm: c.Swarm, ChangedBy: by}
	if home.Swarm == own {
		home.Swarm = ""
	}
	if now := d.Nodes.Homes.Of(c.Service); now.ID == home.ID && now.Swarm == home.Swarm && now.State == homes.Nodes {
		return nil
	}
	defer d.changed()
	return d.Nodes.Homes.Set(ctx, home)
}
