package swarm

// A service that was removed for a successor, which then failed, is made again (qits-5967). What nodes-control has of it
// says whether that was done already: each service that is made gets a new id there, stored before anything is asked of it.

import (
	"context"
	"errors"
	"fmt"

	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
)

// Return is how far a removed service is on its way back.
type Return int

const (
	// ReturnOpen is that there is no such service, or that it has a new id under which nothing was requested yet.
	ReturnOpen Return = iota
	// ReturnEnding is that it is still being removed.
	ReturnEnding
	// ReturnAsked is that its deployment was requested under a new id, and is pending or healthy.
	ReturnAsked
	// ReturnFailed is that it was requested under a new id, and failed.
	ReturnFailed
	// ReturnStays is that it was never removed.
	ReturnStays
	// ReturnLater is that another deployment was requested under a new id.
	ReturnLater
)

// ReturnOf tells how far a service is on its way back to a deployment. idBefore is its id at nodes-control before it was
// to be removed, "" when it had none. An error is that it is not known: then nothing is to be sent.
//
//	home                    nodes-control, or the swarm         return
//	removing                -                                   ReturnEnding
//	between two others      -                                   not known
//	none                    no service                          ReturnOpen
//	none                    ends one                            not known
//	none                    has one                             ReturnStays
//	nodes, the id before    -                                   ReturnStays
//	nodes, a new id         no answer                           not known
//	nodes, a new id         no such service, or no definition   ReturnOpen
//	nodes, a new id         the last is of the deployment       ReturnAsked, or ReturnFailed
//	nodes, a new id         the last is of another one          ReturnLater
func (d *Driver) ReturnOf(ctx context.Context, service, idBefore, deployment string) (Return, error) {
	if !d.HasNodes() {
		return ReturnOpen, notKnown{errors.New("nodes-control is not configured")}
	}
	switch home := d.Nodes.Homes.Of(service); {
	case home.State == homes.Removing:
		return ReturnEnding, nil
	case home.State.Moving():
		return ReturnOpen, moving(home)
	case home.State == homes.Docker:
		_, where, err := d.lookPatiently(ctx, service)
		if err != nil {
			return ReturnOpen, err
		}
		switch f, there := where.services[service]; {
		case !there:
			return ReturnOpen, nil
		case f.svc != nil && f.svc.State == nodescontrol.StateEnding:
			return ReturnOpen, notKnown{fmt.Errorf("nodes-control still removes another service %s, %s", service, f.svc.ID)}
		}
		return ReturnStays, nil
	case home.ID == idBefore:
		return ReturnStays, nil
	default:
		var last nodescontrol.Result
		has := false
		if err := d.ask(ctx, d.Nodes.Pace, func() error {
			results, _, err := d.Nodes.Client.Results(ctx, home.ID, "")
			has = false
			for _, r := range results {
				if r.Operation == nodescontrol.OperationDeploy && r.Deployment != nil {
					last, has = r, true
					break
				}
			}
			return err
		}); err != nil {
			return ReturnOpen, err
		}
		switch {
		case !has:
			return ReturnOpen, nil
		case *last.Deployment != deployment:
			return ReturnLater, nil
		case last.Outcome == nodescontrol.OutcomePending || last.Outcome == nodescontrol.OutcomeHealthy:
			return ReturnAsked, nil
		}
		return ReturnFailed, nil
	}
}

// Exists reports whether there is a service of exactly this name. An error is that it is not known.
func (d *Driver) Exists(ctx context.Context, service string) (bool, error) {
	if !d.HasNodes() {
		return false, notKnown{errors.New("nodes-control is not configured")}
	}
	_, where, err := d.lookPatiently(ctx, service)
	if err != nil {
		return false, err
	}
	_, there := where.services[service]
	return there, nil
}

// RanIn says in which swarm a service ran that was removed, as homeFor needs to know when it is put back. Only the
// process that removed it knows that by itself. "" is the platform's own.
func (d *Driver) RanIn(service, swarm string) {
	if d.Nodes != nil && swarm != "" {
		d.Nodes.ranIn.Store(service, swarm)
	}
}

// Undecided reports whether an error leaves open what became of an operation: nodes-control has not said it, or
// the home of the service could not be stored. The operation is to be asked for again.
func Undecided(err error) bool {
	return errors.Is(err, ErrNotKnown) || errors.Is(err, homes.ErrNotStored)
}
