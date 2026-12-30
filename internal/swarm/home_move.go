package swarm

// How nodes-control takes over a service that runs without it (qits-5343), such as one that a bootstrap started by
// hand, and how it leaves one alone again. The home is stored before nodes-control is
// asked, with the id it is asked for, so a move that breaks off is found again: FinishMoves ends each one,
// at the start and with every observation. Until then this deployer waits, and nodes-control only adds its label or
// takes it off.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// Compare says what nodes-control would change on the live service of s. It changes nothing.
func (d *Driver) Compare(ctx context.Context, s ServiceSpec) (nodescontrol.Comparison, error) {
	if d.Nodes == nil {
		return nodescontrol.Comparison{}, errors.New("nodes-control is not configured")
	}
	live := d.LiveName(ctx, s.ServiceName)
	def, err := d.definition(ctx, s, live)
	if err != nil {
		return nodescontrol.Comparison{}, d.redactedError(s, err)
	}
	c, err := d.Nodes.Client.Compare(ctx, def.req)
	if err != nil {
		return c, d.redactedError(s, err)
	}
	return c, nil
}

// Blocks is why a service with that comparison may not be moved, "" when it may: its tasks would be replaced,
// or that is not known, or something would fail.
func Blocks(c nodescontrol.Comparison) string {
	switch {
	case c.Problem != nil && *c.Problem != "":
		return "there is no comparison: " + *c.Problem
	case c.Found == nil || c.ReplacesTasks == nil:
		return "what the move would change is not known"
	case !*c.Found:
		return "the swarm has no service " + c.Name
	case len(c.Problems) > 0:
		return "the definition would fail: " + strings.Join(c.Problems, "; ")
	case *c.ReplacesTasks:
		var fields []string
		for _, ch := range c.Changes {
			if ch.ReplacesTasks {
				name := ch.Field
				if ch.Name != nil {
					name += " " + *ch.Name
				}
				fields = append(fields, name+" "+ch.Change)
			}
		}
		return "the move would replace the tasks: " + strings.Join(fields, "; ")
	}
	return ""
}

// MoveToNodes has nodes-control take over the live service of s. The caller has compared. An error that is
// ErrNotKnown leaves it to FinishMoves; after any other the service is not at nodes-control, and its home has the problem.
func (d *Driver) MoveToNodes(ctx context.Context, s ServiceSpec, by string) error {
	if _, _, err := d.lookPatiently(ctx, s.ServiceName); err != nil {
		return fmt.Errorf("nothing was changed: %w", err)
	}
	live := d.LiveName(ctx, s.ServiceName)
	if home, away := d.away(live); away {
		return fmt.Errorf("the home of %s is %s already", home.Service, home.State)
	}
	f, there, err := d.find(ctx, live)
	switch {
	case err != nil:
		return fmt.Errorf("nothing was changed: %w", err)
	case !there:
		return fmt.Errorf("there is no service %s", live)
	case f.svc != nil:
		return fmt.Errorf("nodes-control has %s already, as %s", live, f.svc.ID)
	case f.live == nil:
		return notKnown{fmt.Errorf("it is not known which labels %s has; nothing was changed", live)}
	}
	labels := f.labels()
	home := homes.Home{Service: live, Application: s.ApplicationID, State: homes.TakingOver, ID: ids.New().String(), ChangedBy: by,
		TakeoverKey: takeoverKey(labels, s.ApplicationID), Swarm: d.Nodes.Homes.Of(live).Swarm}
	if err := d.Nodes.Homes.Set(ctx, home); err != nil {
		return err
	}
	return d.finishTakeover(ctx, home, d.Nodes.Pace)
}

// handBack has nodes-control leave a service alone, which goes on running as it is.
func (d *Driver) handBack(ctx context.Context, service, by string) error {
	home, away := d.away(service)
	if !away {
		return nil
	}
	if home.State != homes.Nodes && home.State != homes.HandingBack {
		return moving(home)
	}
	home.State, home.Problem, home.ChangedBy = homes.HandingBack, "", by
	if err := d.Nodes.Homes.Set(ctx, home); err != nil {
		return err
	}
	return d.finishHandback(ctx, home, "", d.Nodes.Pace)
}

// FinishMoves goes on with every move that has not ended. It runs on the deploy worker, as the moves do, and so
// it asks each question once: the next pass asks again.
func (d *Driver) FinishMoves(ctx context.Context) {
	if d.Nodes == nil {
		return
	}
	pace := d.Nodes.Pace
	pace.Patience, pace.Busy, pace.Removal = 0, 0, 0
	for _, home := range d.Nodes.Homes.Away() {
		if home.State.Moving() && d.Nodes.quiet.Load() {
			return // NodesAnswer finds out when it is over
		}
		var err error
		switch home.State {
		case homes.TakingOver:
			// The database may have failed when the move began, and no call goes out for an id that is not stored.
			if err = d.Nodes.Homes.Set(ctx, home); err == nil {
				err = d.finishTakeover(ctx, home, pace)
			}
		case homes.HandingBack:
			err = d.finishHandback(ctx, home, home.Problem, pace)
		case homes.Removing:
			err = d.finishRemoval(ctx, home, pace)
		default:
			continue
		}
		if ctx.Err() != nil {
			return
		}
		now := d.Nodes.Homes.Of(home.Service)
		if err != nil {
			d.log().Info("a move that is under way at nodes-control", "service", home.Service, "was", home.State, "is", now.State, "error", err)
		} else {
			d.log().Info("a move that was broken off is finished", "service", home.Service, "was", home.State, "is", now.State)
		}
	}
	d.finishReplacements(ctx, pace)
}

// finishTakeover asks for the takeover, again if need be, until it has a result. The same call changes nothing
// a second time.
func (d *Driver) finishTakeover(ctx context.Context, home homes.Home, pace Pace) error {
	defer d.changed()
	swarmID, err := d.swarmIDOf(ctx, home.Service)
	if err != nil {
		return notKnown{err}
	}
	key := home.TakeoverKey
	if key == "" { // a version before began this move
		labels, _ := d.serviceLabels(ctx, home.Service)
		key = takeoverKey(labels, home.Application)
	}
	err = d.ask(ctx, pace, func() error {
		_, err := d.Nodes.Client.TakeOver(ctx, home.ID, swarmID, key)
		return err
	})
	if errors.Is(err, ErrNotKnown) || ctx.Err() != nil {
		return err
	}
	if err != nil && !nodescontrol.Is(err, nodescontrol.CodeEnded) {
		// Refused, so nodes-control has not touched the service, and does not have it.
		problem := "nodes-control refused the takeover: " + err.Error()
		return errors.Join(errors.New(problem), d.finishHandback(ctx, home, problem, pace))
	}
	problem := "the takeover was ended at nodes-control"
	for until := time.Now().Add(pace.Busy); err == nil; {
		results, found, rErr := d.Nodes.Client.Results(ctx, home.ID, "")
		if rErr == nil && !found {
			return notKnown{errors.New("nodes-control does not know the takeover of " + home.Service + " any more; it is asked for again")}
		}
		outcome := nodescontrol.OutcomePending
		for _, r := range results {
			if r.Operation == nodescontrol.OperationTakeover {
				outcome = r.Outcome
				if r.Problem != nil {
					problem = *r.Problem
				}
				break
			}
		}
		if outcome == nodescontrol.OutcomeHealthy {
			svc, found, gErr := d.Nodes.Client.Get(ctx, home.ID)
			switch {
			case gErr == nil && found && svc.Name != nil && *svc.Name == home.Service:
				home.State, home.Problem = homes.Nodes, ""
				return d.Nodes.Homes.Set(ctx, home)
			case gErr == nil && found:
				name := ""
				if svc.Name != nil {
					name = *svc.Name
				}
				problem = fmt.Sprintf("nodes-control took over the service %q instead of %s", name, home.Service)
				err = errors.New(problem)
				continue
			}
		} else if outcome != nodescontrol.OutcomePending {
			break
		}
		if time.Now().After(until) {
			if rErr == nil {
				rErr = errors.New("nodes-control has no result yet for the takeover of " + home.Service)
			}
			return notKnown{rErr}
		}
		if !pause(ctx, d.Nodes.Pace.Poll) {
			return ctx.Err()
		}
	}
	problem = "the takeover failed: " + problem
	return errors.Join(errors.New(problem), d.finishHandback(ctx, home, problem, pace))
}

// finishHandback asks nodes-control to leave the service alone, and waits until it says that it does.
func (d *Driver) finishHandback(ctx context.Context, home homes.Home, problem string, pace Pace) error {
	home.State, home.Problem = homes.HandingBack, problem
	if err := d.Nodes.Homes.Set(ctx, home); err != nil {
		return err
	}
	if err := d.ask(ctx, pace, func() error { _, err := d.Nodes.Client.HandBack(ctx, home.ID); return err }); err != nil {
		return err
	}
	if err := d.awaitUnknown(ctx, home, pace.Busy); err != nil {
		return err
	}
	f, _, err := d.settled(ctx, home.Service, func(f fact, _ bool) bool { return !f.has() })
	switch {
	case err != nil:
		return notKnown{fmt.Errorf("it is not known whether %s still has the label of nodes-control: %w", home.Service, err)}
	case f.has():
		// nodes-control has no such service, as after it lost its database, and its label is still there. A deployment
		// requests the service again under its id.
		home.State = homes.Nodes
		home.Problem = strings.TrimPrefix(home.Problem+"; nodes-control did not know this service, which still has its label", "; ")
	default:
		home.State, home.ID = homes.Docker, ""
	}
	return d.Nodes.Homes.Set(ctx, home)
}
