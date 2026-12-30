package swarm

// The services at nodes-control (qits-5343, qits-5768), which writes them for this deployer. A service that it does not
// have yet, such as one that a bootstrap started by hand, is not changed here before nodes-control has taken it over.
//
// nodes-control that does not answer has said nothing: what was asked for may be done, under way or lost. So
// it is asked again. A definition is not sent a second time unread: when
// nodes-control has a request of the deployment, its result is the verdict (qits-5908). To nodes-control the same
// definition can be a new one: once it has put the version before back, or when a field has changed since.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// Pace is how long nodes-control may be silent, or busy, until an operation ends without an answer.
type Pace struct {
	Poll       time.Duration // between two questions; there is no stream for services (nodes-73)
	Patience   time.Duration // with a call that is not answered
	Busy       time.Duration // for the generation before, and for a takeover
	Away       time.Duration // while a result is waited for
	Overdue    time.Duration // for a result, beyond twice the timeout of the deployment
	Removal    time.Duration
	LabelsGone time.Duration // for the swarm to show what nodes-control has confirmed
	Fresh      time.Duration // that what runs is not asked again (look)
	Failed     time.Duration // the same after there was no answer
	Asked      time.Duration // for a comparison on the worker
	Compared   time.Duration // for one beside it
	Unanswered time.Duration // without any comparison, until a deployment gives up
}

var usualPace = Pace{
	Poll: 2 * time.Second, Patience: 15 * time.Second, Busy: 2 * time.Minute, Away: time.Minute,
	Overdue: time.Minute, Removal: 3 * time.Minute, LabelsGone: 30 * time.Second, Fresh: time.Second, Failed: 3 * time.Second,
	Asked: 5 * time.Second, Compared: 25 * time.Second, Unanswered: 15 * time.Minute,
}

// NodesHome is what the driver needs to have services written by nodes-control.
type NodesHome struct {
	Homes  *homes.Homes
	Client *nodescontrol.Client
	// Swarm is how nodes-control knows the platform's own swarm. Empty is found out (findSwarm).
	Swarm string
	// Username and Password are what a node pulls an image of the platform's registry with.
	Username string
	Password nodescontrol.Secret
	// KeepCopies are the applications whose hand-started copy is never replaced: without it the successor cannot
	// be made.
	KeepCopies []string
	// NewToken gets a new token for Client, nil when it needs none. Without it a deployment that replaces
	// qits-idp could be left with one that ends before the successor is requested.
	NewToken func(context.Context) error
	// Pace is the usual one when it is zero.
	Pace Pace

	mu   sync.Mutex
	seen string // the swarm that was found

	changes    atomic.Int64 // how often this process has asked for a change
	lookMu     sync.Mutex   // never held during a call
	looked     *lookup      // the last one that has ended
	looking    *lookup      // the last one that was begun, nil once it has ended
	blindSince time.Time    // when look began to fail
	blindTold  bool
	silent     map[string]silence // of the other swarms that say nothing, by id

	// quiet is true from when nodes-control used up a patience until it answers again. Meanwhile nothing has
	// patience with it, so that a silence holds the deploy worker once and not once for each service.
	quiet atomic.Bool

	replacing sync.Map // of replacement by service, see finishReplacements
	ranIn     sync.Map // the swarm of each service that was removed from another one than the platform's own, see homeFor
	questions sync.Map // of *question by service, see wouldTake
}

// UseNodes gives the driver nodes-control. It is called before anything else.
func (d *Driver) UseNodes(n *NodesHome) {
	if n.Pace == (Pace{}) {
		n.Pace = usualPace
	}
	d.Nodes = n
}

// HasNodes reports whether there is a nodes-control.
func (d *Driver) HasNodes() bool {
	return d.Nodes != nil && d.Nodes.Client != nil && d.Nodes.Client.BaseURL != ""
}

// NodesClient returns the nodes-control client, or nil when not configured.
func (d *Driver) NodesClient() *nodescontrol.Client {
	if !d.HasNodes() {
		return nil
	}
	return d.Nodes.Client
}

// HomeOf is the home of a service, or of its seed twin when only that one is away.
func (d *Driver) HomeOf(name string) homes.Home {
	if d.Nodes == nil {
		return homes.Home{Service: name, State: homes.Docker}
	}
	home := d.Nodes.Homes.Of(name)
	if home.State == homes.Docker {
		if twin := d.Nodes.Homes.Of(copyOf(name)); twin.State != homes.Docker {
			return twin
		}
	}
	return home
}

func (d *Driver) away(name string) (homes.Home, bool) {
	home := d.HomeOf(name)
	return home, home.State != homes.Docker
}

// ErrNotKnown marks the error of an operation whose outcome is not known, as nodes-control did not answer or
// was not done with what came before. It is neither done nor refused, and is to be asked for again.
var ErrNotKnown = errors.New("nodes-control has not said what became of it")

type notKnown struct{ cause error }

func (n notKnown) Error() string        { return n.cause.Error() }
func (n notKnown) Unwrap() error        { return n.cause }
func (n notKnown) Is(target error) bool { return target == ErrNotKnown }

func moving(home homes.Home) error {
	return notKnown{fmt.Errorf("%s is %s at nodes-control, and waits for that", home.Service, home.State)}
}

func pause(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

// ask makes a call until nodes-control has answered it, for as long as the patience of pace lasts, and once while
// it is quiet. Each try has to be the same request.
func (d *Driver) ask(ctx context.Context, pace Pace, call func() error) error {
	begun := time.Now()
	silent := begun
	for {
		err := call()
		if err != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		if !nodescontrol.Silent(err) {
			d.Nodes.quiet.Store(false)
		}
		switch {
		case err == nil:
			return nil
		case nodescontrol.Silent(err):
			if d.Nodes.quiet.Load() || time.Since(silent) > pace.Patience {
				d.Nodes.quiet.Store(true)
				return notKnown{err}
			}
		case nodescontrol.Is(err, nodescontrol.CodeUpdateRunning):
			silent = time.Now()
			if time.Since(begun) > pace.Busy {
				return notKnown{err}
			}
		default:
			return err
		}
		if !pause(ctx, d.Nodes.Pace.Poll) {
			return ctx.Err()
		}
	}
}

// notAtNodes is the refusal to change a service that nodes-control does not have.
func notAtNodes(service string) error {
	return fmt.Errorf("nodes-control does not have the service %s, so it was not changed: move it there first (`qits deployments homes move --to nodes`)", service)
}

// homeOfLive is the home of a service that is to be changed where it runs. Any other than at nodes-control is an error.
func (d *Driver) homeOfLive(ctx context.Context, name string) (homes.Home, error) {
	home, away := d.away(name)
	if away {
		return home, nil
	}
	if _, _, err := d.lookPatiently(ctx, name); err != nil {
		return home, err
	}
	f, there, err := d.findLive(ctx, name)
	switch {
	case err != nil:
		return home, err
	case !there:
		return home, fmt.Errorf("there is no service %s", name)
	}
	return home, notAtNodes(f.name)
}

// applyNodes requests s as the service's next version. fresh is a home that was stored just now.
func (d *Driver) applyNodes(ctx context.Context, s ServiceSpec, home homes.Home, fresh bool) (ApplyOutcome, error) {
	if home.State != homes.Nodes {
		return "", moving(home)
	}
	isSelf, err := d.IsSelf(ctx, home.Service)
	if err != nil && !d.ServiceGone(ctx, home.Service) {
		return "", fmt.Errorf("%s was not changed, since it may be this deployer's own service: %w", home.Service, err)
	}
	if isSelf && s.RenamedFrom != "" {
		return "", fmt.Errorf("cannot rename own service %s from %s in-place", home.Service, s.RenamedFrom)
	}
	if !fresh && !s.PutsBack {
		// Before anything else: what follows compares with the live service, which may have been put back since.
		requested := false
		if err := d.ask(ctx, d.Nodes.Pace, func() (err error) { requested, err = d.requested(ctx, home, s.DeploymentID); return err }); err != nil {
			return "", err
		}
		if requested {
			d.replacementRequested(s)
			if isSelf {
				return ApplyHandedOff, nil
			}
			return ApplyApplied, nil
		}
	}
	def, err := d.definition(ctx, s, home.Service)
	if err != nil {
		return "", err
	}
	req := def.req
	if def.lost {
		var c nodescontrol.Comparison
		if err := d.ask(ctx, d.Nodes.Pace, func() (err error) { c, err = d.Nodes.Client.Compare(ctx, req); return err }); err != nil {
			return "", err
		}
		if err := refuseLosses(s, home.Service, c); err != nil {
			return "", err
		}
	} else if err := refuseDroppedMounts(s, home.Service, def.byHand, def.mounts, requestedMounts(req)); err != nil {
		return "", err
	}
	if r, prepared := d.Nodes.replacing.Load(s.ServiceName); prepared && r.(replacement).spec.DeploymentID != s.DeploymentID {
		if later := r.(replacement).spec.DeploymentID; later > s.DeploymentID { // both begin with the time
			err := fmt.Errorf("the later deployment %s of %s comes first", later, s.ServiceName)
			if at := r.(replacement).requested; !at.IsZero() && time.Since(at) > d.Nodes.Pace.Unanswered {
				return "", err // it was requested, and has not gone on
			}
			return "", notKnown{err}
		}
		d.Nodes.replacing.Store(s.ServiceName, replacement{spec: s, req: req}) // the version before is not requested again
	}
	if home.Service == s.ServiceName {
		if err := d.removeCopy(ctx, s, home, fresh, req); err != nil {
			return "", err
		}
	}
	// Who is busy with the version before is asked again beside the worker (ReadyAtNodes).
	pace := d.Nodes.Pace
	pace.Busy = pace.Patience
	err = d.putNodes(ctx, s, home, fresh, req, pace)
	switch {
	case err == nil:
		d.replacementRequested(s)
	case !errors.Is(err, ErrNotKnown):
		d.Nodes.replacing.Delete(s.ServiceName)
	case fresh && (s.PutsBack || s.TakesOverPredecessor):
		// What served before was removed for it, so it is requested as soon as nodes-control answers.
		d.Nodes.replacing.Store(s.ServiceName, replacement{spec: s, req: req})
	}
	if err != nil {
		return "", err
	}
	if isSelf {
		return ApplyHandedOff, nil
	}
	return ApplyApplied, nil
}

// NodesAnswer asks nodes-control for anything at all when it was quiet, and reports whether it answers. The
// deploy worker does not wait for this one.
func (d *Driver) NodesAnswer(ctx context.Context) bool {
	if !d.Nodes.quiet.Load() {
		return true
	}
	_, _, err := d.Nodes.Client.Get(ctx, ids.New().String())
	if nodescontrol.Silent(err) {
		return false
	}
	d.Nodes.quiet.Store(false)
	return true
}

// ReadyAtNodes reports whether a request for a service would be begun and decided now: it is in no move, nodes-control
// answers and says what runs in its swarm, a manager of the swarm calls it, and nothing is under way there.
func (d *Driver) ReadyAtNodes(ctx context.Context, service string) bool {
	home, away := d.away(service)
	if away && home.State != homes.Nodes || !d.NodesAnswer(ctx) {
		return false
	}
	if _, err := d.lookAt(ctx, home.Service); err != nil || !away {
		return err == nil
	}
	svc, found, err := d.Nodes.Client.Get(ctx, home.ID)
	if err != nil {
		if ctx.Err() == nil && nodescontrol.Silent(err) {
			d.Nodes.quiet.Store(true)
		}
		return false
	}
	if found && (svc.State == nodescontrol.StateSwarmAway || svc.State == nodescontrol.StateEnding || svc.Result != nil && svc.Result.Outcome == nodescontrol.OutcomePending) {
		return false
	}
	return d.askBeside(ctx, service)
}

// RequestedAtNodes reports whether nodes-control has a request for that deployment of a service that is at
// home there. known is false while it does not say.
func (d *Driver) RequestedAtNodes(ctx context.Context, service, deployment string) (has, known bool) {
	home := d.HomeOf(service)
	err := d.ask(ctx, d.Nodes.Pace, func() (err error) { has, err = d.requested(ctx, home, deployment); return err })
	return has, err == nil
}

// requested reports whether nodes-control has a definition of that deployment, decided or not.
func (d *Driver) requested(ctx context.Context, home homes.Home, deployment string) (bool, error) {
	results, _, err := d.Nodes.Client.Results(ctx, home.ID, deployment)
	_, has := deployResult(results, deployment)
	return has, err
}

// deployResult is the newest result of the definition of the deployment with one of these names. Those of others are
// left out here too, whatever nodes-control was asked for.
func deployResult(results []nodescontrol.Result, names ...string) (nodescontrol.Result, bool) {
	for _, r := range results {
		if namesOne(r, names...) {
			return r, true
		}
	}
	return nodescontrol.Result{}, false
}

// awaitNodes waits for the result of s's deployment. ConvergeUnknown is no verdict.
func (d *Driver) awaitNodes(ctx context.Context, s ServiceSpec, home homes.Home, timeout time.Duration, healthy func()) ConvergeResult {
	if timeout <= 0 {
		timeout = d.Cfg.HealthTimeout
	}
	overdue := time.Now().Add(2*(timeout+d.RollingTime(s.Replicas)) + d.Nodes.Pace.Overdue)
	return d.awaitResult(ctx, s, home, overdue, fmt.Sprintf("nodes-control has no result for %s after %s", home.Service, 2*timeout+d.Nodes.Pace.Overdue), healthy)
}

// awaitResult is awaitNodes until overdue, which late then says. It asks at least once.
func (d *Driver) awaitResult(ctx context.Context, s ServiceSpec, home homes.Home, overdue time.Time, late string, healthy func()) ConvergeResult {
	unknown := func(why string) ConvergeResult {
		return ConvergeResult{Status: ConvergeUnknown, Detail: why, Event: why}
	}
	if home.State != homes.Nodes {
		return unknown(moving(home).Error())
	}
	asked, names := s.DeploymentID, []string{s.DeploymentID}
	if s.RestoredAfter != "" { // whichever of its names it was requested by
		asked, names = "", append(names, RestoreName(s.DeploymentID, s.RestoredAfter))
	}
	heard := time.Now() // of nodes-control
	for i := 1; ; i++ {
		results, found, err := d.Nodes.Client.Results(ctx, home.ID, asked)
		if ctx.Err() != nil {
			return ConvergeResult{Status: ConvergeFailed, Detail: ctx.Err().Error(), Event: ctx.Err().Error()}
		}
		if !nodescontrol.Silent(err) {
			d.Nodes.quiet.Store(false)
		}
		why := ""
		switch {
		case err != nil:
			why = d.redactor(s)(err.Error())
		case !found:
			return unknown("nodes-control does not know the service " + home.Service + " any more; it is requested again")
		default:
			r, has := deployResult(results, names...)
			if !has {
				why := "nodes-control has no request of this deployment"
				return ConvergeResult{Status: ConvergeFailed, Detail: why, Event: why}
			}
			if r.Outcome != nodescontrol.OutcomePending {
				if r.Outcome == nodescontrol.OutcomeHealthy && home.Problem != "" {
					home.Problem = "" // of an earlier move
					if err := d.Nodes.Homes.Set(ctx, home); err != nil {
						d.log().Warn("the problem of a home that is solved could not be cleared", "service", home.Service, "error", err)
					}
				}
				if r, prepared := d.Nodes.replacing.Load(s.ServiceName); prepared && r.(replacement).spec.DeploymentID == s.DeploymentID {
					d.Nodes.replacing.Delete(s.ServiceName)
				}
				d.changed()
				return d.verdict(s, r)
			}
			if r.HealthySince != nil && healthy != nil {
				healthy()
				healthy = nil
			}
			heard = time.Now()
			if i%10 == 1 {
				if svc, _, err := d.Nodes.Client.Get(ctx, home.ID); err == nil && svc.State == nodescontrol.StateSwarmAway {
					return unknown("no manager of the swarm has called nodes-control for a minute")
				}
			}
		}
		if why != "" && (time.Since(heard) > d.Nodes.Pace.Away || nodescontrol.Silent(err) && d.Nodes.quiet.Load()) {
			d.Nodes.quiet.Store(nodescontrol.Silent(err))
			return unknown(why)
		}
		if time.Now().After(overdue) {
			return unknown(late)
		}
		if !pause(ctx, d.Nodes.Pace.Poll) {
			return ConvergeResult{Status: ConvergeFailed, Detail: ctx.Err().Error(), Event: ctx.Err().Error()}
		}
	}
}

// verdict is a result as a deployment's: the sentence, and the failed tasks, each with the end of its log. The Event has
// no line of any log.
func (d *Driver) verdict(s ServiceSpec, r nodescontrol.Result) ConvergeResult {
	status, sentence := ConvergeFailed, "the new version failed"
	switch r.Outcome {
	case nodescontrol.OutcomeHealthy:
		return ConvergeResult{Status: ConvergeHealthy, Kept: r.Kept}
	case nodescontrol.OutcomeRolledBack:
		status, sentence = ConvergeRolledBack, "the successor never went healthy"
	case nodescontrol.OutcomeSuperseded:
		sentence = "nodes-control was asked for another version before it began this one"
	}
	clean := d.redactor(s)
	if r.Problem != nil && *r.Problem != "" {
		sentence = *r.Problem
	}
	if r.Reason != nil && *r.Reason != "" {
		sentence += " (" + *r.Reason + ")"
	}
	var detail, event strings.Builder
	both := func(text string) {
		detail.WriteString(text)
		event.WriteString(text)
	}
	storable := func(text string) string {
		return strings.ReplaceAll(strings.ToValidUTF8(text, "?"), "\x00", "")
	}
	both(clean(storable(sentence)))
	for i, t := range r.FailedTasks {
		if i == 0 {
			of := ""
			if s.ImageRef != "" {
				of = " of " + s.ImageRef
			}
			both("\nfailed tasks" + of + " (newest first):")
		}
		both("\n--- task " + t.ID + ": " + t.State)
		if t.Error != nil && *t.Error != "" {
			both(" — " + head(clean(storable(*t.Error)), maxTaskError))
		}
		out := ""
		if t.Log != nil {
			out = tail(clean(storable(*t.Log)), maxTaskLog)
		}
		if out == "" {
			out = "(no output)"
		}
		detail.WriteString("\n" + out)
	}
	if len(r.FailedTasks) > 0 {
		detail.WriteString(fmt.Sprintf("\n(nodes-control keeps %d failed tasks at most. The present tasks: qits swarm services show --service %s; the whole log of one: qits swarm containers logs)",
			failedTasksKept, d.HomeOf(s.ServiceName).Service))
	}
	return ConvergeResult{Status: status, Detail: head(detail.String(), maxEvidence), Event: head(event.String(), maxEvidence)}
}

// leverNodes is a restart, a scale or a rollback of a service that is at home at nodes-control. call is given
// the same deployment each time, so that a lost answer does not do it twice.
func (d *Driver) leverNodes(ctx context.Context, home homes.Home, do, deployment string, call func(deployment string) error) error {
	if home.State != homes.Nodes {
		return fmt.Errorf("could not %s: %w", do, moving(home))
	}
	if deployment == "" {
		deployment = ids.New().String()
	}
	if err := d.ask(ctx, d.Nodes.Pace, func() error { return call(deployment) }); err != nil {
		return fmt.Errorf("could not %s %s through nodes-control: %w", do, home.Service, err)
	}
	d.changed()
	return nil
}

// removeAtNodes removes a service there, and returns once its tasks have ended. One whose removal has begun is looked at
// once: FinishMoves goes on with it.
func (d *Driver) removeAtNodes(ctx context.Context, home homes.Home) error {
	if home.State != homes.Nodes && home.State != homes.Removing {
		return moving(home)
	}
	pace := d.Nodes.Pace
	if home.State == homes.Removing {
		pace.Patience, pace.Busy, pace.Removal = 0, 0, 0
	}
	home.State, home.Problem = homes.Removing, ""
	if err := d.Nodes.Homes.Set(ctx, home); err != nil {
		return err
	}
	return d.finishRemoval(ctx, home, pace)
}

// finishRemoval asks for the removal and waits until nodes-control has confirmed it, which it does once the tasks have
// ended.
func (d *Driver) finishRemoval(ctx context.Context, home homes.Home, pace Pace) error {
	if err := d.ask(ctx, pace, func() error { _, err := d.Nodes.Client.Remove(ctx, home.ID); return err }); err != nil {
		return fmt.Errorf("nodes-control did not take the removal of %s: %w", home.Service, err)
	}
	if err := d.awaitUnknown(ctx, home, pace.Removal); err != nil {
		return err
	}
	f, there, err := d.settled(ctx, home.Service, func(_ fact, there bool) bool { return !there })
	switch {
	case err != nil:
		return notKnown{fmt.Errorf("it is not known whether %s is gone: %w", home.Service, err)}
	case !there:
		d.Nodes.replacing.Delete(home.Service)
		if home.Swarm == "" {
			d.Nodes.ranIn.Delete(home.Service)
		} else {
			d.Nodes.ranIn.Store(home.Service, home.Swarm)
		}
		return d.Nodes.Homes.Forget(ctx, home.Service)
	}
	// nodes-control says that it has no such service, as after it lost its database.
	home.Problem = "nodes-control did not know this service when it was to remove it"
	if f.has() {
		// The service still has its label, so a deployment requests it again under the same id.
		home.State = homes.Nodes
		return errors.Join(fmt.Errorf("%s, and %s still runs: remove it there (`qits nodes orphans remove`), or deploy it again before it is removed", home.Problem, home.Service),
			d.Nodes.Homes.Set(ctx, home))
	}
	home.State, home.ID = homes.Docker, ""
	return errors.Join(fmt.Errorf("%s: %w", home.Problem, notAtNodes(home.Service)), d.Nodes.Homes.Set(ctx, home))
}

// settled looks at a service until it is as nodes-control has confirmed: the swarm says so a moment later. It gives up
// after Pace.LabelsGone, with what was seen last, and at once when another swarm than the platform's own is silent.
func (d *Driver) settled(ctx context.Context, service string, as func(f fact, there bool) bool) (f fact, there bool, err error) {
	for until := time.Now().Add(d.Nodes.Pace.LabelsGone); ; {
		d.changed()
		f, there, err = d.find(ctx, service)
		if err == nil && as(f, there) || isSilentSwarm(err) || time.Now().After(until) {
			return f, there, err
		}
		if !pause(ctx, d.Nodes.Pace.Poll) {
			return f, there, ctx.Err()
		}
	}
}

// awaitUnknown waits until nodes-control says that it has no such service.
func (d *Driver) awaitUnknown(ctx context.Context, home homes.Home, patience time.Duration) error {
	for until := time.Now().Add(patience); ; {
		_, found, err := d.Nodes.Client.Get(ctx, home.ID)
		if err == nil && !found {
			return nil
		}
		if time.Now().After(until) {
			if err == nil {
				err = fmt.Errorf("nodes-control still has the service %s", home.Service)
			}
			return notKnown{err}
		}
		if !pause(ctx, d.Nodes.Pace.Poll) {
			return ctx.Err()
		}
	}
}
