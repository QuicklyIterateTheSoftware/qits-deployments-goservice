package swarm

// The second home of a service (qits-5343): nodes-control writes it, and this deployer asks for that. What
// the driver does for a service branches here, at the top of each operation, by the service's home. A
// service at home in Docker takes the way it always took.
//
// nodes-control that does not answer has said nothing: what was asked for may be done, under way or lost. So
// it is asked again, and Docker is never the way out. A definition is not sent a second time unread: when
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

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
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
	LabelsGone time.Duration // for Docker to show what nodes-control has confirmed
	Drained    time.Duration // for the tasks of before, beyond their stop grace period
	Asked      time.Duration // for a comparison on the worker
	Compared   time.Duration // for one beside it
	Unanswered time.Duration // without any comparison, until a deployment gives up
}

var usualPace = Pace{
	Poll: 2 * time.Second, Patience: 15 * time.Second, Busy: 2 * time.Minute, Away: time.Minute,
	Overdue: time.Minute, Removal: 3 * time.Minute, LabelsGone: 30 * time.Second, Drained: recreateDrainMargin,
	Asked: 5 * time.Second, Compared: 25 * time.Second, Unanswered: 15 * time.Minute,
}

// NodesHome is what the driver needs to have services written by nodes-control.
type NodesHome struct {
	Homes  *homes.Homes
	Client *nodescontrol.Client
	// Swarm is how nodes-control knows this swarm. Empty is Docker's own id of it.
	Swarm string
	// Username and Password are what a node pulls an image of the platform's registry with.
	Username string
	Password nodescontrol.Secret
	// NewServices is the home of a service that Docker does not have yet. Empty is Docker.
	NewServices homes.State
	// KeepCopies are the applications whose hand-started copy is never replaced: without it the successor cannot
	// be made.
	KeepCopies []string
	// NewToken gets a new token for Client, nil when it needs none. Without it a deployment that replaces
	// qits-idp could be left with one that ends before the successor is requested.
	NewToken func(context.Context) error
	// Pace is the usual one when it is zero.
	Pace Pace

	mu   sync.Mutex
	seen string // Docker's id of the swarm

	// quiet is true from when nodes-control used up a patience until it answers again. Meanwhile nothing has
	// patience with it, so that a silence holds the deploy worker once and not once for each service.
	quiet atomic.Bool

	replacing sync.Map // of replacement by service, see finishReplacements
	questions sync.Map // of *question by service, see wouldTake
	undrained sync.Map // the deployment that has waited in vain for the tasks of before, by service
}

// UseNodes gives services a second home, and guards those that have it from every docker command that this
// driver's Runner is given. It is called before anything else.
func (d *Driver) UseNodes(n *NodesHome) {
	if n.Pace == (Pace{}) {
		n.Pace = usualPace
	}
	d.Nodes = n
	d.Runner = guard{Runner: d.Runner, homes: n.Homes}
}

// HasNodes reports whether there is a nodes-control to give a service to.
func (d *Driver) HasNodes() bool {
	return d.Nodes != nil && d.Nodes.Client != nil && d.Nodes.Client.BaseURL != ""
}

// HomeOf is the home of a service, or of its seed twin when only that one is away.
func (d *Driver) HomeOf(name string) homes.Home {
	if d.Nodes == nil {
		return homes.Home{Service: name, State: homes.Docker}
	}
	home := d.Nodes.Homes.Of(name)
	if home.State == homes.Docker {
		if twin := d.Nodes.Homes.Of("qits_" + name); twin.State != homes.Docker {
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
	return notKnown{fmt.Errorf("%s is %s: it moves between Docker and nodes-control, and waits for that", home.Service, home.State)}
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

// swarmID is how nodes-control knows this swarm.
func (d *Driver) swarmID(ctx context.Context) (string, error) {
	n := d.Nodes
	if n == nil {
		return "", errors.New("nodes-control is not configured")
	}
	if n.Swarm != "" {
		return n.Swarm, nil
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.seen != "" {
		return n.seen, nil
	}
	res, err := d.docker(ctx, "info", "--format", "{{if .Swarm.Cluster}}{{.Swarm.Cluster.ID}}{{end}}")
	if err != nil {
		return "", err
	}
	id := strings.TrimSpace(res.Stdout)
	if res.ExitCode != 0 || id == "" {
		return "", fmt.Errorf("docker did not say which swarm this is: %s", res.Combined())
	}
	n.seen = id
	return id, nil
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
	req, mounted, err := d.definitionOver(ctx, s, home.Service)
	if err != nil {
		return "", err
	}
	if err := d.refuseDroppedMounts(ctx, s, home.Service, mounted, requestedMounts(req)); err != nil {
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
	if home.Service == s.ServiceName && d.newAtNodes() {
		if err := d.removeCopy(ctx, s, home, fresh, req); err != nil {
			return "", err
		}
	}
	// Who is busy with the version before is asked again beside the worker (ReadyAtNodes).
	pace := d.Nodes.Pace
	pace.Busy = pace.Patience
	err = d.putNodes(ctx, s, home, fresh, req, pace)
	if err == nil {
		d.replacementRequested(s)
	} else if !errors.Is(err, ErrNotKnown) {
		d.Nodes.replacing.Delete(s.ServiceName)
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

// ReadyAtNodes reports whether a request for a service would be begun and decided now: it is at home at one of
// the two, nodes-control answers, a manager of the swarm calls it, and nothing is under way there.
func (d *Driver) ReadyAtNodes(ctx context.Context, service string) bool {
	home, away := d.away(service)
	if !away {
		return true
	}
	if home.State != homes.Nodes || !d.NodesAnswer(ctx) {
		return false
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

// deployResult is the newest result of the definition of that deployment. Those of others are left out here too,
// whatever nodes-control was asked for.
func deployResult(results []nodescontrol.Result, deployment string) (nodescontrol.Result, bool) {
	for _, r := range results {
		if r.Operation == nodescontrol.OperationDeploy && r.Deployment != nil && *r.Deployment == deployment {
			return r, true
		}
	}
	return nodescontrol.Result{}, false
}

// awaitNodes waits for the result of s's deployment. ConvergeUnknown is no verdict.
func (d *Driver) awaitNodes(ctx context.Context, s ServiceSpec, home homes.Home, timeout time.Duration, healthy func()) ConvergeResult {
	unknown := func(why string) ConvergeResult {
		return ConvergeResult{Status: ConvergeUnknown, Detail: why, Event: why}
	}
	if home.State != homes.Nodes {
		return unknown(moving(home).Error())
	}
	if timeout <= 0 {
		timeout = d.Cfg.HealthTimeout
	}
	overdue := time.Now().Add(2*(timeout+d.RollingTime(s.Replicas)) + d.Nodes.Pace.Overdue)
	heard := time.Now() // of nodes-control
	for i := 1; ; i++ {
		results, found, err := d.Nodes.Client.Results(ctx, home.ID, s.DeploymentID)
		if ctx.Err() != nil {
			return ConvergeResult{Status: ConvergeFailed, Detail: ctx.Err().Error(), Event: ctx.Err().Error()}
		}
		if !nodescontrol.Silent(err) {
			d.Nodes.quiet.Store(false)
		}
		why := ""
		switch {
		case err != nil:
			why = d.redactor(ctx, s)(err.Error())
		case !found:
			return unknown("nodes-control does not know the service " + home.Service + " any more; it is requested again")
		default:
			r, has := deployResult(results, s.DeploymentID)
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
				return d.verdict(ctx, s, r)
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
			return unknown(fmt.Sprintf("nodes-control has no result for %s after %s", home.Service, 2*timeout+d.Nodes.Pace.Overdue))
		}
		if !pause(ctx, d.Nodes.Pace.Poll) {
			return ConvergeResult{Status: ConvergeFailed, Detail: ctx.Err().Error(), Event: ctx.Err().Error()}
		}
	}
}

// verdict is a result as a deployment's: the sentence, and the failed tasks as failure tells them.
func (d *Driver) verdict(ctx context.Context, s ServiceSpec, r nodescontrol.Result) ConvergeResult {
	status, sentence := ConvergeFailed, "the new version failed"
	switch r.Outcome {
	case nodescontrol.OutcomeHealthy:
		return ConvergeResult{Status: ConvergeHealthy, Kept: r.Kept}
	case nodescontrol.OutcomeRolledBack:
		status, sentence = ConvergeRolledBack, "the successor never went healthy"
	case nodescontrol.OutcomeSuperseded:
		sentence = "nodes-control was asked for another version before it began this one"
	}
	clean := d.redactor(ctx, s)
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
			both("\nfailed tasks of " + s.ImageRef + " (newest first):")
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
	return nil
}

func (d *Driver) removeAtNodes(ctx context.Context, home homes.Home) error {
	if home.State != homes.Nodes && home.State != homes.Removing {
		return moving(home)
	}
	if home.State == homes.Nodes {
		home.State, home.Problem = homes.Removing, ""
		if err := d.Nodes.Homes.Set(ctx, home); err != nil {
			return err
		}
	}
	if err := d.finishRemoval(ctx, home, d.Nodes.Pace); err != nil {
		return err
	}
	if d.HomeOf(home.Service).State == homes.Docker && !d.ServiceGone(ctx, home.Service) {
		return fmt.Errorf("nodes-control does not know %s any more and Docker still has it, so its home is Docker again: remove it once more", home.Service)
	}
	return nil
}

// finishRemoval asks for the removal and waits until nodes-control has confirmed it.
func (d *Driver) finishRemoval(ctx context.Context, home homes.Home, pace Pace) error {
	if err := d.ask(ctx, pace, func() error { _, err := d.Nodes.Client.Remove(ctx, home.ID); return err }); err != nil {
		return fmt.Errorf("nodes-control did not take the removal of %s: %w", home.Service, err)
	}
	if err := d.awaitUnknown(ctx, home, pace.Removal); err != nil {
		return err
	}
	for until := time.Now().Add(d.Nodes.Pace.LabelsGone); ; {
		if d.ServiceGone(ctx, home.Service) {
			return d.Nodes.Homes.Forget(ctx, home.Service)
		}
		if time.Now().After(until) {
			break
		}
		if !pause(ctx, d.Nodes.Pace.Poll) {
			return ctx.Err()
		}
	}
	if !d.ServiceExists(ctx, home.Service) {
		return notKnown{fmt.Errorf("docker does not say whether %s is gone", home.Service)}
	}
	// nodes-control says that it has no such service, as after it lost its database: nobody else writes it.
	home.State, home.ID = homes.Docker, ""
	home.Problem = "nodes-control did not know this service when it was to remove it"
	return d.Nodes.Homes.Set(ctx, home)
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

// serviceLabelled reports whether the live service still carries nodes-control's label.
func (d *Driver) serviceLabelled(ctx context.Context, service string) (labelled, known bool) {
	labels, ok := d.serviceLabels(ctx, service)
	return labels[nodescontrol.LabelID] != "", ok
}

// taskTemplateDeployment is the deployment that the present task template of a service was made for, when the
// service is s's: nodes-control keeps the tasks of a version that changes nothing, and with them the template.
func (d *Driver) taskTemplateDeployment(ctx context.Context, s ServiceSpec) string {
	const label = `"` + domain.LabelDeployment + `"`
	res, err := d.docker(ctx, "service", "inspect", "--format",
		"{{index .Spec.Labels "+label+"}}|{{index .Spec.TaskTemplate.ContainerSpec.Labels "+label+"}}", s.ServiceName)
	if err != nil || res.ExitCode != 0 {
		return ""
	}
	dep, tasks, _ := strings.Cut(strings.TrimSpace(res.Stdout), "|")
	if strings.TrimSpace(dep) != s.DeploymentID {
		return ""
	}
	return strings.TrimSpace(tasks)
}
