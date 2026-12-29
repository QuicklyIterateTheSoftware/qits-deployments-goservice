package swarm

// The home of a service that Docker does not have yet, and the way of a hand-started copy (qits-5767). The
// bootstrap of a platform starts some services by hand, as qits_<name>. Where nodes-control writes new
// services, the first deployment of one has it remove that copy and make the service.
//
// The home of the service itself is stored first. So whatever breaks off after that is found again: a
// service whose home is nodes, beside which there is a copy, still has to lose the copy.

import (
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
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// deployer is who changed a home when nobody asked for it.
const deployer = "qits-deployments"

// copyOf is the name of the hand-started copy of a service.
func copyOf(service string) string { return "qits_" + service }

// newAtNodes reports whether nodes-control makes the services that Docker does not have.
func (d *Driver) newAtNodes() bool { return d.HasNodes() && d.Nodes.NewServices == homes.Nodes }

// serviceMissing reports whether docker answered that it has no service of exactly this name.
func (d *Driver) serviceMissing(ctx context.Context, name string) bool {
	return noSuchService(d.docker(ctx, "service", "inspect", "--format", "{{.ID}}", name))
}

// firstHome stores nodes-control as the home of a service that Docker does not have, before anything is asked
// of nodes-control. A service that is there keeps its home, and so do this deployer's own, one that takes over
// from its predecessor, which happens in Docker, and one that is put back there.
func (d *Driver) firstHome(ctx context.Context, s ServiceSpec) (home homes.Home, away bool, err error) {
	if !d.newAtNodes() || s.TakesOverPredecessor || s.PutsBack || d.ServiceExists(ctx, s.ServiceName) {
		return home, false, nil
	}
	if !d.serviceMissing(ctx, s.ServiceName) {
		return home, false, fmt.Errorf("docker did not say whether the service %s is there; nothing was changed", s.ServiceName)
	}
	switch self, err := d.IsSelf(ctx, s.ServiceName); {
	case err != nil:
		return home, false, fmt.Errorf("%s was not changed, since it may be this deployer's own service: %w", s.ServiceName, err)
	case self:
		return home, false, nil
	}
	home = homes.Home{Service: s.ServiceName, Application: s.ApplicationID, State: homes.Nodes, ID: ids.New().String(), ChangedBy: deployer}
	return home, true, d.Nodes.Homes.Set(ctx, home)
}

// removeCopy has nodes-control take over and remove the hand-started copy of s's service, if there is one, once
// it would take req. An error that is not ErrNotKnown leaves the copy as it is. The home of the service itself is
// then forgotten, unless nodes-control may have the service under it: a new id would find its name taken.
func (d *Driver) removeCopy(ctx context.Context, s ServiceSpec, home homes.Home, fresh bool, req nodescontrol.Request) error {
	twin := copyOf(s.ServiceName)
	if d.Nodes.Homes.Of(twin).State == homes.Docker && d.serviceMissing(ctx, twin) {
		return nil
	}
	err := d.dropCopy(ctx, s, twin, home, req)
	if err != nil && !errors.Is(err, ErrNotKnown) && ctx.Err() == nil {
		d.Nodes.replacing.Delete(s.ServiceName)
		if fresh || d.serviceMissing(ctx, s.ServiceName) && d.Forgotten(ctx, home) == nil {
			return errors.Join(err, d.Nodes.Homes.Forget(ctx, s.ServiceName))
		}
	}
	return err
}

func (d *Driver) dropCopy(ctx context.Context, s ServiceSpec, twin string, home homes.Home, req nodescontrol.Request) error {
	if slices.Contains(d.Nodes.KeepCopies, s.ApplicationName) {
		return fmt.Errorf("%s cannot be replaced, since its successor needs it to be made: move it to nodes first, and it keeps its name", twin)
	}
	if err := d.refuseSelf(ctx, "remove", twin); err != nil {
		return err
	}
	state := d.Nodes.Homes.Of(twin).State
	if state == homes.Docker {
		labels, ok := d.serviceLabels(ctx, twin)
		if !ok {
			return fmt.Errorf("docker does not say which labels %s has; nothing was changed", twin)
		}
		if err := HandStarted(labels, s.ApplicationID, s.EnvironmentName, s.ApplicationName); err != nil {
			return fmt.Errorf("%s is in the way of %s and was not removed: %w", twin, s.ServiceName, err)
		}
	}
	if state != homes.Removing {
		if !d.serviceMissing(ctx, twin) {
			twinMounts, read := d.inspectMounts(ctx, twin)
			if !read {
				return fmt.Errorf("the mounts of the live service %s could not be read; it was not changed", twin)
			}
			if err := d.refuseDroppedMounts(ctx, s, twin, twinMounts, requestedMounts(req)); err != nil {
				return err
			}
		}
		if err := d.wouldTake(ctx, home, req, twin); err != nil {
			return err
		}
		if d.Nodes.NewToken != nil {
			if err := d.Nodes.NewToken(ctx); err != nil {
				return notKnown{fmt.Errorf("%s was not removed, since there is no new token to request its successor with: %w", twin, err)}
			}
		}
	}
	d.Nodes.replacing.Store(s.ServiceName, replacement{spec: s, req: req})
	if state == homes.Docker {
		d.log().Info("nodes-control removes the hand-started copy before it makes the successor", "copy", twin, "service", s.ServiceName)
		if err := d.MoveToNodes(ctx, ServiceSpec{ServiceName: twin, ApplicationID: s.ApplicationID}, deployer); err != nil {
			return err
		}
	}
	return d.RemoveService(ctx, twin)
}

// question is what nodes-control is asked before the copy twin of a service goes: whether it would take req after
// that. It is of one deployment, and never changed once it is stored.
type question struct {
	req      nodescontrol.Request
	twin     string
	since    time.Time // when it was asked for the first time
	why      string    // there is no answer yet, "" when there is one
	answer   nodescontrol.Comparison
	refusal  error // instead of an answer; ErrNotKnown when nodes-control itself, or a manager, was not to be had
	answered time.Time
}

// answerHolds is how long an answer that was got beside the worker is good for.
const answerHolds = time.Minute

// putQuestion asks q for as long as within. The manager of the swarm answers it, which takes up to 20 s.
func (d *Driver) putQuestion(ctx context.Context, q question, within time.Duration) *question {
	asking, cancel := context.WithTimeout(ctx, within)
	defer cancel()
	q.why, q.refusal, q.answered = "", nil, time.Time{}
	var last error
	err := d.ask(asking, d.Nodes.Pace, func() (err error) {
		defer func() { last = err }()
		q.answer, err = d.Nodes.Client.Compare(asking, q.req, q.twin)
		switch {
		case nodescontrol.Is(err, nodescontrol.CodeNoAnswer):
			q.why, err = err.Error(), nil // nodes-control itself does answer
		case nodescontrol.Is(err, nodescontrol.CodeNodeAway):
			q.refusal, err = notKnown{err}, nil
		}
		return err
	})
	switch c := q.answer; {
	case err != nil && asking.Err() != nil && last != nil && !errors.Is(last, context.DeadlineExceeded):
		q.refusal = notKnown{last}
	case err != nil && asking.Err() != nil:
		q.why = fmt.Sprintf("no answer within %s", within)
	case err != nil:
		q.refusal = err
	case q.why != "" || q.refusal != nil:
	case c.Problem != nil && *c.Problem != "":
		q.why = *c.Problem
	case c.Found == nil:
		q.why = "the answer has no comparison"
	}
	if q.why == "" {
		q.answered = time.Now()
	}
	return &q
}

// askBeside asks a question again that had no answer on the worker, and reports whether the worker can go on: with
// the answer, or since it has waited for too long.
func (d *Driver) askBeside(ctx context.Context, service string) bool {
	v, open := d.Nodes.questions.Load(service)
	if !open || v.(*question).why == "" {
		return true
	}
	q := d.putQuestion(ctx, *v.(*question), d.Nodes.Pace.Compared)
	if ctx.Err() != nil || !d.Nodes.questions.CompareAndSwap(service, v, q) {
		return false
	}
	return q.why == "" || time.Since(q.since) > d.Nodes.Pace.Unanswered
}

// wouldTake is nil when nodes-control has said that it would take req once the service twin is gone. An older one
// does not say whether there is room. A deployment asks once on the worker, for a short time, and after that
// only beside it.
func (d *Driver) wouldTake(ctx context.Context, home homes.Home, req nodescontrol.Request, twin string) error {
	var q *question
	if v, open := d.Nodes.questions.Load(home.Service); open && v.(*question).req.Deployment == req.Deployment {
		q = v.(*question)
		if q.why == "" && time.Since(q.answered) > answerHolds {
			again := *q
			again.why, again.since = "its answer is too old", time.Now()
			q = &again
		}
	} else {
		q = d.putQuestion(ctx, question{req: req, twin: twin, since: time.Now()}, d.Nodes.Pace.Asked)
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if q.why != "" {
		if waited := time.Since(q.since); waited > d.Nodes.Pace.Unanswered {
			d.Nodes.questions.Delete(home.Service)
			return fmt.Errorf("nodes-control did not say in %s whether it would take the successor of %s, so it was not removed: %s", waited.Round(time.Second), twin, q.why)
		}
		d.Nodes.questions.Store(home.Service, q)
		return notKnown{fmt.Errorf("it did not say whether it would take the successor of %s, which is not removed before that: %s", twin, q.why)}
	}
	d.Nodes.questions.Delete(home.Service)
	refused := func(why string) error {
		return fmt.Errorf("nodes-control would not take the successor of %s, so it was not removed: %s", twin, why)
	}
	switch c := q.answer; {
	case errors.Is(q.refusal, ErrNotKnown):
		return q.refusal
	case q.refusal != nil:
		return refused(q.refusal.Error())
	case c.Service != nil && *c.Service != home.ID:
		if svc, found, err := d.Nodes.Client.Get(ctx, *c.Service); err != nil || !found || svc.State == nodescontrol.StateEnding {
			return notKnown{fmt.Errorf("nodes-control still has another service %s, %s, which may be ending", home.Service, *c.Service)}
		}
		return refused(fmt.Sprintf("it has another service %s, %s: remove that one there first", home.Service, *c.Service))
	case c.Room != nil && !c.Room.Free:
		return refused(c.Room.Why())
	case !*c.Found && len(c.Problems) > 0: // of a service that is there they are of its update
		return refused("the definition would fail: " + strings.Join(c.Problems, "; "))
	}
	return nil
}

// replacement is the prepared request of a service whose hand-started copy goes.
type replacement struct {
	spec ServiceSpec
	req  nodescontrol.Request
	// requested is when it was. It is kept until its deployment has a result, so that one that is older and
	// waits too is not requested over it.
	requested time.Time
}

// replacementRequested notes that the successor of a hand-started copy was requested, if s is one. Its request is
// not kept.
func (d *Driver) replacementRequested(s ServiceSpec) {
	if _, prepared := d.Nodes.replacing.Load(s.ServiceName); prepared {
		d.Nodes.replacing.Store(s.ServiceName, replacement{spec: ServiceSpec{DeploymentID: s.DeploymentID}, requested: time.Now()})
	}
}

// ReplacesCopy reports whether a deployment of service would have nodes-control remove a hand-started copy.
func (d *Driver) ReplacesCopy(ctx context.Context, service string) bool {
	if !d.newAtNodes() {
		return false
	}
	twin := copyOf(service)
	return d.Nodes.Homes.Of(twin).State != homes.Docker || !d.serviceMissing(ctx, twin)
}

// finishReplacements requests the services whose copy is gone and which could not be requested right after that.
// A deployment is tried again from its start, and that may need what the copy did: a file of the git host, a token
// of qits-idp. So the prepared request is sent without them, and the deployment finds it done. The requests
// have secrets, and so are in memory only: a new process has none.
func (d *Driver) finishReplacements(ctx context.Context, pace Pace) {
	d.Nodes.replacing.Range(func(service, r any) bool {
		if ctx.Err() != nil || d.Nodes.quiet.Load() {
			return false
		}
		name, prepared := service.(string), r.(replacement)
		home := d.Nodes.Homes.Of(name)
		if twin := copyOf(name); d.Nodes.Homes.Of(twin).State != homes.Docker || !d.serviceMissing(ctx, twin) {
			return true // the deployment itself goes on with it
		}
		if home.State != homes.Nodes {
			d.Nodes.replacing.Delete(name)
			return true
		}
		if !prepared.requested.IsZero() {
			return true
		}
		err := d.putNodes(ctx, prepared.spec, home, false, prepared.req, pace)
		if errors.Is(err, ErrNotKnown) || ctx.Err() != nil {
			return true
		}
		if err != nil {
			d.Nodes.replacing.Delete(name)
			d.log().Warn("the successor of a hand-started copy was refused", "service", name, "error", d.redactedError(ctx, prepared.spec, err))
		} else {
			d.replacementRequested(prepared.spec)
			d.log().Info("the successor of a hand-started copy is requested", "service", name)
		}
		return true
	})
}

// HandStarted is nil for the labels of a service that this deployer has not made, and that says which
// application it is, so that nodes-control finds it: by the environment's id, or by its name, as the id
// does not exist yet when a bootstrap starts the first services.
func HandStarted(labels map[string]string, applicationID, environment, app string) error {
	if labels[domain.LabelDeployment] != "" {
		return errors.New("a deployment made it")
	}
	if got, byName := labels[domain.LabelApplication], environment+":"+app; got != applicationID && got != byName {
		return fmt.Errorf("its label %s is %q and not %q", domain.LabelApplication, got, byName)
	}
	return nil
}

// takeoverKey is the value of the label by which nodes-control finds the service with labels that it is to take over.
func takeoverKey(labels map[string]string, application string) string {
	if key := labels[domain.LabelApplication]; key != "" && labels[domain.LabelDeployment] == "" {
		return key
	}
	return application
}

// Retake takes over a hand-started service again whose home is nodes from an earlier life of the platform:
// nodes-control has forgotten that one. It is refused while nodes-control still has it.
func (d *Driver) Retake(ctx context.Context, s ServiceSpec, by string) error {
	if home, away := d.away(s.ServiceName); away {
		if err := d.Forgotten(ctx, home); err != nil {
			return err
		}
		if err := d.Nodes.Homes.Forget(ctx, home.Service); err != nil {
			return err
		}
	}
	return d.MoveToNodes(ctx, s, by)
}

// Forgotten is nil when nodes-control says that it has no such service.
func (d *Driver) Forgotten(ctx context.Context, home homes.Home) error {
	if home.State != homes.Nodes {
		return moving(home)
	}
	found := false
	pace := d.Nodes.Pace
	err := d.ask(ctx, pace, func() (err error) {
		_, found, err = d.Nodes.Client.Get(ctx, home.ID)
		return err
	})
	if err == nil && found {
		err = fmt.Errorf("nodes-control still has %s as %s, which is not the service that runs: remove it there, and wait until it is gone", home.Service, home.ID)
	}
	return err
}

// renew gives a service a new id at nodes-control, stored before it is used.
func (d *Driver) renew(ctx context.Context, home *homes.Home) error {
	home.ID, home.Problem, home.ChangedBy = ids.New().String(), "", deployer
	return d.Nodes.Homes.Set(ctx, *home)
}

// putNodes requests a definition. nodes-control never takes the id of a service again that ended there, and one
// that Docker does not have either is not the one that the id was for: such a service gets a new id. One that
// Docker has under the id is told again with it, as after nodes-control lost its database.
//
// Under a new id nodes-control knows nothing of the service that Docker had, whose tasks may still stop. So it is
// asked only when they are gone, also without a private volume: until then their memory counts there.
func (d *Driver) putNodes(ctx context.Context, s ServiceSpec, home homes.Home, fresh bool, req nodescontrol.Request, pace Pace) error {
	put := func() error {
		err := d.ask(ctx, pace, func() error {
			// Also before each further try: the one whose answer was lost may have arrived, and be decided. What is
			// put back has the result of its own time, and is meant to be requested once more.
			if !s.PutsBack {
				if has, err := d.requested(ctx, home, s.DeploymentID); err != nil || has {
					return err
				}
			}
			_, err := d.Nodes.Client.Put(ctx, home.ID, req)
			return err
		})
		if _, gone := d.Nodes.replacing.Load(s.ServiceName); gone && nodescontrol.Is(err, nodescontrol.CodeNoSpace) {
			// Before the copy went there was room, and nothing serves now. Its memory may still count.
			return notKnown{err}
		}
		return err
	}
	otherwise := fmt.Errorf("%s was removed or handed back at nodes-control, and Docker still has it: move its home to docker, and to nodes again if that is wanted", home.Service)
	drained := func() error {
		margin := pace.Drained
		if before, waited := d.Nodes.undrained.Load(home.Service); waited && before == s.DeploymentID {
			margin = -spec.MaxStopGracePeriod // a retry looks once: the worker has others to deploy
		}
		for _, name := range []string{copyOf(home.Service), home.Service} {
			if err := d.waitDrainedFor(ctx, name, s, margin, true); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				d.Nodes.undrained.Store(home.Service, s.DeploymentID)
				return notKnown{fmt.Errorf("tasks of %s have not ended, or docker does not say, so its successor is not requested yet: %w", name, err)}
			}
		}
		d.Nodes.undrained.Delete(home.Service)
		return nil
	}
	if fresh {
		if err := drained(); err != nil {
			return err
		}
	}
	missing := !fresh && d.serviceMissing(ctx, home.Service)
	labelled, read := true, true
	if !fresh && !missing {
		labelled, read = d.serviceLabelled(ctx, home.Service)
	}
	if missing || read && !labelled {
		found := false
		if err := d.ask(ctx, pace, func() (err error) {
			_, found, err = d.Nodes.Client.Get(ctx, home.ID)
			return err
		}); err != nil {
			return err
		}
		if !found && !missing {
			return otherwise
		}
		if !found {
			if err := drained(); err != nil {
				return err
			}
			if err := d.renew(ctx, &home); err != nil {
				return err
			}
		}
	}
	err := put()
	if !nodescontrol.Is(err, nodescontrol.CodeEnded) {
		return err
	}
	// Somebody ended it there. Until that is done its name is taken.
	if err := d.awaitUnknown(ctx, home, pace.Patience); err != nil {
		return err
	}
	if !d.serviceMissing(ctx, home.Service) {
		return otherwise
	}
	if err := drained(); err != nil {
		return err
	}
	if err := d.renew(ctx, &home); err != nil {
		return err
	}
	return put()
}

// AtNodes reports whether the live service, or its hand-started copy, has the label of nodes-control.
func (d *Driver) AtNodes(ctx context.Context, name string) (has, known bool) {
	return d.serviceLabelled(ctx, d.LiveName(ctx, name))
}

// StillHandStarted reports whether a service that runs without the label of a deployment is one that a bootstrap
// has started, for sure: nodes-control writes the service, or makes the new ones.
func (d *Driver) StillHandStarted(name string) bool {
	_, away := d.away(name)
	return away || d.newAtNodes()
}
