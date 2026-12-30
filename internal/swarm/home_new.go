package swarm

// The home of a service that the swarm does not have yet, and the way of a hand-started copy (qits-5767). The
// bootstrap of a platform starts some services by hand, as qits_<name>. The first deployment of one has nodes-control
// remove that copy and make the service.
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
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// deployer is who changed a home when nobody asked for it.
const deployer = "qits-deployments"

// copyOf is the name of the hand-started copy of a service.
func copyOf(service string) string { return "qits_" + service }

// noCopy reports whether service has no hand-started copy that a deployment would have to remove first. It has to be
// known, but for a service that is at home in another swarm: a copy is in the platform's own one and does not hinder it
// there, so it does not wait while that one is silent. A later deployment removes the copy, if there is one.
func (d *Driver) noCopy(ctx context.Context, service string) bool {
	twin := copyOf(service)
	if d.Nodes.Homes.Of(twin).State != homes.Docker {
		return false
	}
	all, err := d.look(ctx)
	p, err := d.placeOf(all, err, twin)
	if err != nil {
		return all != nil && d.elsewhere(service, all.swarm.ID)
	}
	_, there := p.services[twin]
	return !there
}

// homeFor is the home of the service that s is for. fresh is one that was stored just now, before anything is asked of
// nodes-control, for a service that is not there. One that runs without nodes-control has to be moved there first.
func (d *Driver) homeFor(ctx context.Context, s ServiceSpec) (home homes.Home, fresh bool, err error) {
	if !d.HasNodes() {
		return home, false, errors.New("nodes-control is not configured, so nothing can be deployed")
	}
	if home, away := d.away(s.ServiceName); away {
		return home, false, nil
	}
	if in, removed := d.Nodes.ranIn.Load(s.ServiceName); removed && s.PutsBack && d.Nodes.Homes.Of(s.ServiceName).Swarm == "" {
		// It was removed for a successor that failed, and its home was forgotten: it comes back where it ran. A process
		// that started in between is told by RanIn.
		if err := d.Nodes.Homes.Set(ctx, homes.Home{Service: s.ServiceName, Application: s.ApplicationID, State: homes.Docker, ChangedBy: deployer, Swarm: in.(string)}); err != nil {
			return home, false, err
		}
		d.changed() // the last look may not have asked for that swarm
	}
	_, where, err := d.lookPatiently(ctx, s.ServiceName)
	if err != nil {
		return home, false, fmt.Errorf("%s was not changed: %w", s.ServiceName, err)
	}
	if f, there := where.services[s.ServiceName]; there && f.svc != nil && f.svc.State == nodescontrol.StateEnding {
		return home, false, notKnown{fmt.Errorf("nodes-control still removes another service %s, %s", s.ServiceName, f.svc.ID)}
	} else if there && f.svc != nil {
		return home, false, fmt.Errorf("nodes-control has the service %s as %s, which this deployer does not know as its own; it was not changed", s.ServiceName, f.svc.ID)
	} else if there {
		return home, false, notAtNodes(s.ServiceName)
	}
	twin := copyOf(s.ServiceName)
	if _, there := where.services[twin]; there && d.isOwnName(twin) {
		return home, false, notAtNodes(twin)
	}
	home = homes.Home{Service: s.ServiceName, Application: s.ApplicationID, State: homes.Nodes, ID: ids.New().String(), ChangedBy: deployer,
		Swarm: d.Nodes.Homes.Of(s.ServiceName).Swarm}
	return home, true, d.Nodes.Homes.Set(ctx, home)
}

// removeCopy has nodes-control take over and remove the hand-started copy of s's service, if there is one, once
// it would take req. An error that is not ErrNotKnown leaves the copy as it is. The home of the service itself is
// then forgotten, unless nodes-control may have the service under it: a new id would find its name taken.
func (d *Driver) removeCopy(ctx context.Context, s ServiceSpec, home homes.Home, fresh bool, req nodescontrol.Request) error {
	twin := copyOf(s.ServiceName)
	if d.noCopy(ctx, s.ServiceName) {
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
			return notKnown{fmt.Errorf("it is not known which labels %s has; nothing was changed", twin)}
		}
		if err := HandStarted(labels, s.ApplicationID, s.EnvironmentName, s.ApplicationName); err != nil {
			return fmt.Errorf("%s is in the way of %s and was not removed: %w", twin, s.ServiceName, err)
		}
	}
	if state != homes.Removing {
		if err := d.wouldTake(ctx, home, req, twin); err != nil {
			return err
		}
		if d.Nodes.NewToken != nil {
			if err := d.Nodes.NewToken(ctx); err != nil {
				return notKnown{fmt.Errorf("%s was not removed, since there is no new token to request its successor with: %w", twin, err)}
			}
		}
	}
	if state == homes.Docker {
		d.log().Info("nodes-control takes over the hand-started copy, and removes it before it makes the successor", "copy", twin, "service", s.ServiceName)
		if err := d.MoveToNodes(ctx, ServiceSpec{ServiceName: twin, ApplicationID: s.ApplicationID}, deployer); err != nil {
			return err
		}
		state = homes.Nodes
	}
	if state == homes.Nodes && !d.serviceMissing(ctx, twin) {
		// What it mounts is known only now that nodes-control has it. The takeover has changed its labels only.
		svc, err := d.inspected(ctx, twin)
		if err != nil {
			return fmt.Errorf("the mounts of the live service %s are not known; it was not removed: %w", twin, err)
		}
		if err := refuseDroppedMounts(s, twin, true, mountsIn(svc.Inspect), requestedMounts(req)); err != nil {
			return errors.Join(err, d.handBack(ctx, twin, deployer))
		}
	}
	d.Nodes.replacing.Store(s.ServiceName, replacement{spec: s, req: req})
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
	// undefined says that spec could not be made into req yet, as nodes-control or the swarm did not say what it takes.
	undefined bool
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

// WillRequest reports whether the service is to be requested later, without a deployment, as finishReplacements does.
func (d *Driver) WillRequest(service string) bool {
	if d.Nodes == nil {
		return false
	}
	_, prepared := d.Nodes.replacing.Load(service)
	return prepared
}

// ReplacesCopy reports whether a deployment of service would have nodes-control remove a hand-started copy.
func (d *Driver) ReplacesCopy(ctx context.Context, service string) bool {
	return d.Nodes != nil && !d.noCopy(ctx, service)
}

// finishReplacements requests the services whose hand-started copy or predecessor is gone and which could not be requested
// right after that.
// A deployment is tried again from its start, and that may need what the copy did: a file of the git host, a token
// of qits-idp. So the prepared request is sent without them, and the deployment finds it done. The requests
// have secrets, and so are in memory only: a new process has none.
func (d *Driver) finishReplacements(ctx context.Context, pace Pace) {
	d.Nodes.replacing.Range(func(service, r any) bool {
		if ctx.Err() != nil || d.Nodes.quiet.Load() {
			return false
		}
		name, prepared := service.(string), r.(replacement)
		if prepared.undefined {
			d.putBack(ctx, prepared.spec)
			return ctx.Err() == nil
		}
		home := d.Nodes.Homes.Of(name)
		if !d.noCopy(ctx, name) {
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
			d.log().Warn("a service whose predecessor was removed for it was refused", "service", name, "error", d.redactedError(prepared.spec, err))
		} else {
			if d.replacementRequested(prepared.spec); prepared.spec.PutsBack {
				d.Nodes.replacing.Delete(name) // nobody waits for its result
			}
			d.log().Info("a service whose predecessor was removed for it is requested", "service", name)
		}
		return true
	})
}

// putBack tries once more to request a version whose definition could not be made. It is kept until that is decided.
func (d *Driver) putBack(ctx context.Context, s ServiceSpec) {
	_, err := d.Apply(ctx, s)
	if errors.Is(err, ErrNotKnown) || ctx.Err() != nil {
		return
	}
	d.Nodes.replacing.Delete(s.ServiceName) // nobody waits for its result
	if err != nil {
		d.log().Warn("a service that was removed for a successor that failed was refused, and does not run", "service", s.ServiceName, "error", err)
		return
	}
	d.log().Info("a service that was removed for a successor that failed is requested", "service", s.ServiceName)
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

// Retake has nodes-control take over a service that it does not have, also when its home is nodes already: one from an
// earlier life of the platform, or one whose label somebody took off by hand. It is refused while nodes-control has it.
func (d *Driver) Retake(ctx context.Context, s ServiceSpec, by string) error {
	home, away := d.away(d.LiveName(ctx, s.ServiceName))
	if !away {
		home, away = d.away(s.ServiceName)
	}
	if away {
		switch unlabelled, err := d.Retakable(ctx, home); {
		case err != nil:
			return err
		case unlabelled:
			// nodes-control never takes an id again, and has the name under this one.
			if err := d.handBack(ctx, home.Service, by); err != nil {
				return err
			}
		case home.Swarm != "":
			// Its row says where it runs.
			home.State, home.ID = homes.Docker, ""
			if err := d.Nodes.Homes.Set(ctx, home); err != nil {
				return err
			}
		default:
			if err := d.Nodes.Homes.Forget(ctx, home.Service); err != nil {
				return err
			}
		}
	}
	return d.MoveToNodes(ctx, s, by)
}

// Retakable is nil when a service whose home is nodes, and that runs without the label of nodes-control, may be taken
// over again. unlabelled says that nodes-control still has a request for it, under which it finds no service.
func (d *Driver) Retakable(ctx context.Context, home homes.Home) (unlabelled bool, _ error) {
	if home.State != homes.Nodes {
		return false, moving(home)
	}
	var svc nodescontrol.Service
	found := false
	err := d.ask(ctx, d.Nodes.Pace, func() (err error) { svc, found, err = d.Nodes.Client.Get(ctx, home.ID); return err })
	if err == nil && found && svc.State != nodescontrol.StateGone {
		err = stillHas(home)
	}
	return found, err
}

func stillHas(home homes.Home) error {
	return fmt.Errorf("nodes-control still has %s as %s, which is not the service that runs: remove it there, and wait until it is gone", home.Service, home.ID)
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
		err = stillHas(home)
	}
	return err
}

// renew gives a service a new id at nodes-control, stored before it is used.
func (d *Driver) renew(ctx context.Context, home *homes.Home) error {
	home.ID, home.Problem, home.ChangedBy = ids.New().String(), "", deployer
	return d.Nodes.Homes.Set(ctx, *home)
}

// putNodes requests a definition. nodes-control never takes the id of a service again that ended there, and one
// that the swarm does not have either is not the one that the id was for: such a service gets a new id. One that
// has the label of nodes-control is told again with its id, as after nodes-control lost its database.
func (d *Driver) putNodes(ctx context.Context, s ServiceSpec, home homes.Home, fresh bool, req nodescontrol.Request, pace Pace) error {
	defer d.changed()
	var answer nodescontrol.Service
	send := func() error {
		err := d.ask(ctx, pace, func() error {
			// Also before each further try: the one whose answer was lost may have arrived, and be decided. What is
			// put back over its successor has the result of its own time, and is meant to be requested once more.
			// A service that was removed for a successor of another name comes back under a new id, which has none.
			if !s.PutsBack || s.RestoredAfter == "" {
				if has, err := d.requested(ctx, home, s.DeploymentID); err != nil || has {
					return err
				}
			}
			var err error
			answer, err = d.Nodes.Client.Put(ctx, home.ID, req)
			return err
		})
		if _, gone := d.Nodes.replacing.Load(s.ServiceName); gone && nodescontrol.Is(err, nodescontrol.CodeNoSpace) {
			// Before the copy went there was room, and nothing serves now. Its memory may still count.
			return notKnown{err}
		}
		return err
	}
	put := func() error {
		if s.OwnNameUsedUp {
			req.Deployment = RestoreName(s.DeploymentID, s.RestoredAfter)
		}
		if err := send(); err != nil || s.RestoredAfter == "" || answer.Result == nil || namesOne(*answer.Result, req.Deployment) {
			return err
		}
		// It answers 200 and takes nothing when the name has a result: only the last healthy one comes back by its own
		// (nodes-134), and not after a restore that failed.
		switch now, err := standing(answer, s.DeploymentID, s.RestoredAfter); {
		case err != nil:
			return err
		case now != StandingFailed:
			return notKnown{fmt.Errorf("%s has changed meanwhile", home.Service)}
		}
		req.Deployment = RestoreName(s.DeploymentID, s.RestoredAfter)
		return send()
	}
	otherwise := fmt.Errorf("%s runs without the label %s, so nodes-control does not write it, and it was not changed: if that is not meant, take it over again (`qits deployments homes move --to nodes`), and then deploy", home.Service, nodescontrol.LabelID)
	if !fresh {
		if _, _, err := d.lookPatiently(ctx, home.Service); err != nil {
			return err
		}
		f, there, err := d.find(ctx, home.Service)
		if err != nil {
			return err
		}
		if there && !f.has() {
			// The swarm may show a label a moment late.
			if f, there, err = d.settled(ctx, home.Service, func(f fact, there bool) bool { return !there || f.has() }); err != nil {
				return err
			}
			if there && !f.has() {
				return otherwise
			}
		}
		if !there {
			found := false
			if err := d.ask(ctx, pace, func() (err error) {
				_, found, err = d.Nodes.Client.Get(ctx, home.ID)
				return err
			}); err != nil {
				return err
			}
			if !found {
				if err := d.renew(ctx, &home); err != nil {
					return err
				}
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
	switch _, there, err := d.settled(ctx, home.Service, func(_ fact, there bool) bool { return !there }); {
	case err != nil:
		return err
	case there:
		return otherwise
	}
	if err := d.renew(ctx, &home); err != nil {
		return err
	}
	return put()
}

// AtNodes reports whether nodes-control writes the live service, or its hand-started copy.
func (d *Driver) AtNodes(ctx context.Context, name string) (has, known bool) {
	f, there, err := d.findLive(ctx, name)
	return f.has(), err == nil && there
}
