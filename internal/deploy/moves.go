package deploy

// The move of a service to the swarm of another node (qits-5939). Both copies run for a while, and the name goes over
// once the new one was tested. Each step is stored before it begins, and may be repeated: a restart goes on with it.
//
// The old copy is not touched before the step ending. Whatever goes wrong until then takes the new one away again.
// Who does not answer has said nothing: the step stays and asks again. Before the name went over that has an end, and
// after it when only the new node is silent and the old copy runs (newNodeAway).
//
// The checks and the begin run on the deploy worker, so that no deployment is under way. The other steps mostly wait, so
// they run beside it. Meanwhile the deployments of this application wait (waitsForMove), and people are refused.

import (
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

// The steps, in their order, and then those of the way back.
const (
	stepChecking    = "checking"
	stepStarting    = "starting"
	stepTesting     = "testing"
	stepRegistering = "registering"
	stepSwitching   = "switching"
	stepDraining    = "draining"
	stepEnding      = "ending"
	stepDone        = "done"

	stepSwitchingBack = "switching-back" // the new copy gets the label again, and the name leads to the old one
	stepDrainingBack  = "draining-back"
	stepRemoving      = "removing" // the new copy
)

const (
	moveKindService       = "service"
	moveKindPublicIngress = "public-ingress"
)

const (
	resultMoved  = "moved"
	resultFailed = "failed"
)

// MoveTimes are how long the steps of a move may take.
type MoveTimes struct {
	Every time.Duration // between two looks
	// Silent is until a move ends that has not switched the name, while nobody answers, and one that has, while the new
	// node does not. A restart of the node with an update is over by then. When the node itself goes silent, the name
	// leads to the old copy a minute later; when only Docker on the node is silent (its agent still calls) or the node
	// wakes between storing stepRemoving and the DELETE, the name stays on the new copy until the DELETE marks it ending,
	// so there is a brief gap with no drain.
	Silent         time.Duration
	Gap            time.Duration // for so long nodes-control may say nothing of the new node, and its silence goes on
	Tell           time.Duration // until it is said that a move waits for an answer
	Testing        time.Duration // for a copy that is healthy to answer
	Registering    time.Duration // for services to register at the new public ingress (default 10m)
	Switching      time.Duration // for qits-dns to lead to the other copy
	Draining       time.Duration // until nobody has the old address any more: 60 s for the public zone, and a margin
	PublicDraining time.Duration // draining window for public-ingress moves (default 6m)
	Removing       time.Duration // for nodes-control to end a copy whose removal it has taken; it goes on trying after it
}

var usualMoveTimes = MoveTimes{Every: 2 * time.Second, Silent: 10 * time.Minute, Gap: time.Minute, Tell: time.Minute, Testing: time.Minute,
	Registering: 10 * time.Minute, Switching: 3 * time.Minute, Draining: 75 * time.Second, PublicDraining: 6 * time.Minute, Removing: 10 * time.Minute}

func (e *Engine) moveTimes() MoveTimes {
	if e.MoveTimes == (MoveTimes{}) {
		return usualMoveTimes
	}
	t := e.MoveTimes
	if t.Registering == 0 {
		t.Registering = usualMoveTimes.Registering
	}
	if t.PublicDraining == 0 {
		t.PublicDraining = usualMoveTimes.PublicDraining
	}
	return t
}

// movesState is what this process knows of the move that is under way.
type movesState struct {
	mu     sync.Mutex // held during a turn
	seen   string     // the move and the step that this process has worked on
	queued string     // the move whose begin is on its way to the worker

	// The silence of the new node, as nodes-control said it: since when, and when last. In memory only, so that a new
	// process, which has not asked meanwhile, gives the node the whole time again.
	awaySince, awaySeen time.Time
	drainAnew           bool // the node was silent: the name led to the old copy again
}

// openMove is the move that is under way, nil for none.
func (e *Engine) openMove(ctx context.Context) (*store.PdMove, error) {
	m, err := store.New(e.Pool).OpenMove(ctx)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &m, nil
}

// refuseWhileMoving is the answer to who wants to change an application that is being moved.
func (e *Engine) refuseWhileMoving(ctx context.Context, environmentID *string, app string) error {
	m, err := e.openMove(ctx)
	if err != nil {
		return err
	}
	if m == nil || environmentID == nil || m.EnvironmentID != *environmentID || m.ApplicationName != app {
		return nil
	}
	return domain.Conflictf("%s is being moved to %s (%s): that ends first, by itself (`qits deployments moves`)", app, m.ToNode, m.Step)
}

// waitsForMove leaves a deployment QUEUED while its application is being moved, or the one that it takes the place of.
func (e *Engine) waitsForMove(ctx context.Context, row store.PdDeployment, tier store.PdEnvironment, app, predecessor string) bool {
	m, err := e.openMove(ctx)
	if err != nil {
		return e.waitHowever(ctx, row, tier, true, waitingFor+"the tables, which did not say whether "+app+" is being moved; it is tried again]")
	}
	if m == nil || m.EnvironmentID != tier.ID || m.ApplicationName != app && m.ApplicationName != predecessor {
		return false
	}
	return e.waitHowever(ctx, row, tier, true, waitingFor+"the move of "+m.ApplicationName+" to "+m.ToNode+" to end; it goes on by itself]")
}

// turn is what one look at a move came to: nothing yet when it is zero.
type turn struct {
	to      string // the step that begins
	reason  string // why it goes wrong, or what is to say of the end
	result  string // for stepDone
	address string // of the new copy, once it is known
	silent  error  // nobody answered
	anew    bool   // the step has its whole time again
}

func silentOr(err error, otherwise turn) turn {
	if swarm.Unanswered(err) || isBadGateway(err) {
		return turn{silent: err}
	}
	return otherwise
}

func isBadGateway(err error) bool {
	var h *domain.HTTPError
	return errors.As(err, &h) && h.Status == http.StatusBadGateway
}

// unlessRefused is silentOr for what also reads the tables: only a refusal of this deployer's own is an answer.
func unlessRefused(err error, otherwise turn) turn {
	var h *domain.HTTPError
	if errors.As(err, &h) && h.Status < http.StatusInternalServerError {
		return otherwise
	}
	return turn{silent: err}
}

// runMoves goes on with the move that is under way, if there is one, until ctx ends.
func (e *Engine) runMoves(ctx context.Context) {
	t := time.NewTicker(e.moveTimes().Every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			e.StepMove(ctx)
		}
	}
}

// StepMove looks once at the move that is under way, and reports whether there is one.
func (e *Engine) StepMove(ctx context.Context) bool {
	e.moves.mu.Lock()
	defer e.moves.mu.Unlock()
	m, err := e.openMove(ctx)
	if err != nil || m == nil {
		return err != nil // asked again
	}
	if m.Step == stepChecking {
		if e.moves.queued == m.ID {
			return true
		}
		if !e.Driver.NodesAnswer(ctx) {
			e.takeTurn(ctx, *m, turn{silent: errors.New("nodes-control does not answer")})
		} else {
			id := m.ID
			if e.EnqueueLeverAlone(func(wctx context.Context) { e.beginMove(wctx, id) }) == nil {
				e.moves.queued = id
			}
		}
		return true
	}
	if key := m.ID + "/" + m.Step; e.moves.seen != key {
		// Nobody waited while this process was not there. A drain goes on without anybody.
		e.moves.seen, e.moves.drainAnew = key, m.SilentSince != nil
		if m.Deadline != nil && m.Step != stepDraining && m.Step != stepDrainingBack {
			if again := time.Now().Add(e.stepTimeFor(*m, m.Step)); again.After(*m.Deadline) {
				m.Deadline = &again
			}
		}
	}
	var next turn
	if m.Kind == moveKindPublicIngress {
		if taken, known := e.takePublicIngressStep(ctx, m); known {
			next = taken
		} else {
			e.log().Error("a public-ingress move has a step that this deployer does not know", "move", m.ID, "step", m.Step)
			return true
		}
	} else if away := e.newNodeAway(ctx, m); away != nil {
		next = *away
	} else if taken, known := e.takeStep(ctx, m); known {
		next = taken
	} else {
		e.log().Error("a move has a step that this deployer does not know", "move", m.ID, "step", m.Step)
		return true
	}
	if stopping(ctx) {
		return true // what was cut off says nothing
	}
	e.takeTurn(ctx, *m, next)
	return true
}

func (e *Engine) takeStep(ctx context.Context, m *store.PdMove) (next turn, known bool) {
	switch m.Step {
	case stepStarting:
		return e.moveStarting(ctx, m), true
	case stepTesting:
		return e.moveTesting(ctx, m), true
	case stepSwitching:
		return e.moveSwitching(ctx, m), true
	case stepDraining:
		return e.moveDraining(ctx, m), true
	case stepEnding:
		return e.moveEnding(ctx, m), true
	case stepSwitchingBack:
		return e.moveSwitchingBack(ctx, m), true
	case stepDrainingBack:
		if overdue(m, time.Now()) {
			next.to = stepRemoving
		}
		return next, true
	case stepRemoving:
		return e.moveRemoving(ctx, m), true
	}
	return next, false
}

// newNodeAway is the turn of a step that needs the new node, while that one is silent; nil when the step can be taken.
//
// Such a node cannot be told that the name waits again. But nodes-control takes the removal of its copy at once and
// keeps it: from then on the copy is ending, qits-dns never answers with it again, and the node removes it when it is
// back. So after a while the move goes to stepRemoving, if it is known that the old copy runs. No drain is run before
// it: when the node's agent is silent, qits-dns already dropped it; when only Docker on the node is silent or the node
// wakes between storing stepRemoving and the DELETE, there is a brief gap while caches expire.
func (e *Engine) newNodeAway(ctx context.Context, m *store.PdMove) *turn {
	if !slices.Contains([]string{stepSwitching, stepDraining, stepSwitchingBack}, m.Step) {
		return nil
	}
	st, now := &e.moves, time.Now()
	silent, err := e.Driver.SwarmSilence(ctx, m.ToSwarm)
	switch {
	case err != nil:
		return &turn{silent: err}
	case silent == nil:
		st.awaySince = time.Time{}
		was := st.drainAnew
		if st.drainAnew = false; was && m.Step == stepDraining {
			return &turn{anew: true} // who asked meanwhile may have the old address
		}
		return nil
	}
	if st.awaySince.IsZero() || now.Sub(st.awaySeen) > e.moveTimes().Gap {
		st.awaySince = now
	}
	st.awaySeen, st.drainAnew = now, true
	wait := &turn{silent: fmt.Errorf("%s: %w", m.ToNode, silent)}
	since := now.Sub(st.awaySince)
	if since <= e.moveTimes().Silent {
		return wait
	}
	if dark, err := e.Driver.SwarmSilence(ctx, m.FromSwarm); err != nil || dark != nil {
		return wait
	}
	if old, err := e.Driver.Copy(ctx, oldCopy(m)); err != nil || !old.Running {
		return wait
	}
	st.awaySince = time.Time{}
	return &turn{to: stepRemoving, reason: fmt.Sprintf("%s: %s has not answered for %s, and the old copy runs", m.Step, m.ToNode, since.Round(time.Second))}
}

// beginMove checks everything once more on the worker, where no deployment is under way, and has the new copy started.
func (e *Engine) beginMove(ctx context.Context, id string) {
	e.moves.mu.Lock()
	defer e.moves.mu.Unlock()
	e.moves.queued = ""
	m, err := e.openMove(ctx)
	if err != nil || m == nil || m.ID != id || m.Step != stepChecking {
		return
	}
	applicationID := domain.ApplicationKeyOf(&m.EnvironmentID, m.ApplicationName)
	plan, already, err := e.checkMove(ctx, applicationID, m.Node, m)
	next := turn{to: stepStarting}
	switch {
	case stopping(ctx):
		return
	case err != nil:
		next = unlessRefused(err, turn{to: stepDone, result: resultFailed, reason: err.Error()})
	case already:
		next = turn{to: stepDone, result: resultMoved}
	case m.Kind == moveKindPublicIngress:
		if plan.fromKind != m.FromKind || plan.toKind != m.ToKind || plan.address != m.FromAddress || plan.toAddress != m.ToAddress {
			next = turn{to: stepDone, result: resultFailed, reason: "what runs has changed since the move was asked for: ask again"}
		}
	case plan.from.ID != m.FromID || plan.to.Swarm != m.ToSwarm || plan.address != m.FromAddress:
		next = turn{to: stepDone, result: resultFailed, reason: "what runs has changed since the move was asked for: ask again"}
	}
	e.takeTurn(ctx, *m, next)
}

func (e *Engine) stepTime(step string) time.Duration {
	return e.stepTimeFor(store.PdMove{}, step)
}

func (e *Engine) stepTimeFor(m store.PdMove, step string) time.Duration {
	t := e.moveTimes()
	switch step {
	case stepStarting: // nodes-control gives its result before
		return 2*e.Driver.Cfg.HealthTimeout + e.Driver.Nodes.Pace.Overdue + t.Testing
	case stepTesting:
		return t.Testing
	case stepRegistering:
		return t.Registering
	case stepSwitching, stepSwitchingBack:
		return t.Switching
	case stepDraining, stepDrainingBack:
		if m.Kind == moveKindPublicIngress {
			return t.PublicDraining
		}
		return t.Draining
	}
	return t.Removing
}

// overdue reports whether the time of the step is over. What was spent without an answer does not count.
func overdue(m *store.PdMove, now time.Time) bool {
	if m.Deadline == nil {
		return false
	}
	deadline := *m.Deadline
	if m.SilentSince != nil {
		deadline = deadline.Add(now.Sub(*m.SilentSince))
	}
	return now.After(deadline)
}

// takeTurn stores what a look came to.
func (e *Engine) takeTurn(ctx context.Context, m store.PdMove, next turn) {
	now := time.Now().UTC()
	log := e.log().With("move", m.ID, "application", m.ApplicationName, "from", m.FromNode, "to", m.ToNode)
	before := m
	switched := !slices.Contains([]string{stepChecking, stepStarting, stepTesting, stepRegistering}, m.Step)
	if next.silent != nil {
		if m.SilentSince == nil {
			m.SilentSince = &now
		}
		switch since := now.Sub(*m.SilentSince); {
		case !switched && since > e.moveTimes().Silent:
			why := fmt.Sprintf("%s: there was no answer for %s, last: %s", m.Step, since.Round(time.Second), firstLineOf(next.silent.Error()))
			if next = (turn{to: stepRemoving, reason: why}); m.Step == stepChecking {
				next = turn{to: stepDone, result: resultFailed, reason: why}
			}
		case since > e.moveTimes().Tell && !m.Told:
			m.Told = true
			log.Warn("a move waits for an answer; it asks again, and both copies stay as they are", "step", m.Step, "since", m.SilentSince.UTC(), "error", next.silent)
		}
	} else if m.SilentSince != nil {
		if m.Deadline != nil {
			later := m.Deadline.Add(now.Sub(*m.SilentSince))
			m.Deadline = &later
		}
		if m.Told {
			log.Info("a move goes on", "step", m.Step)
		}
		m.SilentSince, m.Told = nil, false
	}
	if next.anew {
		again := now.Add(e.stepTimeFor(m, m.Step))
		m.Deadline = &again
	}
	if next.address != "" {
		m.ToAddress = next.address
	}
	if next.to != "" {
		m.Step, m.StepSince, m.SilentSince, m.Told, m.Deadline = next.to, now, nil, false, nil
		if next.reason != "" && m.Reason == "" {
			m.Reason = next.reason // the first one is why
		} else if next.reason != "" {
			m.Reason += "; " + next.reason
		}
		if next.to == stepDone {
			m.Result = &next.result
		} else {
			deadline := now.Add(e.stepTimeFor(m, next.to))
			m.Deadline = &deadline
		}
	}
	if sameMove(before, m) {
		return
	}
	n, err := store.New(e.Pool).UpdateMove(ctx, store.UpdateMoveParams{ID: m.ID, Step: m.Step, StepSince: m.StepSince, Deadline: m.Deadline,
		SilentSince: m.SilentSince, Told: m.Told, Result: m.Result, Reason: m.Reason, ToAddress: m.ToAddress})
	switch {
	case err != nil:
		if !stopping(ctx) {
			log.Warn("the step of a move could not be stored; it is repeated", "step", m.Step, "error", err)
		}
		return
	case n == 0 || next.to == "":
		return
	}
	e.moves.seen = m.ID + "/" + m.Step
	switch {
	case m.Result != nil && *m.Result == resultFailed:
		if strings.Contains(m.Reason, "does not lead back") {
			log.Warn("a service was not moved: the new copy is gone, but the name does not lead back to the old copy yet", "why", m.Reason)
		} else {
			log.Warn("a service was not moved: the old copy serves as before", "why", m.Reason)
		}
	case m.Result != nil:
		log.Info("a service was moved", "reason", m.Reason)
	default:
		log.Info("a move", "step", m.Step, "reason", m.Reason)
	}
}

func sameMove(a, b store.PdMove) bool {
	same := func(x, y *time.Time) bool { return x == y || x != nil && y != nil && x.Equal(*y) }
	return a.Step == b.Step && same(a.Deadline, b.Deadline) && same(a.SilentSince, b.SilentSince) && a.Told == b.Told && a.ToAddress == b.ToAddress && a.Reason == b.Reason
}

func oldCopy(m *store.PdMove) swarm.Copy {
	return swarm.Copy{Service: m.Service, Swarm: m.FromSwarm, ID: m.FromID}
}

func newCopy(m *store.PdMove) swarm.Copy {
	return swarm.Copy{Service: m.Service, Swarm: m.ToSwarm, ID: m.ToID}
}

// runs is what the live deployment of a move's application made. Deployments of it may wait for the move by now.
func (e *Engine) runs(ctx context.Context, m *store.PdMove) (swarm.ServiceSpec, spec.Spec, error) {
	svc, declared, _, _, err := e.runningAs(ctx, domain.ApplicationKeyOf(&m.EnvironmentID, m.ApplicationName),
		func(ctx context.Context, applicationID, appName, envID, verb, noun string) (store.PdEnvironment, store.PdDeployment, store.PdDeploymentRequest, error) {
			return e.activeOf(ctx, applicationID, appName, envID, verb, noun, false)
		})
	return svc, declared, err
}

// withCertificate adds the certificate with its content: the other swarm has none.
func (e *Engine) withCertificate(ctx context.Context, svc *swarm.ServiceSpec, declared spec.Spec) error {
	if e.Certs == nil || declared.TLS == spec.TLSNone {
		return nil
	}
	cert, serial, err := e.Certs.ForDeploy(ctx, svc.ApplicationName, svc.ServiceName, declared.TLS, svc.Access.ServedHosts)
	if err != nil {
		return err
	}
	if cert != nil {
		svc.Resources = append(slices.Clone(svc.Resources), *cert)
	}
	svc.CertificateSerial = serial
	return nil
}

func (e *Engine) moveStarting(ctx context.Context, m *store.PdMove) turn {
	fail := func(why string) turn { return turn{to: stepRemoving, reason: "starting: " + why} }
	v, err := e.Driver.CopyVerdict(ctx, newCopy(m), swarm.ServiceSpec{ImageRef: "the new copy", ServiceName: m.Service}, m.WordStart)
	switch {
	case err != nil:
		return silentOr(err, fail(err.Error()))
	case v.Healthy:
		return turn{to: stepTesting}
	case v.Asked && !v.Pending:
		return fail(v.Why)
	case overdue(m, time.Now()):
		return fail("nodes-control has no result for the new copy after " + e.stepTime(stepStarting).String())
	case v.Asked:
		return turn{}
	}
	svc, declared, err := e.runs(ctx, m)
	if err != nil {
		return unlessRefused(err, fail(err.Error()))
	}
	// What was checked is what starts: somebody may have changed the settings since.
	if err := e.settingsAreLive(ctx, svc, m.ApplicationName, m.FromNode); err != nil {
		return unlessRefused(err, fail(err.Error()))
	}
	if err := e.withCertificate(ctx, &svc, declared); err != nil {
		return silentOr(err, fail(err.Error()))
	}
	req, err := e.Driver.DefineCopy(ctx, svc, oldCopy(m), newCopy(m), true, m.WordStart)
	if err == nil {
		err = e.Driver.PutCopy(ctx, newCopy(m), req)
	}
	if err != nil {
		return silentOr(err, fail(err.Error()))
	}
	return turn{}
}

func (e *Engine) moveTesting(ctx context.Context, m *store.PdMove) turn {
	address, next := e.newAnswers(ctx, m)
	if next != nil {
		return *next
	}
	return turn{to: stepSwitching, address: address}
}

// newAnswers asks the new copy as those do who call the service. A turn says that it does not answer, or not yet.
func (e *Engine) newAnswers(ctx context.Context, m *store.PdMove) (address string, _ *turn) {
	notYet := func(why string) (string, *turn) {
		if !overdue(m, time.Now()) {
			return "", &turn{}
		}
		return "", &turn{to: stepRemoving, reason: "testing: " + why}
	}
	state, err := e.Driver.Copy(ctx, newCopy(m))
	switch {
	case err != nil:
		next := silentOr(err, turn{to: stepRemoving, reason: "testing: " + err.Error()})
		return "", &next
	case !state.There:
		return "", &turn{to: stepRemoving, reason: "testing: nodes-control does not have the new copy any more"}
	case !state.Running:
		return notYet("the new copy does not run, it is " + state.State)
	case state.Address == "":
		return notYet("the new copy has no address")
	}
	probePath, err := e.moveProbePath(ctx, m)
	if err != nil {
		next := unlessRefused(err, turn{to: stepRemoving, reason: "testing: " + err.Error()})
		return "", &next
	}
	records, err := e.DNS.Records(ctx, m.ApplicationName, m.EnvironmentName)
	if err != nil {
		return "", &turn{silent: err}
	}
	if len(records) == 0 {
		return notYet("qits-dns has no name of it any more")
	}
	for _, r := range records {
		if err := e.reach(ctx, r.FQDN, probePath, state.Address); err != nil {
			return notYet(fmt.Sprintf("the new copy is healthy, but it does not answer as %s at %s: %s", r.FQDN, state.Address, err))
		}
	}
	return state.Address, nil
}

// moveProbePath is the readiness path that testing checks for a service with a database (qits-5946),
// or "" for other services (which are asked at "/").
func (e *Engine) moveProbePath(ctx context.Context, m *store.PdMove) (string, error) {
	_, row, _, err := e.activeOf(ctx, domain.ApplicationKeyOf(&m.EnvironmentID, m.ApplicationName), m.ApplicationName, m.EnvironmentID, "move", "a move", false)
	if err != nil {
		return "", err
	}
	declared, _, _, err := e.declaredBy(ctx, row)
	if err != nil {
		return "", err
	}
	if !usesDatabase(declared) || declared.HealthCmd != "" || declared.PublicName {
		return "", nil
	}
	if declared.HealthPath != "" {
		return declared.HealthPath, nil
	}
	return "/q/health/ready", nil
}

func (e *Engine) moveSwitching(ctx context.Context, m *store.PdMove) turn {
	back := func(why string) turn { return turn{to: stepSwitchingBack, reason: "switching: " + why} }
	done, next := e.putName(ctx, m, false, m.WordName, back)
	if !done {
		return next
	}
	leads, answer, err := e.leadsTo(ctx, m, m.ToAddress)
	switch {
	case err != nil:
		return turn{silent: err}
	case leads:
		return turn{to: stepDraining}
	case overdue(m, time.Now()):
		return back("the name did not go over to the new copy: " + answer)
	}
	return turn{}
}

// putName requests the new copy with its name, or with the name waiting again. done says that nodes-control is through
// with that; otherwise the turn says what follows.
func (e *Engine) putName(ctx context.Context, m *store.PdMove, waits bool, word string, fail func(why string) turn) (done bool, _ turn) {
	v, err := e.Driver.CopyVerdict(ctx, newCopy(m), swarm.ServiceSpec{ImageRef: "the new copy", ServiceName: m.Service}, word)
	switch {
	case err != nil:
		return false, silentOr(err, fail(err.Error()))
	case !v.Found: // to request it now would make it again
		return false, fail("nodes-control does not have the new copy any more")
	case v.Healthy:
		return true, turn{}
	case v.Asked && !v.Pending:
		return false, fail(v.Why)
	case overdue(m, time.Now()):
		return false, fail("nodes-control was not through with the label of the new copy in time")
	case v.Asked:
		return false, turn{}
	}
	svc, _, err := e.runs(ctx, m)
	if err != nil {
		return false, unlessRefused(err, fail(err.Error()))
	}
	req, err := e.Driver.DefineCopy(ctx, svc, oldCopy(m), newCopy(m), waits, word)
	if err != nil {
		return false, silentOr(err, fail(err.Error()))
	}
	if !waits {
		// Only a label changes, so what was tested runs on. Otherwise somebody has changed the settings meanwhile.
		c, err := e.Driver.CompareCopy(ctx, req)
		if err != nil {
			return false, silentOr(err, fail(err.Error()))
		}
		if c.ReplacesTasks == nil || c.Found == nil || c.Problem != nil && *c.Problem != "" {
			return false, turn{silent: errors.New("nodes-control did not say what the label changes")}
		}
		if blocked := swarm.Blocks(c); blocked != "" {
			return false, fail("the new copy was tested and is not to be changed, but " + blocked)
		}
	}
	if err := e.Driver.PutCopy(ctx, newCopy(m), req); err != nil {
		return false, silentOr(err, fail(err.Error()))
	}
	return false, turn{}
}

// leadsTo reports whether every name of the service leads to that address and to no other, in the zone and in both views.
func (e *Engine) leadsTo(ctx context.Context, m *store.PdMove, address string) (leads bool, answer string, err error) {
	records, err := e.DNS.Records(ctx, m.ApplicationName, m.EnvironmentName)
	if err != nil {
		return false, "", err
	}
	for _, r := range records {
		if !r.Everywhere(address) {
			return false, r.String() + ", not " + address, nil
		}
	}
	if len(records) == 0 {
		return false, "qits-dns has no name of it", nil
	}
	return true, "", nil
}

func (e *Engine) moveDraining(ctx context.Context, m *store.PdMove) turn {
	back := func(why string) turn { return turn{to: stepSwitchingBack, reason: "draining: " + why} }
	state, err := e.Driver.Copy(ctx, newCopy(m))
	switch {
	case err != nil:
		return silentOr(err, back(err.Error()))
	case !state.There || slices.Contains([]string{nodescontrol.StateGone, nodescontrol.StateEnding, "stopped"}, state.State):
		return back("the new copy does not run any more")
	case !overdue(m, time.Now()):
		return turn{}
	}
	// The last look before the old copy ends: the new one answers, and every name leads there.
	last := *m
	if m.Deadline != nil {
		until := m.Deadline.Add(e.moveTimes().Testing)
		last.Deadline = &until
	}
	if _, next := e.newAnswers(ctx, &last); next != nil {
		if next.to != "" {
			return back(next.reason)
		}
		return *next
	}
	leads, answer, err := e.leadsTo(ctx, m, m.ToAddress)
	switch {
	case err != nil:
		return turn{silent: err}
	case leads:
		return turn{to: stepEnding}
	case overdue(&last, time.Now()):
		return back("the name does not lead to the new copy any more: " + answer)
	}
	return turn{}
}

func (e *Engine) moveEnding(ctx context.Context, m *store.PdMove) turn {
	// First, so that nothing takes the end of the old copy for the end of the service.
	if err := e.Driver.SettleMoved(ctx, newCopy(m), m.OwnSwarm, domain.ApplicationKeyOf(&m.EnvironmentID, m.ApplicationName), m.CreatedBy); err != nil {
		return turn{silent: fmt.Errorf("the new home could not be stored: %w", err)}
	}
	return e.endCopy(ctx, m, oldCopy(m), turn{to: stepDone, result: resultMoved}, "the old copy on "+m.FromNode)
}

func (e *Engine) moveRemoving(ctx context.Context, m *store.PdMove) turn {
	failed := turn{to: stepDone, result: resultFailed}
	if next := e.endCopy(ctx, m, newCopy(m), failed, "the new copy on "+m.ToNode); next.to != "" || next.silent != nil {
		if next.to == stepDone && m.ToAddress != "" {
			if leads, answer, err := e.leadsTo(ctx, m, m.FromAddress); err == nil && !leads {
				note := "the name does not lead back to the old copy yet: " + answer
				if next.reason == "" {
					next.reason = note
				} else {
					next.reason += "; " + note
				}
			}
		}
		return next
	}
	// nodes-control has taken it. A silent node does it later, and nobody has to wait for that once the name is back.
	if silent, err := e.Driver.SwarmSilence(ctx, m.ToSwarm); err != nil || silent == nil {
		return turn{}
	}
	if leads, _, err := e.leadsTo(ctx, m, m.FromAddress); err != nil || !leads {
		return turn{}
	}
	failed.reason = "nodes-control removes the new copy as soon as " + m.ToNode + " answers"
	return failed
}

// endCopy has a copy removed. Once nodes-control has taken that, it goes on trying by itself.
func (e *Engine) endCopy(ctx context.Context, m *store.PdMove, c swarm.Copy, done turn, which string) turn {
	gone, err := e.Driver.RemoveCopy(ctx, c)
	switch {
	case err != nil:
		return turn{silent: err} // also a refusal: it has to go
	case gone:
		return done
	case overdue(m, time.Now()):
		done.reason = "nodes-control still ends " + which
		return done
	}
	return turn{}
}

func (e *Engine) moveSwitchingBack(ctx context.Context, m *store.PdMove) turn {
	// What fails here does not hold up the way back: the old copy runs, and without the new one the name is its.
	refused := false
	if done, next := e.putName(ctx, m, true, m.WordBack, func(string) turn { refused = true; return turn{} }); !done && !refused {
		return next
	}
	leads, _, err := e.leadsTo(ctx, m, m.FromAddress)
	switch {
	case err != nil:
		return turn{silent: err}
	case leads:
		return turn{to: stepDrainingBack}
	case !overdue(m, time.Now()):
		return turn{}
	}
	// It is not known why. Without the new copy only the old one is left, so that one has to run.
	switch old, err := e.Driver.Copy(ctx, oldCopy(m)); {
	case err != nil:
		return turn{silent: err}
	case !old.Running:
		return turn{silent: fmt.Errorf("the name does not lead back to the old copy on %s, which is %s", m.FromNode, cmp.Or(old.State, "gone"))}
	}
	return turn{to: stepDrainingBack}
}

// reachPort and reachRoots are others in a test. Nil roots are those of the system.
var (
	reachPort  = "443"
	reachRoots *x509.CertPool
)

func (e *Engine) reach(ctx context.Context, name, path, address string) error {
	if e.Reach != nil {
		return e.Reach(ctx, name, path, address)
	}
	return reachService(ctx, name, path, address)
}

// reachService opens a TLS connection to port 443 of an address, as one that calls the service by its name.
// When path is empty it asks "/" and wants an answer below 500; when path is set (a readiness probe for a
// service with a database) it asks that path and wants 2xx. The certificate is checked.
func reachService(ctx context.Context, name, path, address string) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	dialer := net.Dialer{Timeout: 5 * time.Second}
	client := &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
				return dialer.DialContext(ctx, network, net.JoinHostPort(address, reachPort))
			},
			TLSClientConfig: &tls.Config{ServerName: name, MinVersion: tls.VersionTLS12, RootCAs: reachRoots}, DisableKeepAlives: true,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	targetPath := "/"
	if path != "" {
		targetPath = path
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+name+targetPath, nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if path != "" {
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("%s answered %d", path, resp.StatusCode)
		}
		return nil
	}
	if resp.StatusCode >= 500 {
		return fmt.Errorf("it answered %d", resp.StatusCode)
	}
	return nil
}
