package deploy

import (
	"context"
	"sync"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
)

// DefaultOwnUpdateMaxDefer bounds how long an own-service update waits behind queued work before
// refusing new unpersisted levers, draining already-accepted ones, and updating itself anyway.
const DefaultOwnUpdateMaxDefer = 5 * time.Minute

func ownDrainingError() error {
	return domain.ServiceUnavailable("the deployer is restarting for its own update; try again in a moment")
}

func (e *Engine) ownUpdateMaxDefer() time.Duration {
	if e.OwnUpdateMaxDefer > 0 {
		return e.OwnUpdateMaxDefer
	}
	return DefaultOwnUpdateMaxDefer
}

func (e *Engine) isStoppingLocked() bool {
	return e.stopped || (e.runCtx != nil && e.runCtx.Err() != nil)
}

func (e *Engine) acceptingLeversLocked() error {
	if e.ownDraining || e.isStoppingLocked() {
		return ownDrainingError()
	}
	return nil
}

// requireAcceptingLevers refuses unpersisted HTTP levers once the deployer is draining for its own
// update or stopping on SIGTERM, before any DB writes or events occur.
func (e *Engine) requireAcceptingLevers() error {
	e.ownMu.Lock()
	defer e.ownMu.Unlock()
	return e.acceptingLeversLocked()
}

func (e *Engine) isWorkerRunning() bool {
	e.ownMu.Lock()
	active := e.workerActive
	e.ownMu.Unlock()
	return active
}

func (e *Engine) hasPendingLevers() bool {
	e.ownMu.Lock()
	n := e.pendingLevers
	e.ownMu.Unlock()
	return n > 0
}

func (e *Engine) notifyLeverLocked() {
	if e.leverNotify == nil {
		return
	}
	select {
	case e.leverNotify <- struct{}{}:
	default:
	}
}

// reserveLever atomically checks that unpersisted levers are still accepted and reserves a
// pending-lever slot until abort() is called or the committed worker task finishes. This removes
// any race window between checking acceptance, performing pre-enqueue mutations (such as
// markDatabases in Retire), and enqueuing onto workCh.
func (e *Engine) reserveLever() (commit func(func(context.Context)) error, abort func(), err error) {
	e.ownMu.Lock()
	if err := e.acceptingLeversLocked(); err != nil {
		e.ownMu.Unlock()
		return nil, nil, err
	}
	e.pendingLevers++
	e.ownMu.Unlock()

	var (
		mu      sync.Mutex
		settled bool
	)
	abort = func() {
		mu.Lock()
		if settled {
			mu.Unlock()
			return
		}
		settled = true
		mu.Unlock()

		e.ownMu.Lock()
		e.pendingLevers--
		if e.pendingLevers == 0 {
			e.notifyLeverLocked()
		}
		e.ownMu.Unlock()
	}
	commit = func(fn func(context.Context)) error {
		mu.Lock()
		if settled {
			mu.Unlock()
			return nil
		}
		settled = true
		mu.Unlock()

		e.ownMu.Lock()
		if e.isStoppingLocked() {
			e.pendingLevers--
			if e.pendingLevers == 0 {
				e.notifyLeverLocked()
			}
			e.ownMu.Unlock()
			return ownDrainingError()
		}
		e.ownMu.Unlock()

		// Bypass Enqueue's drainingForOwn deferral so every lever that returned 202 runs before
		// the deployer starts its own update.
		e.enqueueRaw(func(wctx context.Context) {
			defer func() {
				e.ownMu.Lock()
				e.pendingLevers--
				if e.pendingLevers == 0 {
					e.notifyLeverLocked()
				}
				e.ownMu.Unlock()
			}()
			fn(wctx)
		})
		return nil
	}
	return commit, abort, nil
}

func (e *Engine) enqueueLever(fn func(context.Context)) error {
	commit, _, err := e.reserveLever()
	if err != nil {
		return err
	}
	return commit(fn)
}

// EnqueueLeverAlone is EnqueueAlone for unpersisted HTTP levers that must be refused with 503 once
// the deployer is draining for its own update or stopping.
func (e *Engine) EnqueueLeverAlone(fn func(context.Context)) error {
	return e.enqueueLever(func(ctx context.Context) {
		e.flushSettlements(ctx)
		e.settleWatches(func(*watch) bool { return true })
		e.settleVerdicts(ctx)
		if !stopping(ctx) {
			fn(ctx)
		}
	})
}

func (e *Engine) deferOwnDeployment(fn func(context.Context)) {
	if len(e.ownTasks) == 0 {
		e.ownWaitingSince = time.Now()
		e.ownDeferredLog = false
	}
	e.ownTasks = append(e.ownTasks, fn)
}

func (e *Engine) runWorker(ctx context.Context) {
	defer func() {
		e.ownMu.Lock()
		e.workerActive = false
		e.ownDraining = false
		e.ownMu.Unlock()
		close(e.workerDone)
	}()
	for {
		e.settleEnded() // before the queue, which can be long
		if stopping(ctx) {
			return
		}
		if len(e.postOwnWork) > 0 && !e.drainingForOwn {
			fn := e.postOwnWork[0]
			e.postOwnWork[0] = nil
			e.postOwnWork = e.postOwnWork[1:]
			fn(ctx)
			continue
		}
		if len(e.ownTasks) > 0 {
			if e.stepOwnDeferral(ctx) {
				continue
			}
			if !e.runDeferredOwn(ctx) {
				return
			}
			continue
		}
		select {
		case <-ctx.Done():
			return
		case w := <-e.ended:
			e.settleWatch(w)
		case fn := <-e.workCh:
			// Both can be ready at once, and a stopped process begins nothing.
			if stopping(ctx) {
				return
			}
			fn(ctx)
		}
	}
}

// stepOwnDeferral lets queued work and active watches drain ahead of a pending own-service update,
// up to OwnUpdateMaxDefer. It returns true when the worker should keep looping before running the
// own-service update, or false when the own-service update should drain accepted levers and run.
func (e *Engine) stepOwnDeferral(ctx context.Context) bool {
	if e.drainingForOwn {
		return false
	}
	maxDefer := e.ownUpdateMaxDefer()
	if waited := time.Since(e.ownWaitingSince); waited >= maxDefer {
		if !e.ownDeferredLog {
			e.ownDeferredLog = true
			e.log().Info("the deployer is no longer letting new work ahead of its own update; draining accepted levers before updating itself",
				"waited", waited.Round(time.Millisecond), "maxDefer", maxDefer)
		}
		return false
	}
	select {
	case w := <-e.ended:
		e.settleWatch(w)
		return true
	default:
	}
	select {
	case fn := <-e.workCh:
		if !stopping(ctx) {
			fn(ctx)
		}
		return true
	default:
	}
	if len(e.watches) == 0 && !e.hasPendingLevers() {
		return false
	}
	remaining := maxDefer - time.Since(e.ownWaitingSince)
	if remaining <= 0 {
		return true
	}
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return true
	case w := <-e.ended:
		e.settleWatch(w)
		return true
	case fn := <-e.workCh:
		if !stopping(ctx) {
			fn(ctx)
		}
		return true
	case <-e.leverNotify:
		return true
	case <-timer.C:
		return true
	}
}

// runDeferredOwn flips the deployer into draining mode (refusing new unpersisted levers with 503),
// finishes every lever that was already accepted before the flip, and runs the next deferred
// own-service deployment. Returns false when the worker should exit because ctx ended.
func (e *Engine) runDeferredOwn(ctx context.Context) bool {
	e.ownMu.Lock()
	e.ownDraining = true
	e.ownMu.Unlock()
	e.drainingForOwn = true

	for e.hasPendingLevers() {
		e.settleEnded()
		if stopping(ctx) {
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case w := <-e.ended:
			e.settleWatch(w)
		case fn := <-e.workCh:
			if stopping(ctx) {
				return false
			}
			fn(ctx)
		case <-e.leverNotify:
		}
	}

	task := e.ownTasks[0]
	e.ownTasks[0] = nil
	e.ownTasks = e.ownTasks[1:]
	if stopping(ctx) {
		return false
	}
	task(ctx)
	if stopping(ctx) {
		return false
	}
	if len(e.ownTasks) == 0 {
		e.drainingForOwn = false
		e.ownWaitingSince = time.Time{}
		e.ownDeferredLog = false
		e.ownMu.Lock()
		e.ownDraining = false
		e.ownMu.Unlock()
	}
	return true
}
