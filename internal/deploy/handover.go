package deploy

// A deployer that is stopped while it deploys (qits-4722). qits-deployments updates itself, and
// swarm stops this process for it, often in the middle of another deployment. Its worker's context
// ends with the process and with nothing else: a deadline of one deployment, or an error of nodes-control,
// never ends it. So once that context has ended, a step that failed says nothing about the
// deployment. The row then stays as it is, nothing is announced, and the next process asks
// what became of it (resume.go). An error that was really given at that moment is found again there.

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

// stopGrace is how long a verdict that was reached before the stop may still be written after it.
const stopGrace = 10 * time.Second

// replacementPatience is how long this process waits for its stop signal once swarm runs its
// successor. A var for the tests.
var replacementPatience = time.Minute

// stopping reports whether this process is being stopped. ctx is the worker's.
func stopping(ctx context.Context) bool { return ctx.Err() != nil }

// outlivingStop is ctx for writing a verdict that is already known: a stop does not cut it off at
// once, so a row is not settled without its event, nor announced without being settled.
func outlivingStop(ctx context.Context) (context.Context, func()) {
	out, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() { time.AfterFunc(stopGrace, cancel) })
	return out, func() { stop(); cancel() }
}

// settlingTime is the finished_at for a settlement that may be tried again, as postgres stores it. It is
// taken once, before the first try.
func settlingTime() time.Time { return time.Now().UTC().Truncate(time.Microsecond) }

// failedDeployment is a row that did not go live, as it is recorded and announced.
type failedDeployment struct {
	row         store.PdDeployment
	tierName    string
	variant     string
	status      string
	detail      string                 // the row's: everything known
	event       string                 // the event's: without the log tails
	interrupted bool                   // the owed-release sweep may deploy its release again
	decided     bool                   // nodes-control has said that this version failed, or there is no request of it
	cert        *swarm.ResourceBinding // the certificate that this try got, for what it may have to put back
}

func sanitizeText(s string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(s, "?"), "\x00", "")
}

// recordFailure settles a row as failed and announces it. Every deployment that fails comes by here, so one that has
// stopped the predecessor of a rename for itself brings that back first (failSwap). A process that is being stopped does
// neither: it cannot tell a failure from its own end.
func (e *Engine) recordFailure(ctx context.Context, f failedDeployment) {
	f.detail = sanitizeText(f.detail)
	f.event = sanitizeText(f.event)
	if stopping(ctx) {
		e.log().Info("this process is being stopped, so a deployment is left to the next one",
			"application", f.row.ApplicationName, "deployment", f.row.ID, "seen", firstLineOf(f.event))
		return
	}
	fin := settlingTime()
	try := func(tctx context.Context) bool {
		return stopping(tctx) || e.failSwap(tctx, f, fin) || stopping(tctx)
	}
	if !try(ctx) {
		e.deferSettlement(f.row.ID, deref(f.row.EnvironmentID), f.row.ApplicationName, try)
	}
}

// settleFailure is the end of recordFailure. False when it could not be stored.
func (e *Engine) settleFailure(ctx context.Context, f failedDeployment, fin time.Time) bool {
	wctx, done := outlivingStop(ctx)
	defer done()
	err := domain.InTx(wctx, e.Pool, func(tx pgx.Tx) error {
		tq := store.New(tx)
		cur, err := tq.GetDeploymentByID(wctx, f.row.ID)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if err == nil && inFlight(cur) { // else perhaps by an earlier try whose answer was lost (qits-5682)
			if err := e.failRow(wctx, tq, f, fin); err != nil {
				return err
			}
		}
		return tq.DropRenameSwap(wctx, f.row.ID)
	})
	if err != nil {
		e.log().Error("could not record a failed deployment", "application", f.row.ApplicationName, "deployment", f.row.ID, "error", err)
		return false
	}
	e.settleVerdicts(ctx)
	return true
}

// failRow writes that a deployment failed, and what is to be announced of it.
func (e *Engine) failRow(ctx context.Context, q *store.Queries, f failedDeployment, fin time.Time) error {
	if err := q.UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{
		ID: f.row.ID, Status: f.status, Detail: &f.detail, FinishedAt: &fin, Interrupted: f.interrupted,
	}); err != nil {
		return err
	}
	return newVerdict(f.row.ID, f.row.CausationID, fin, domain.DeploymentFailedEvent{
		ApplicationName: f.row.ApplicationName, CommitSha: f.row.CommitSha, DeploymentID: &f.row.ID, Detail: &f.event,
		EnvironmentID: f.row.EnvironmentID, EnvironmentName: strPtrOrNil(f.tierName), FinishedAt: fin, RunID: f.row.RunID,
		Status: f.status, Variant: strPtrOrNil(f.variant), Version: deref(f.row.Version),
	}).record(ctx, q)
}

// awaitReplacement holds the worker after the deployer's own update was handed to swarm: swarm is
// about to stop this process, so it begins no other deployment. What is queued meanwhile is
// recorded in the tables and found by the next process. When swarm gives the update up and this
// process still runs, no successor settles the row, so it is settled here and the worker goes on.
//
// kept is that nodes-control kept the task, since nothing changed that it runs. This process is that task, so nobody
// stops it and no successor comes: the caller settles the deployment, as it does for any other service.
func (e *Engine) awaitReplacement(ctx context.Context, row store.PdDeployment) (kept bool) {
	a := e.rowSpec(ctx, row)
	a.own = true
	a.spec.ServiceName = e.Driver.LiveName(ctx, a.spec.ServiceName)
	conv := e.Driver.ResumeConverged(ctx, a.spec, e.resumeTimeout(ctx, a.spec.ServiceName))
	if stopping(ctx) {
		return false
	}
	if conv.Status == swarm.ConvergeHealthy {
		if conv.Kept {
			return true
		}
		select {
		case <-ctx.Done():
		case <-time.After(replacementPatience):
			e.log().Warn("swarm runs this deployer's successor but has not stopped this process; its worker goes on", "deployment", row.ID)
		}
		return false
	}
	e.settleAdopted(ctx, a, conv)
	return false
}

// WaitStopped waits, for at most limit, until the worker and the keeper of the criteria have ended
// after Run's context did. A process that exits earlier can lose the event of a verdict it has just
// recorded.
func (e *Engine) WaitStopped(limit time.Duration) {
	late := time.After(limit)
	select {
	case <-e.workerDone:
	case <-late:
		return
	}
	select {
	case <-e.AutoResolve.stopped(): // the worker began it, so nothing begins it now
	case <-late:
	}
}
