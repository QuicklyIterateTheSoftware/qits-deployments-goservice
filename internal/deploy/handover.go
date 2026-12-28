package deploy

// A deployer that is stopped while it deploys (qits-4722). qits-deployments updates itself, and
// swarm stops this process for it, often in the middle of another deployment. Its worker's context
// ends with the process and with nothing else: a deadline of one deployment, or an error of docker,
// never ends it. So once that context has ended, a step that failed says nothing about the
// deployment. The row then stays as it is, nothing is announced, and the next process asks swarm
// what became of it (resume.go). An error docker really gave at that moment is found again there.

import (
	"context"
	"errors"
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
// taken once, before the first try, and so is the mark of that settlement: see settledAt.
func settlingTime() time.Time { return time.Now().UTC().Truncate(time.Microsecond) }

// settledAt reports whether the settlement that took at from settlingTime wrote this row. Postgres may
// commit one and its answer be lost: the next try then finds the row settled, and what follows the
// settlement, its event first of all, is still to be done (qits-5682). The status alone does not tell,
// since an observation makes a row ACTIVE too, and announces it itself.
func settledAt(cur store.PdDeployment, status string, at time.Time) bool {
	return cur.Status == status && cur.FinishedAt != nil && cur.FinishedAt.Equal(at)
}

// failedDeployment is a row that did not go live, as it is recorded and announced.
type failedDeployment struct {
	row         store.PdDeployment
	tierName    string
	variant     string
	status      string
	detail      string // the row's: everything known
	event       string // the event's: without the log tails
	interrupted bool   // the owed-release sweep may deploy its release again
}

// recordFailure settles a row as failed and announces it. A process that is being stopped does
// neither: it cannot tell a failure from its own end.
func (e *Engine) recordFailure(ctx context.Context, f failedDeployment) {
	if stopping(ctx) {
		e.log().Info("this process is being stopped, so a deployment is left to the next one",
			"application", f.row.ApplicationName, "deployment", f.row.ID, "seen", firstLineOf(f.event))
		return
	}
	fin := settlingTime()
	try := func(tctx context.Context) bool {
		if stopping(tctx) {
			return true
		}
		wctx, done := outlivingStop(tctx)
		updated := false
		err := domain.InTx(wctx, e.Pool, func(tx pgx.Tx) error {
			updated = false
			tq := store.New(tx)
			cur, err := tq.GetDeploymentByID(wctx, f.row.ID)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			if err != nil {
				return err
			}
			if cur.Status != "QUEUED" && cur.Status != "STARTING" {
				updated = settledAt(cur, f.status, fin)
				return nil
			}
			if err := tq.UpdateDeploymentStatus(wctx, store.UpdateDeploymentStatusParams{
				ID: f.row.ID, Status: f.status, Detail: &f.detail, FinishedAt: &fin, Interrupted: f.interrupted,
			}); err != nil {
				return err
			}
			updated = true
			return nil
		})
		done()
		if err != nil {
			e.log().Error("could not record a failed deployment", "application", f.row.ApplicationName, "deployment", f.row.ID, "error", err)
			return stopping(tctx)
		}
		if !updated {
			return true
		}
		if e.Announcer != nil {
			_ = e.Announcer.DeploymentFailed(causedBy(tctx, f.row.CausationID), domain.DeploymentFailedEvent{
				ApplicationName: f.row.ApplicationName, CommitSha: f.row.CommitSha, DeploymentID: &f.row.ID, Detail: &f.event,
				EnvironmentID: f.row.EnvironmentID, EnvironmentName: strPtrOrNil(f.tierName), FinishedAt: fin, RunID: f.row.RunID,
				Status: f.status, Variant: strPtrOrNil(f.variant), Version: deref(f.row.Version),
			})
		}
		return true
	}
	if !try(ctx) {
		e.deferSettlement(f.row.ID, deref(f.row.EnvironmentID), f.row.ApplicationName, try)
	}
}

// awaitReplacement holds the worker after the deployer's own update was handed to swarm: swarm is
// about to stop this process, so it begins no other deployment. What is queued meanwhile is
// recorded in the tables and found by the next process. When swarm gives the update up and this
// process still runs, no successor settles the row, so it is settled here and the worker goes on.
func (e *Engine) awaitReplacement(ctx context.Context, row store.PdDeployment) {
	a := e.rowSpec(ctx, row)
	a.own = true
	a.spec.ServiceName = e.Driver.LiveName(ctx, a.spec.ServiceName)
	conv := e.Driver.ResumeConverged(ctx, a.spec, e.resumeTimeout(ctx, a.spec.ServiceName))
	if stopping(ctx) {
		return
	}
	if conv.Status == swarm.ConvergeHealthy {
		select {
		case <-ctx.Done():
		case <-time.After(replacementPatience):
			e.log().Warn("swarm runs this deployer's successor but has not stopped this process; its worker goes on", "deployment", row.ID)
		}
		return
	}
	e.settleAdopted(ctx, a, conv)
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
