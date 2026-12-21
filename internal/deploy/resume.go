package deploy

// What a restart leaves: rows still QUEUED or STARTING. A row whose deployment swarm already runs
// is waited for as the interrupted process would have, so it becomes ACTIVE only on swarm's
// verdict. The deployer updates itself this way every time.

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

const interruptedDetail = "[interrupted by a qits-deployments restart]"

// adoptedRow is a STARTING row whose service already runs it.
type adoptedRow struct {
	row  store.PdDeployment
	tier store.PdEnvironment
	spec swarm.ServiceSpec // what the runtime and the tables know of it; the release's file is not read
	own  bool              // the deployer's own service
}

// SweepInFlight adopts or settles QUEUED/STARTING deployments after a deployer restart.
func (e *Engine) SweepInFlight(ctx context.Context) {
	e.resumeAdopted(ctx, e.sweepInFlight(ctx))
}

// sweepInFlight settles every in-flight row the runtime can already answer for and returns the
// ones swarm is deploying.
func (e *Engine) sweepInFlight(ctx context.Context) []adoptedRow {
	q := store.New(e.Pool)
	rows, err := q.ListInFlightDeployments(ctx)
	if err != nil {
		return nil
	}
	now := time.Now().UTC()
	settle := func(r store.PdDeployment, status, detail string, interrupted bool) {
		_ = q.UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{
			ID: r.ID, Status: status, Detail: &detail, FinishedAt: &now, Interrupted: interrupted,
		})
	}
	var adopted []adoptedRow
	for _, r := range rows {
		if r.Status != "STARTING" || r.ContainerName == nil || *r.ContainerName == "" || e.Driver == nil {
			settle(r, "FAILED", interruptedDetail, true)
			continue
		}
		info, ok := e.Driver.RunningImage(ctx, *r.ContainerName)
		if !ok {
			detail := interruptedDetail
			if e.Driver.IsResolver(r.ApplicationName) && e.Driver.ServiceGone(ctx, *r.ContainerName) {
				// Stopped between removing the resolver and creating it again.
				if restored := e.restoreMissingResolver(ctx, r); restored != "" {
					detail = restored + "\n" + detail
				}
			}
			settle(r, "FAILED", detail, true)
			continue
		}
		ver := deref(r.Version)
		// The label decides. Without one the image's tag does.
		if info.DeploymentID == r.ID || (info.DeploymentID == "" && ver != "" && imageCarriesTag(info.Image, ver)) {
			a := e.rowSpec(ctx, r)
			a.spec.ServiceName = e.Driver.LiveName(ctx, *r.ContainerName)
			a.spec.DeploymentID, a.spec.ImageRef = info.DeploymentID, info.Image
			a.own = e.isOwnService(ctx, *r.ContainerName)
			adopted = append(adopted, a)
			continue
		}
		runningTag := tagOfImage(info.Image)
		if runningTag != "" && ver != "" && IsNewerVersion(runningTag, ver) {
			settle(r, "SUPERSEDED", fmt.Sprintf("[superseded: %s is already running %s]", *r.ContainerName, runningTag), false)
			continue
		}
		settle(r, "FAILED", interruptedDetail, true)
	}
	return adopted
}

// rowSpec is what the tables know of a row's service: its place, its settings and its claims.
func (e *Engine) rowSpec(ctx context.Context, r store.PdDeployment) adoptedRow {
	a := adoptedRow{row: r}
	q := store.New(e.Pool)
	if r.EnvironmentID != nil {
		a.tier, _ = q.GetEnvironmentByID(ctx, *r.EnvironmentID)
	}
	a.spec = swarm.ServiceSpec{
		ServiceName: deref(r.ContainerName), EnvironmentID: deref(r.EnvironmentID), EnvironmentName: a.tier.Name,
		ApplicationID: domain.ApplicationKeyOf(r.EnvironmentID, r.ApplicationName), ApplicationName: r.ApplicationName,
		DeploymentID: r.ID, CommitSha: deref(r.CommitSha),
	}
	a.spec.ExtraEnv, a.spec.SecretEnvKeys = e.settingsFor(ctx, r.ApplicationName, a.tier.Name)
	a.spec.TrustAnchorsPEM, a.spec.TrustAnchorsDigest = trustAnchors()
	if e.Resources != nil {
		a.spec.Resources, _ = e.Resources.RecordedBindings(ctx, r.ApplicationName, a.tier.Name)
	}
	return a
}

// resumeAdopted waits for swarm's verdict on every adopted row and settles it. A row of another
// service holds the worker, as its deployment did. The deployer's own does not: its update is
// complete only once this process has been healthy for swarm's monitoring time, and everything
// else must not wait for that.
func (e *Engine) resumeAdopted(ctx context.Context, adopted []adoptedRow) {
	wait := func(a adoptedRow) swarm.ConvergeResult {
		return e.Driver.ResumeConverged(ctx, a.spec, e.resumeTimeout(ctx, a.spec.ServiceName))
	}
	for _, a := range adopted {
		if a.own {
			go func() {
				if conv := wait(a); ctx.Err() == nil {
					e.Enqueue(func(wctx context.Context) { e.settleAdopted(wctx, a, conv) })
				}
			}()
		}
	}
	for _, a := range adopted {
		if !a.own {
			e.settleAdopted(ctx, a, wait(a))
		}
	}
}

func (e *Engine) settleAdopted(ctx context.Context, a adoptedRow, conv swarm.ConvergeResult) {
	r := a.row
	service := *r.ContainerName
	if ctx.Err() != nil {
		return // stopped again: the row stays STARTING for the next start
	}
	if cur, err := store.New(e.Pool).GetDeploymentByID(ctx, r.ID); err != nil || cur.Status != "STARTING" {
		return
	}
	// This process is the deployment, so a verdict that never came does not make it a failure
	// while swarm still runs it.
	if conv.Status == swarm.ConvergeFailed && a.own && e.Driver.ServesDeployment(ctx, a.spec) {
		conv = swarm.ConvergeResult{Status: swarm.ConvergeHealthy}
	}
	now := time.Now().UTC()
	if conv.Status == swarm.ConvergeHealthy {
		// Read before the row changes, as the observation does. A row that cannot be announced yet
		// is left the way sweepInFlight leaves one whose service cannot be read: the observation
		// recovers and announces it, also after another restart.
		access, ok := e.liveServiceAccess(ctx, service)
		if !ok {
			detail := interruptedDetail + "\n[" + service + " runs this deployment, but its access could not be read: the observation settles and announces it]"
			e.log().Warn("an adopted deployment could not be announced yet; the observation does it", "application", r.ApplicationName, "service", service)
			_ = store.New(e.Pool).UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{
				ID: r.ID, Status: "FAILED", Detail: &detail, FinishedAt: &now, Interrupted: true,
			})
			return
		}
		detail := fmt.Sprintf("[adopted at startup: %s is running this deployment]", service)
		if err := domain.InTx(ctx, e.Pool, func(tx pgx.Tx) error {
			tq := store.New(tx)
			if err := tq.DecommissionActiveDeploymentsForPlace(ctx, store.DecommissionActiveDeploymentsForPlaceParams{
				ApplicationName: r.ApplicationName, EnvironmentID: r.EnvironmentID, FinishedAt: &now, ID: r.ID,
			}); err != nil {
				return err
			}
			return tq.UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{
				ID: r.ID, Status: "ACTIVE", Detail: &detail, FinishedAt: &now,
			})
		}); err != nil {
			e.log().Error("could not record an adopted deployment as ACTIVE", "application", r.ApplicationName, "error", err)
			return
		}
		e.AnnounceAdopted(ctx, r, access, now)
		// Accepted (qits-4310): Certs.AfterDeploy does not run here. Whether the replaced service
		// held its own certificate was known only to the process that applied the update, so an
		// adoption that leaves tls: own leaves the own set behind. It costs renewals and grants
		// nothing.
		if e.Egress != nil {
			e.Egress.Reconcile(ctx)
		}
		return
	}

	status, restored := "FAILED", ""
	switch {
	case conv.Status == swarm.ConvergeRolledBack:
		status = "ROLLED_BACK"
	case e.Driver.IsResolver(r.ApplicationName):
		restored = e.restoreResolverOf(ctx, a) + "\n"
	}
	detail, eventDetail := restored+failureText(conv.Detail), restored+failureText(conv.Event)
	_ = store.New(e.Pool).UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{
		ID: r.ID, Status: status, Detail: &detail, FinishedAt: &now,
	})
	if e.Announcer != nil {
		var variant *string
		if req, err := store.New(e.Pool).FindDeploymentRequestByDeploymentID(ctx, &r.ID); err == nil {
			variant = req.Variant
		}
		_ = e.Announcer.DeploymentFailed(causedBy(ctx, r.CausationID), domain.DeploymentFailedEvent{
			ApplicationName: r.ApplicationName, CommitSha: r.CommitSha, DeploymentID: &r.ID, Detail: &eventDetail,
			EnvironmentID: r.EnvironmentID, EnvironmentName: strPtrOrNil(a.tier.Name), FinishedAt: now, RunID: r.RunID,
			Status: status, Variant: variant, Version: deref(r.Version),
		})
	}
}

// restoreResolverOf is rollBackResolver for a deployment an earlier process applied. The failed
// release's file is read for what an update must undo; the restore does not depend on it, except
// when nothing else says how the previous version is configured.
func (e *Engine) restoreResolverOf(ctx context.Context, a adoptedRow) string {
	plan := e.planResolverRestore(ctx, a.tier, a.row.ApplicationName, a.row.ID, nil)
	failed := a.spec
	readCtx, cancel := context.WithTimeout(ctx, restorePlanTimeout)
	defer cancel()
	declared, err := e.declaredBy(readCtx, a.row)
	if err == nil {
		failed = declaredSpec(a.row.ApplicationName, a.spec.ServiceName, a.tier, declared)
		failed.DeploymentID, failed.CommitSha, failed.ImageRef = a.spec.DeploymentID, a.spec.CommitSha, a.spec.ImageRef
		failed.ExtraEnv, failed.SecretEnvKeys, failed.Resources = a.spec.ExtraEnv, a.spec.SecretEnvKeys, a.spec.Resources
		failed.TrustAnchorsPEM, failed.TrustAnchorsDigest = a.spec.TrustAnchorsPEM, a.spec.TrustAnchorsDigest
		if e.Certs != nil && declared.TLS != "" {
			failed.Access.ServedHosts = e.Certs.ServedHosts("qits", a.tier.Name, deref(a.row.BrowserHost))
		}
	} else if plan.previous != nil && plan.declared == nil &&
		!e.Driver.CanRevertTo(ctx, a.spec.ServiceName, plan.previous.ID) {
		return "[the resolver failed its health check, and it was not rolled back to " + plan.previous.ID + " (" + tagOfRow(*plan.previous) +
			"): no configuration for it could be read: " + plan.unreadable + "]"
	}
	return e.rollBackResolver(ctx, a.tier, failed, plan, deref(a.row.Version))
}

// restoreMissingResolver creates the last ACTIVE resolver again when the deployer was stopped
// after it had removed the service, and says what came of it. Nothing of the service is left, so
// this needs the version's own file from the git host.
func (e *Engine) restoreMissingResolver(ctx context.Context, r store.PdDeployment) string {
	a := e.rowSpec(ctx, r)
	plan := e.planResolverRestore(ctx, a.tier, r.ApplicationName, r.ID, nil)
	if plan.err == nil && plan.previous == nil {
		return ""
	}
	if plan.err == nil && plan.declared == nil {
		e.log().Error("the resolver has no service and could not be created again", "application", r.ApplicationName, "error", plan.unreadable)
		return "[the resolver has NO service: the restart fell between its removal and its creation, and the configuration of its last ACTIVE deployment " +
			plan.previous.ID + " (" + tagOfRow(*plan.previous) + ") could not be read: " + plan.unreadable + "]"
	}
	return e.rollBackResolver(ctx, a.tier, a.spec, plan, deref(r.Version))
}
