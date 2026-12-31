package deploy

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/dbdrops"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

const maxScaleReplicas = 1

var stampPrefixes = []string{"[scaled to ", "[not scaled to ", "[restarted by ", "[decommissioned by "}

// The shapes of the API, as docs/openapi.yml has them.
type (
	OperationResponse = apigen.OperationResponse
	StartResponse     = apigen.StartResponse
	RedeployResponse  = apigen.RedeployResponse
	RollbackRequest   = apigen.RollbackRequest
	RollbackResponse  = apigen.RollbackResponse
	RetireResponse    = apigen.RetireResponse
)

// DecommissionResponse is returned by POST /decommission.
type DecommissionResponse struct {
	ApplicationName     string                  `json:"applicationName"`
	EnvironmentName     *string                 `json:"environmentName"`
	CurrentDeploymentID *string                 `json:"currentDeploymentId"`
	PreviousStatus      *string                 `json:"previousStatus"`
	DecommissionedIDs   []string                `json:"decommissionedIds"`
	RemovedArtifacts    []peers.RemovedArtifact `json:"removedArtifacts"`
}

func parseApplicationID(id string, shortErr bool) (envID *string, appName string, err error) {
	colon := strings.IndexByte(id, ':')
	if colon <= 0 || colon >= len(id)-1 {
		if shortErr {
			return nil, "", domain.BadRequest(fmt.Sprintf("'%s' is not an application id: it reads <environmentId>:<name>", id))
		}
		return nil, "", domain.BadRequest(fmt.Sprintf("'%s' is not an application id: it reads <environmentId>:<name>, or platform:<name> for an application on no tier", id))
	}
	left := id[:colon]
	right := id[colon+1:]
	validApp, vErr := domain.RequireName(right, "application name")
	if vErr != nil {
		return nil, "", vErr
	}
	if left == "platform" {
		return nil, validApp, nil
	}
	return &left, validApp, nil
}

// environmentName is nil for an application on no tier, and when it cannot be read: the action it
// is shown with is already done.
func (e *Engine) environmentName(ctx context.Context, envID *string) *string {
	if envID == nil {
		return nil
	}
	env, err := store.New(e.Pool).GetEnvironmentByID(ctx, *envID)
	if err != nil {
		return nil
	}
	return &env.Name
}

// Scale implements POST /deployments/api/applications/{applicationId}/scale.
func (e *Engine) Scale(ctx context.Context, applicationID string, replicas *int, actor string) (OperationResponse, error) {
	if err := e.requireAcceptingLevers(); err != nil {
		return OperationResponse{}, err
	}
	if replicas == nil {
		return OperationResponse{}, domain.BadRequest("replicas is required")
	}
	if *replicas < 0 {
		return OperationResponse{}, domain.BadRequest("replicas cannot be negative")
	}
	if *replicas > maxScaleReplicas {
		return OperationResponse{}, domain.BadRequest("replicas must be between 0 and 1: every application here is deployed as a single task, and a second one would collide on a published host port or on a store with one writer")
	}
	envID, appName, err := parseApplicationID(applicationID, false)
	if err != nil {
		return OperationResponse{}, err
	}
	if appName == spec.PublicIngressApplication {
		return OperationResponse{}, domain.Conflict(fmt.Sprintf("%s runs on a standalone public-endpoint, not as a Swarm service, so it cannot be scaled", appName))
	}
	if err := e.refuseWhileMoving(ctx, envID, appName); err != nil {
		return OperationResponse{}, err
	}
	newest, err := e.requireRunnable(ctx, applicationID, appName, envID)
	if err != nil {
		return OperationResponse{}, err
	}
	svcName := *newest.ContainerName
	if *replicas == 0 {
		if err := e.refuseOwnService(ctx, svcName, fmt.Sprintf("%s is this deployer's own service (%s): scaled to 0 it could not start itself or anything else again", applicationID, svcName)); err != nil {
			return OperationResponse{}, err
		}
	}
	if strings.TrimSpace(actor) == "" {
		actor = "an operator"
	}
	n := *replicas
	depID := newest.ID
	if err := e.enqueueLever(func(wctx context.Context) {
		e.settlePlace(wctx, deref(envID), appName)
		if err := e.refuseWhileMoving(wctx, envID, appName); err != nil {
			e.log().Warn("a service was not changed", "service", svcName, "why", err)
			return
		}
		if e.Driver != nil {
			if err := e.Driver.Scale(wctx, svcName, n); err != nil {
				e.log().Warn("scale failed", "service", svcName, "replicas", n, "error", err)
				if e.Driver.HomeOf(svcName).State != homes.Docker && !stopping(wctx) {
					e.stampNotScaled(wctx, applicationID, n, actor, err)
				}
				return
			}
		}
		at := time.Now().UTC()
		cur, gErr := e.requireRunnable(wctx, applicationID, appName, envID)
		if gErr != nil {
			return
		}
		if n == 0 {
			stamp := fmt.Sprintf("[scaled to 0 by %s at %s: %s is declared to run no tasks, and the deployment is otherwise untouched]", actor, at.Format(time.RFC3339), svcName)
			detail := replaceLeadingStamp(deref(cur.Detail), stamp)
			st := cur.Status
			if st != "QUEUED" && st != "STARTING" {
				st = "SCALED_TO_ZERO"
			}
			_ = store.New(e.Pool).UpdateDeploymentStatus(wctx, store.UpdateDeploymentStatusParams{
				ID: cur.ID, Status: st, Detail: &detail, FinishedAt: cur.FinishedAt,
			})
		} else {
			stamp := fmt.Sprintf("[scaled to %d by %s at %s: the observation settles this row when the tasks are healthy]", n, actor, at.Format(time.RFC3339))
			detail := replaceLeadingStamp(deref(cur.Detail), stamp)
			_ = store.New(e.Pool).UpdateDeploymentDetailOnly(wctx, store.UpdateDeploymentDetailOnlyParams{
				ID: cur.ID, Detail: &detail,
			})
		}
	}); err != nil {
		return OperationResponse{}, err
	}
	shown := int32(n) // 0 or 1
	return OperationResponse{
		ApplicationName: appName,
		EnvironmentName: e.environmentName(ctx, envID),
		ServiceName:     svcName,
		DeploymentID:    depID,
		Replicas:        &shown,
	}, nil
}

// stampNotScaled says in the detail of an application's newest deployment that nodes-control did not scale it,
// or did not say that it has.
func (e *Engine) stampNotScaled(ctx context.Context, applicationID string, n int, actor string, why error) {
	envID, appName, err := parseApplicationID(applicationID, false)
	if err != nil {
		return
	}
	cur, err := e.requireRunnable(ctx, applicationID, appName, envID)
	if err != nil {
		return
	}
	outcome := "refused"
	if errors.Is(why, swarm.ErrNotKnown) {
		outcome = "not confirmed, and may still be done"
	}
	stamp := fmt.Sprintf("[not scaled to %d: what %s asked for at %s was %s: %s]", n, actor, time.Now().UTC().Format(time.RFC3339), outcome, firstLineOf(why.Error()))
	detail := replaceLeadingStamp(deref(cur.Detail), stamp)
	if err := store.New(e.Pool).UpdateDeploymentDetailOnly(ctx, store.UpdateDeploymentDetailOnlyParams{ID: cur.ID, Detail: &detail}); err != nil {
		e.log().Warn("why a service was not scaled could not be stored", "deployment", cur.ID, "error", err)
	}
}

// Restart implements POST /deployments/api/applications/{applicationId}/restart.
func (e *Engine) Restart(ctx context.Context, applicationID, actor string) (OperationResponse, error) {
	if err := e.requireAcceptingLevers(); err != nil {
		return OperationResponse{}, err
	}
	envID, appName, err := parseApplicationID(applicationID, false)
	if err != nil {
		return OperationResponse{}, err
	}
	if appName == spec.PublicIngressApplication {
		return OperationResponse{}, domain.Conflict(fmt.Sprintf("%s runs on a standalone public-endpoint, not as a Swarm service, so it cannot be restarted here", appName))
	}
	if err := e.refuseWhileMoving(ctx, envID, appName); err != nil {
		return OperationResponse{}, err
	}
	newest, err := e.requireRunnable(ctx, applicationID, appName, envID)
	if err != nil {
		return OperationResponse{}, err
	}
	svcName := *newest.ContainerName
	if err := e.refuseOwnService(ctx, svcName, fmt.Sprintf("%s is this deployer's own service (%s): a restart would stop the process that has to carry it out and record it", applicationID, svcName)); err != nil {
		return OperationResponse{}, err
	}
	if strings.TrimSpace(actor) == "" {
		actor = "an operator"
	}
	depID := newest.ID
	if err := e.enqueueLever(func(wctx context.Context) {
		e.settlePlace(wctx, deref(envID), appName)
		if err := e.refuseWhileMoving(wctx, envID, appName); err != nil {
			e.log().Warn("a service was not changed", "service", svcName, "why", err)
			return
		}
		if e.Driver != nil {
			if err := e.Driver.Restart(wctx, svcName); err != nil {
				e.log().Warn("restart failed", "service", svcName, "error", err)
				return
			}
		}
		at := time.Now().UTC()
		if cur, gErr := e.requireRunnable(wctx, applicationID, appName, envID); gErr == nil {
			stamp := fmt.Sprintf("[restarted by %s at %s: the tasks of %s were replaced, and this deployment is unchanged]", actor, at.Format(time.RFC3339), svcName)
			detail := replaceLeadingStamp(deref(cur.Detail), stamp)
			_ = store.New(e.Pool).UpdateDeploymentDetailOnly(wctx, store.UpdateDeploymentDetailOnlyParams{
				ID: cur.ID, Detail: &detail,
			})
		}
	}); err != nil {
		return OperationResponse{}, err
	}
	return OperationResponse{
		ApplicationName: appName,
		EnvironmentName: e.environmentName(ctx, envID),
		ServiceName:     svcName,
		DeploymentID:    depID,
		Replicas:        nil,
	}, nil
}

// Start implements POST /deployments/api/applications/{applicationId}/start.
func (e *Engine) Start(ctx context.Context, applicationID string) (StartResponse, error) {
	envID, appName, err := parseApplicationID(applicationID, false)
	if err != nil {
		return StartResponse{}, err
	}
	if e.isDeployer(ctx, appName, envID) {
		return StartResponse{}, domain.Conflict(fmt.Sprintf("%s is this deployer: it is running, since it answered, so there is nothing to start", appName))
	}
	if envID == nil || *envID == "" {
		return StartResponse{}, domain.NotFound(fmt.Sprintf("%s names no tier, so nothing of it is deployed to start", applicationID))
	}
	tier, active, reqRow, err := e.resolveActiveForAction(ctx, applicationID, appName, *envID, "start", "a start")
	if err != nil {
		return StartResponse{}, err
	}
	ver := deref(active.Version)
	if err := e.Ask(ctx, ReleaseInput{
		Repo:            peers.RepositoryRef{RepoID: deref(reqRow.RepoID), ProjectID: deref(reqRow.ProjectID), RepoName: deref(reqRow.RepoName)},
		ApplicationName: appName,
		Version:         ver,
	}); err != nil {
		return StartResponse{}, err
	}
	return StartResponse{
		ApplicationName: appName,
		EnvironmentName: &tier.Name,
		DeploymentID:    active.ID,
		Version:         ver,
	}, nil
}

// selfNote is what the caller of a redeploy of the deployer itself has to know (qits-4768): it is
// allowed, since the worker does it after the answer and the next process adopts the deployment.
// "" for every other application.
func (e *Engine) selfNote(ctx context.Context, appName string, envID *string, depID string) string {
	if !e.isDeployer(ctx, appName, envID) {
		return ""
	}
	return fmt.Sprintf("%s is this deployer, so it now replaces itself and does not answer for a moment. Its next process settles deployment %s; read the result there, in the list of deployments", appName, depID)
}

// RedeployOptions configures a manual redeploy.
type RedeployOptions struct {
	CutoverStorage bool
}

// Redeploy implements POST /deployments/api/applications/{applicationId}/redeploy.
func (e *Engine) Redeploy(ctx context.Context, applicationID string) (RedeployResponse, error) {
	return e.RedeployWithOptions(ctx, applicationID, RedeployOptions{})
}

// RedeployWithOptions implements POST /deployments/api/applications/{applicationId}/redeploy with options.
func (e *Engine) RedeployWithOptions(ctx context.Context, applicationID string, opts RedeployOptions) (RedeployResponse, error) {
	if err := e.requireAcceptingLevers(); err != nil {
		return RedeployResponse{}, err
	}
	envID, appName, err := parseApplicationID(applicationID, false)
	if err != nil {
		return RedeployResponse{}, err
	}
	if err := e.refuseWhileMoving(ctx, envID, appName); err != nil {
		return RedeployResponse{}, err
	}
	if envID == nil || *envID == "" {
		return RedeployResponse{}, domain.NotFound(fmt.Sprintf("%s names no tier, so nothing of it is deployed to redeploy", applicationID))
	}
	tier, active, reqRow, err := e.resolveActiveForAction(ctx, applicationID, appName, *envID, "redeploy", "a redeploy")
	if err != nil {
		return RedeployResponse{}, err
	}
	ver := deref(active.Version)
	newDepID := ids.New().String()
	if err := e.enqueueLever(func(wctx context.Context) {
		e.redeployOne(wctx, redeployJob{
			depID: newDepID, appName: appName, tier: tier, reqRow: reqRow, version: ver, causationID: nil, replaces: active.ID, cutoverStorage: opts.CutoverStorage,
		})
	}); err != nil {
		return RedeployResponse{}, err
	}
	return RedeployResponse{
		ApplicationName:       appName,
		EnvironmentName:       &tier.Name,
		DeploymentID:          newDepID,
		Version:               ver,
		Services:              []string{domain.WireAlias(tier.Name, appName)},
		VariantsNotRedeployed: []string{},
		Note:                  e.selfNote(ctx, appName, envID, newDepID),
	}, nil
}

// Rollback implements POST /deployments/api/applications/{applicationId}/rollback.
func (e *Engine) Rollback(ctx context.Context, applicationID string, req *RollbackRequest, actor string) (RollbackResponse, error) {
	if err := e.requireAcceptingLevers(); err != nil {
		return RollbackResponse{}, err
	}
	if req == nil {
		return RollbackResponse{}, domain.BadRequest(`the rollback body must be {"version":"<version>","reason":"<why>"}`)
	}
	envID, appName, err := parseApplicationID(applicationID, false)
	if err != nil {
		return RollbackResponse{}, err
	}
	if err := e.refuseWhileMoving(ctx, envID, appName); err != nil {
		return RollbackResponse{}, err
	}
	// Whatever the request accepts: a deployer that is stopped for an older version that does not start
	// can put nothing back.
	if e.isDeployer(ctx, appName, envID) {
		return RollbackResponse{}, domain.Conflict(fmt.Sprintf("%s is this deployer: a rollback would stop the process that has to carry it out, and acceptDowntime does not allow it; release a fixed version instead", appName))
	}
	targetVer := strings.TrimSpace(req.Version)
	if targetVer == "" {
		return RollbackResponse{}, domain.BadRequest("version is required: the earlier version to put back")
	}
	reason := strings.TrimSpace(req.Reason)
	if reason == "" {
		return RollbackResponse{}, domain.BadRequest("reason is required: why this application is being rolled back")
	}
	if len(reason) > 500 {
		return RollbackResponse{}, domain.BadRequest(fmt.Sprintf("reason is at most 500 characters, and this one is %d", len(reason)))
	}
	if envID == nil || *envID == "" {
		return RollbackResponse{}, domain.NotFound(fmt.Sprintf("%s names no tier, so nothing of it is deployed to roll back", applicationID))
	}
	tier, active, reqRow, err := e.resolveActiveForAction(ctx, applicationID, appName, *envID, "roll back", "a rollback")
	if err != nil {
		return RollbackResponse{}, err
	}
	fromVer := deref(active.Version)
	deps, err := store.New(e.Pool).ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{
		ApplicationName: appName, EnvironmentID: envID,
	})
	if err != nil {
		return RollbackResponse{}, err
	}
	retiredAt, err := e.purgedUntil(ctx, appName, envID)
	if err != nil {
		return RollbackResponse{}, err
	}
	served := map[string]bool{}
	purged := map[string]bool{}
	for _, d := range deps {
		if isPurged(d, retiredAt) {
			if d.Version != nil && *d.Version != "" {
				purged[*d.Version] = true
			}
			continue
		}
		if hasServed(d) && d.Version != nil && *d.Version != "" && *d.Version != fromVer {
			served[*d.Version] = true
		}
	}
	if !served[targetVer] && purged[targetVer] {
		return RollbackResponse{}, domain.Conflict(fmt.Sprintf("%s has never served %s in %s since it was retired (its artifacts are purged; serving %s)", appName, targetVer, tier.Name, fromVer))
	}
	if !served[targetVer] {
		return RollbackResponse{}, domain.Conflict(fmt.Sprintf("%s has never served %s in %s (serving %s)", appName, targetVer, tier.Name, fromVer))
	}
	if floor, floorReason := effectiveRollbackFloor(deps, retiredAt); floor != "" && domain.CompareVersions(targetVer, floor) < 0 {
		return RollbackResponse{}, domain.Conflict(fmt.Sprintf("%s cannot be rolled back to %s: its rollback floor is %s (%s)", appName, targetVer, floor, floorReason))
	}

	// A stop-first target is dark between the two, so the caller has to accept that.
	if e.GitHost != nil {
		path := ".config/qits/deployments.yml"
		blob, bErr := e.GitHost.ReadBlob(ctx, peers.RepositoryRef{
			RepoID: deref(reqRow.RepoID), ProjectID: deref(reqRow.ProjectID), RepoName: deref(reqRow.RepoName),
		}, "refs/tags/"+targetVer, path)
		if bErr != nil {
			return RollbackResponse{}, domain.BadGateway(fmt.Sprintf("could not read %s of %s at %s to check its update order: %v", path, appName, targetVer, bErr))
		}
		if !blob.Found {
			return RollbackResponse{}, domain.Conflict(fmt.Sprintf("%s declares no %s at %s, so how it is updated is unknown; roll it back by a person", appName, path, targetVer))
		}
		parsed, pErr := spec.Parse(blob.Content, path)
		if pErr != nil {
			return RollbackResponse{}, domain.BadGateway(fmt.Sprintf("could not read %s of %s at %s to check its update order: %v", path, appName, targetVer, pErr))
		}
		service := cmp.Or(strings.TrimSpace(deref(active.ContainerName)), domain.WireAlias(tier.Name, appName))
		if e.Driver != nil && !parsed.PublicIngress {
			var projectSlug, component string
			if hasPrivateVolumes(parsed.Volumes) {
				if p, pErr := e.projectOf(ctx, deref(reqRow.ProjectID), appName, tier.ID); pErr == nil {
					projectSlug = p.Slug
					component = e.resolveComponent(ctx, p.Slug, deref(reqRow.RepoID), deref(reqRow.RepoName))
				}
			}
			said, paths, mErr := e.Driver.DroppedMounts(ctx, swarm.ServiceSpec{
				ApplicationName: appName,
				ProjectSlug:     projectSlug,
				Component:       component,
				Volumes:         parsed.Volumes,
				Binds:           parsed.Binds,
				RetiredMounts:   parsed.RetiredMounts,
			}, service)
			if mErr != nil {
				return RollbackResponse{}, domain.BadGateway(fmt.Sprintf("could not check the live mounts of %s before rolling back: %v; nothing was changed", service, mErr))
			}
			if len(paths) > 0 {
				return RollbackResponse{}, domain.Conflict(fmt.Sprintf(
					"rolling back %s to %s would drop what %s mounts now: %s. Nothing was changed. Release a new version instead, either keeping those mounts or declaring `retired-mounts: %s` in its deployments.yml",
					appName, targetVer, service, strings.Join(said, ", "), strings.Join(paths, ", "),
				))
			}
		}
		if parsed.UpdateOrder == spec.UpdateOrderStopFirst {
			if req.AcceptDowntime == nil || !*req.AcceptDowntime {
				return RollbackResponse{}, domain.Conflict(fmt.Sprintf("%s is stop-first at %s: a rollback would stop it before its successor starts; acceptDowntime: true in the request allows it", appName, targetVer))
			}
			// Asked here: isDeployer says no for a name it does not know while the answer is not known.
			if err := e.refuseOwnService(ctx, service, fmt.Sprintf("%s is this deployer's own service (%s): a rollback would stop the process that has to carry it out", appName, service)); err != nil {
				return RollbackResponse{}, err
			}
			reason += " (downtime accepted)"
		}
	}

	if strings.TrimSpace(actor) == "" {
		actor = "an operator"
	}
	eventID := ids.New().String()
	newDepID := ids.New().String()
	if err := e.enqueueLever(func(wctx context.Context) {
		e.redeployOne(wctx, redeployJob{
			depID: newDepID, appName: appName, tier: tier, reqRow: reqRow, version: targetVer, causationID: &eventID, replaces: active.ID,
		})
	}); err != nil {
		return RollbackResponse{}, err
	}
	if e.Announcer != nil {
		_ = e.Announcer.ApplicationRollbackRequested(ctx, domain.ApplicationRollbackRequestedEvent{
			ApplicationName: appName,
			DeploymentID:    active.ID,
			EnvironmentID:   tier.ID,
			EnvironmentName: tier.Name,
			EventID:         eventID,
			FromVersion:     fromVer,
			ProjectID:       reqRow.ProjectID,
			Reason:          reason,
			RequestedAt:     time.Now().UTC(),
			RequestedBy:     &actor,
			ToVersion:       targetVer,
		})
	}
	return RollbackResponse{
		ApplicationName: appName,
		EnvironmentName: &tier.Name,
		FromVersion:     fromVer,
		ToVersion:       targetVer,
		DeploymentID:    active.ID,
	}, nil
}

// purgedUntil is the newest decommission of an application in a tier, or zero. A retirement is a
// boundary: what was deployed at or before it had its image and pacts purged, so it is no rollback
// target.
func (e *Engine) purgedUntil(ctx context.Context, appName string, envID *string) (time.Time, error) {
	at, err := store.New(e.Pool).GetLatestDecommissionAt(ctx, store.GetLatestDecommissionAtParams{
		ApplicationName: appName, EnvironmentID: envID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, nil
	}
	return at, err
}

func isPurged(d store.PdDeployment, until time.Time) bool {
	return !until.IsZero() && !d.CreatedAt.After(until)
}

// hasServed reports whether a deployment serves or served its place, so that its version can be put
// back while it is not purged.
func hasServed(d store.PdDeployment) bool {
	return (d.Status == "ACTIVE" || d.Status == "DECOMMISSIONED") && !neverRan(d)
}

// servedForFloor reports whether a deployment actually served its place and therefore participates
// in determining the effective rollback floor.
func servedForFloor(d store.PdDeployment) bool {
	switch d.Status {
	case "ACTIVE", "SCALED_TO_ZERO", "GONE":
		return true
	case "DECOMMISSIONED":
		return !neverRan(d)
	default:
		return false
	}
}

func effectiveRollbackFloor(deps []store.PdDeployment, retiredAt time.Time) (string, string) {
	rows := make([]domain.ServedFloorRow, 0, len(deps))
	for _, d := range deps {
		if isPurged(d, retiredAt) || !servedForFloor(d) || d.Version == nil || *d.Version == "" {
			continue
		}
		var seq int64
		if d.Seq != nil {
			seq = *d.Seq
		}
		rows = append(rows, domain.ServedFloorRow{
			Version:             *d.Version,
			Seq:                 seq,
			RollbackFloor:       deref(d.RollbackFloor),
			RollbackFloorReason: deref(d.RollbackFloorReason),
		})
	}
	return domain.EffectiveRollbackFloor(rows)
}

// Retire implements POST /deployments/api/applications/{applicationId}/retire. keepDatabase true
// holds the databases, false ends such a hold, and nil leaves it as it is.
func (e *Engine) Retire(ctx context.Context, applicationID string, keepDatabase *bool, actor string) (RetireResponse, error) {
	if err := e.requireAcceptingLevers(); err != nil {
		return RetireResponse{}, err
	}
	envID, appName, err := parseApplicationID(applicationID, true)
	if err != nil {
		return RetireResponse{}, err
	}
	if err := e.refuseWhileMoving(ctx, envID, appName); err != nil {
		return RetireResponse{}, err
	}
	deps, err := store.New(e.Pool).ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{
		ApplicationName: appName, EnvironmentID: envID,
	})
	if err != nil {
		return RetireResponse{}, err
	}
	if len(deps) == 0 {
		return RetireResponse{}, domain.NotFound(fmt.Sprintf("nothing has ever been deployed for %s, so there is nothing to retire", applicationID))
	}
	newest := deps[0]
	if newest.Status == "QUEUED" || newest.Status == "STARTING" {
		waitingOnSwap := false
		if envID != nil && !slices.ContainsFunc(deps, func(d store.PdDeployment) bool { return d.Status == "STARTING" }) {
			swap, err := oneSwap(store.New(e.Pool).GetRenameSwap(ctx, store.GetRenameSwapParams{
				EnvironmentID: *envID, Predecessor: appName,
			}))
			if err != nil {
				return RetireResponse{}, err
			}
			waitingOnSwap = swap != nil
		}
		if !waitingOnSwap {
			return RetireResponse{}, domain.Conflict(fmt.Sprintf("the newest deployment of %s is %s, so the deploy worker still has work for this application: retire it once that deployment has settled", applicationID, newest.Status))
		}
	}
	if envID == nil {
		return RetireResponse{}, domain.NotFound("No such environment: platform")
	}
	tier, err := store.New(e.Pool).GetEnvironmentByID(ctx, *envID)
	if errors.Is(err, pgx.ErrNoRows) {
		return RetireResponse{}, domain.NotFound("No such environment: " + *envID)
	}
	if err != nil {
		return RetireResponse{}, err
	}
	refuseOwn := func(service string) error {
		return e.refuseOwnService(ctx, service, fmt.Sprintf("%s is this deployer's own service (%s): retiring it would remove the service this door answers on, with the rest of the retirement still to run", applicationID, service))
	}
	svcName := serviceOf(deps, tier.Name, appName)
	if err := refuseOwn(svcName); err != nil {
		return RetireResponse{}, err
	}
	// Read here, where what is not known can still refuse: the retirement announces the
	// access and removes the service. A service that is gone already is announced as public.
	access := liveAccess{exposure: string(spec.ExposurePublic)}
	live, ok := e.liveServicesOf(ctx, tier.ID, appName, svcName)
	if !ok {
		return RetireResponse{}, domain.BadGateway(fmt.Sprintf("nodes-control did not say how %s is reached, so nothing was retired: try again", svcName))
	}
	for _, s := range live {
		if err := refuseOwn(s.Service); err != nil {
			return RetireResponse{}, err
		}
	}
	if len(live) > 0 {
		svcName, access = live[0].Service, accessOf(live[0])
	}
	if strings.TrimSpace(actor) == "" {
		actor = "an operator"
	}
	// Reserve the lever slot before mutating drop dates so a concurrent drain/stop refuses before
	// markDatabases writes anything, and an accepted Retire finishes before any self-update runs.
	commit, abort, err := e.reserveLever()
	if err != nil {
		return RetireResponse{}, err
	}
	defer abort()
	// Dates and holds are written here and not by the queued work, so that the answer says what is on
	// record and the newest request wins. If the retirement then fails, the sweep takes the dates away
	// again, before it drops anything; a hold stays.
	databases, notice, err := e.markDatabases(ctx, appName, tier.Name, keepDatabase)
	if err != nil {
		return RetireResponse{}, err
	}
	prevStatus := newest.Status
	depID := newest.ID
	if err := commit(func(wctx context.Context) {
		e.settlePlace(wctx, tier.ID, appName)
		if err := e.refuseWhileMoving(wctx, &tier.ID, appName); err != nil {
			e.log().Warn("an application was not retired", "application", appName, "why", err)
			return
		}
		e.executeRetire(wctx, appName, tier, svcName, depID, actor, access)
	}); err != nil {
		return RetireResponse{}, err
	}
	return RetireResponse{
		ApplicationName: appName,
		EnvironmentName: &tier.Name,
		ServiceName:     svcName,
		DeploymentID:    depID,
		PreviousStatus:  prevStatus,
		Databases:       databases,
		DatabaseNotice:  notice,
	}, nil
}

// serviceOf is the name the runtime holds a place's service under: the one its deployment recorded,
// since a service keeps its name when its environment is renamed (qits-4782). It is made from the
// environment's name only when no deployment recorded one. rows are the place's, newest first.
func serviceOf(rows []store.PdDeployment, envName, appName string) string {
	if len(rows) > 0 {
		row, _ := predecessorRow(rows)
		if name := strings.TrimSpace(deref(row.ContainerName)); name != "" {
			return name
		}
	}
	return domain.WireAlias(envName, appName)
}

// liveServicesOf are the services that run a place now, the recorded one first: that one, or its
// seed twin, and every other that its labels give to the place. False when they are not known, or what one
// has that may be of the place.
func (e *Engine) liveServicesOf(ctx context.Context, envID, appName, recorded string) ([]domain.LabelledService, bool) {
	if e.Driver == nil {
		return nil, true
	}
	all, unknown, ok := e.Driver.KnownServices(ctx)
	if !ok {
		return nil, false
	}
	for _, u := range unknown {
		if u.MayBeOf(envID, appName, recorded) {
			e.log().Warn("nodes-control did not say what a service has, which may be the application's", "service", u.Service, "application", appName)
			return nil, false
		}
	}
	var named, labelled []domain.LabelledService
	for _, s := range all {
		tier := s.Label(domain.LabelEnvironment)
		switch {
		case tier != "" && tier != envID: // another environment may hold the recorded name by now
		case s.Service == recorded, s.Service == "qits_"+recorded:
			named = append(named, s)
		case tier == envID && s.Label(domain.LabelAppName) == appName:
			labelled = append(labelled, s)
		}
	}
	return append(named, labelled...), true
}

func (e *Engine) executeRetire(ctx context.Context, appName string, tier store.PdEnvironment, svcName, newestDepID, actor string, access liveAccess) {
	// The services go first: while one runs, or that is not known, it keeps all that it needs, and
	// its rows still say that it is deployed, so the retirement can be asked for again.
	live, ok := e.liveServicesOf(ctx, tier.ID, appName, svcName)
	if !ok {
		e.log().Warn("nodes-control did not say which services there are, so nothing was retired; retire it again", "application", appName, "environment", tier.Name)
		return
	}
	for _, s := range live {
		if err := e.Driver.RemoveService(ctx, s.Service); err != nil {
			e.log().Warn("could not remove a service, so its application was not retired; retire it again", "application", appName, "environment", tier.Name, "service", s.Service, "error", err)
			return
		}
	}
	if e.Driver != nil && e.Driver.WillRequest(svcName) {
		// It does not run, as it was removed for a successor that failed, and it was still to be put back.
		if err := e.Driver.RemoveService(ctx, svcName); err != nil {
			e.log().Warn("a service is still to be put back, so its application was not retired; retire it again", "application", appName, "environment", tier.Name, "service", svcName, "error", err)
			return
		}
	}
	now := time.Now().UTC()
	q := store.New(e.Pool)
	stamp := fmt.Sprintf("[decommissioned by %s at %s: this application is retired — nothing deploys under this name any more, and the rows below are what it did while it existed]", actor, now.Format(time.RFC3339))
	verdict := newVerdict(newestDepID, nil, now, domain.DeploymentActiveEvent{
		ApplicationName: appName,
		DeploymentID:    newestDepID,
		Endpoints:       []domain.DeploymentEndpointEvent{},
		EnvironmentID:   &tier.ID,
		EnvironmentName: &tier.Name,
		Exposure:        access.exposure,
		FinishedAt:      now,
		Ingress:         access.ingress,
		Navigation:      []domain.NavigationEntryEvent{},
		PublicName:      access.publicName,
	})
	var decommissionedQueued []string
	if err := domain.InTx(ctx, e.Pool, func(tx pgx.Tx) error {
		tq := store.New(tx)
		deps, err := tq.ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{
			ApplicationName: appName, EnvironmentID: &tier.ID,
		})
		if err != nil {
			return err
		}
		swap, err := oneSwap(tq.GetRenameSwap(ctx, store.GetRenameSwapParams{
			EnvironmentID: tier.ID, Predecessor: appName,
		}))
		if err != nil {
			return err
		}
		deployed := deployedRows(deps)
		for i, d := range deps {
			isSwapPred := swap != nil && d.ID == swap.PredecessorDeployment && d.Status != "DECOMMISSIONED"
			if (i == 0 && d.Status != "DECOMMISSIONED") || d.Status == "SPEC_UNREADABLE" || d.Status == "QUEUED" || deployed[d.ID] || isSwapPred {
				detail := replaceLeadingStamp(deref(d.Detail), stamp)
				if err := tq.UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{
					ID: d.ID, Status: "DECOMMISSIONED", Detail: &detail, FinishedAt: &now,
				}); err != nil {
					return err
				}
				if d.Status == "QUEUED" {
					decommissionedQueued = append(decommissionedQueued, d.ID)
				}
			}
		}
		return verdict.record(ctx, tq)
	}); err != nil {
		e.log().Error("a retirement could not be recorded, so only the services were removed; retire the application again", "application", appName, "environment", tier.Name, "error", err)
		return
	}
	for _, id := range decommissionedQueued {
		e.dropHeldRedeploy(id)
	}
	e.settleVerdicts(ctx)
	if e.Topology != nil {
		_ = e.Topology.DeleteService(ctx, appName)
	}
	_ = q.DeleteSettingsForPlace(ctx, store.DeleteSettingsForPlaceParams{
		ApplicationName: appName, EnvironmentName: tier.Name,
	})
	if e.Resources != nil {
		_ = e.Resources.RetireIdpClientUnlessReferenced(ctx, appName, tier.Name)
	}
	_ = e.releasePublishOwners(ctx, tier.ID, appName)
	if e.Certs != nil {
		e.Certs.Release(ctx, appName, svcName)
	}
	// Again, as a sweep since the request took the dates of an application that was still live. Never
	// with the request's own flag: a newer request may have set or ended a hold since.
	if e.DBDrops != nil {
		if err := e.DBDrops.MarkRetired(ctx, appName, tier.Name, nil); err != nil {
			e.log().Error("a retired application's databases may have no drop date; the next sweep gives them one", "application", appName, "environment", tier.Name, "error", err)
		}
	}
	e.settleEndpoints(ctx)
}

// markDatabases gives the application's databases their drop date, or holds them, and says what
// becomes of each.
func (e *Engine) markDatabases(ctx context.Context, appName, envName string, keep *bool) ([]apigen.RetiredDatabase, string, error) {
	out := []apigen.RetiredDatabase{}
	if e.DBDrops == nil {
		return out, "", nil
	}
	if keep == nil {
		if err := e.DBDrops.RenewHold(ctx, appName, envName); err != nil {
			return nil, "", err
		}
	}
	err := e.DBDrops.MarkRetired(ctx, appName, envName, keep)
	if errors.Is(err, dbdrops.ErrDropping) {
		return nil, "", domain.Conflict(fmt.Sprintf("the 7 days are over and a database of %s in %s is being deleted right now, so it cannot be kept any more; nothing was changed", appName, envName))
	}
	if err != nil {
		return nil, "", err
	}
	planned, err := e.DBDrops.Planned(ctx, appName, envName)
	if err != nil {
		return nil, "", err
	}
	if len(planned) == 0 {
		return out, "It has no database.", nil
	}
	var lines []string
	dropped, held := false, false
	for _, p := range planned {
		d := apigen.RetiredDatabase{Name: p.Database, DropAfter: p.DropAfter, KeptBecause: nil}
		if p.Dropping {
			lines = append(lines, fmt.Sprintf("The database %s is being deleted for good now, with its role.", p.Database))
		} else if p.DropAfter != nil {
			dropped = true
			lines = append(lines, fmt.Sprintf("The database %s is deleted for good after %s, with its role.", p.Database, p.DropAfter.Format(time.RFC3339)))
		} else {
			held = held || p.Held
			d.KeptBecause = &p.KeptBecause
			lines = append(lines, fmt.Sprintf("The database %s is kept: %s.", p.Database, p.KeptBecause))
		}
		out = append(out, d)
	}
	command := fmt.Sprintf("qits deployments retire --application %s --environment %s", appName, envName)
	if dropped {
		lines = append(lines, "To keep it: "+command+" --keep-database")
	}
	if held {
		lines = append(lines, "To let it be deleted, 7 days later: "+command+" --no-keep-database")
	}
	return out, strings.Join(lines, "\n"), nil
}

// Decommission implements POST /deployments/api/applications/{applicationId}/decommission (synchronous 200).
// askedProject is the slug that settles the project where the records do not, or nil.
func (e *Engine) Decommission(ctx context.Context, applicationID string, askedProject *string, askedRepos []string, actor string) (DecommissionResponse, error) {
	envID, appName, err := parseApplicationID(applicationID, false)
	if err != nil {
		return DecommissionResponse{}, err
	}
	if err := e.refuseWhileMoving(ctx, envID, appName); err != nil {
		return DecommissionResponse{}, err
	}
	for i, r := range askedRepos {
		valid, vErr := domain.RequireName(r, "repository name")
		if vErr != nil {
			return DecommissionResponse{}, vErr
		}
		askedRepos[i] = valid
	}
	if askedProject != nil {
		if err := requireProjectSlug(*askedProject); err != nil {
			return DecommissionResponse{}, err
		}
	}
	if strings.TrimSpace(actor) == "" {
		actor = "an operator"
	}

	q := store.New(e.Pool)
	deps, err := q.ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{
		ApplicationName: appName, EnvironmentID: envID,
	})
	if err != nil {
		return DecommissionResponse{}, err
	}

	var currentDepID, prevStatus *string
	decommissionedIDs := []string{}
	now := time.Now().UTC()

	// What the purge names is read before anything is written, so a failed read or an unknown project
	// leaves the place exactly as it was and the call can simply be made again.
	var project string
	var repos []string
	var reposJSON []byte
	readScope := func() error {
		var err error
		if project, repos, err = e.purgeScope(ctx, applicationID, appName, deps, askedProject, askedRepos); err != nil {
			return err
		}
		reposJSON, _ = json.Marshal(repos)
		return nil
	}

	if len(deps) == 0 {
		if len(askedRepos) == 0 {
			return DecommissionResponse{}, domain.NotFound(fmt.Sprintf("nothing has ever been deployed for %s, so there is nothing to retire", applicationID))
		}
		// The purge deletes for good, so a mistyped id must not reach it.
		if envID != nil {
			if _, err := q.GetEnvironmentByID(ctx, *envID); errors.Is(err, pgx.ErrNoRows) {
				return DecommissionResponse{}, domain.NotFound("No such environment: " + *envID)
			} else if err != nil {
				return DecommissionResponse{}, err
			}
		}
		if err := e.refuseIfInUse(ctx, applicationID, appName); err != nil {
			return DecommissionResponse{}, err
		}
		if err := readScope(); err != nil {
			return DecommissionResponse{}, err
		}
	} else {
		newest := deps[0]
		if newest.Status == "ACTIVE" || newest.Status == "SCALED_TO_ZERO" {
			return DecommissionResponse{}, domain.Conflict(fmt.Sprintf("the newest deployment of %s is %s, so this application is still deployed: take it out of its repository's deployments.yml and let the deployment stop, or scale it to 0 and remove the service, before retiring the name", applicationID, newest.Status))
		}
		if newest.Status == "QUEUED" || newest.Status == "STARTING" {
			return DecommissionResponse{}, domain.Conflict(fmt.Sprintf("the newest deployment of %s is %s, so the deploy worker still has work for this application: retire it once that deployment has settled", applicationID, newest.Status))
		}
		// A failed or refused deployment on top does not stop what an older row still runs.
		deployed := deployedRows(deps)
		for _, d := range deps {
			if deployed[d.ID] {
				return DecommissionResponse{}, domain.Conflict(fmt.Sprintf("the newest deployment of %s is %s, but its deployment %s is %s, so this application is still deployed: retire it, which removes its service, before purging the name", applicationID, newest.Status, d.ID, d.Status))
			}
		}
		if err := readScope(); err != nil {
			return DecommissionResponse{}, err
		}
		idCopy, stCopy := newest.ID, newest.Status
		currentDepID, prevStatus = &idCopy, &stCopy
		stamp := fmt.Sprintf("[decommissioned by %s at %s: this application is retired — nothing deploys under this name any more, and the rows below are what it did while it existed]", actor, now.Format(time.RFC3339))
		for i, d := range deps {
			if (i == 0 && d.Status != "DECOMMISSIONED") || d.Status == "SPEC_UNREADABLE" {
				detail := replaceLeadingStamp(deref(d.Detail), stamp)
				if err := q.UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{
					ID: d.ID, Status: "DECOMMISSIONED", Detail: &detail, FinishedAt: &now,
				}); err != nil {
					return DecommissionResponse{}, err
				}
				decommissionedIDs = append(decommissionedIDs, d.ID)
			}
		}
		if envID != nil {
			_ = e.releasePublishOwners(ctx, *envID, appName)
		}
		if e.Certs != nil {
			e.Certs.Release(ctx, appName, "")
		}
	}

	var removed []peers.RemovedArtifact
	if e.Artifacts != nil {
		var purgeErr error
		removed, purgeErr = e.Artifacts.Purge(ctx, appName, project, repos)
		if purgeErr != nil {
			msg := purgeErr.Error()
			_ = q.InsertDecommission(ctx, store.InsertDecommissionParams{
				ID: ids.New().String(), ApplicationName: appName, EnvironmentID: envID,
				Actor: &actor, DecommissionedAt: now, Repositories: reposJSON,
				PurgeOutcome: "FAILED", Removed: nil, FailureDetail: &msg,
			})
			return DecommissionResponse{}, domain.BadGateway(fmt.Sprintf("%s is decommissioned, but purging its published artifacts failed: %s — call decommission again to retry the purge", applicationID, msg))
		}
	}
	if removed == nil {
		removed = []peers.RemovedArtifact{}
	}
	remJSON, _ := json.Marshal(removed)
	_ = q.InsertDecommission(ctx, store.InsertDecommissionParams{
		ID: ids.New().String(), ApplicationName: appName, EnvironmentID: envID,
		Actor: &actor, DecommissionedAt: now, Repositories: reposJSON,
		PurgeOutcome: "PURGED", Removed: remJSON,
	})

	return DecommissionResponse{
		ApplicationName:     appName,
		EnvironmentName:     e.environmentName(ctx, envID),
		CurrentDeploymentID: currentDepID,
		PreviousStatus:      prevStatus,
		DecommissionedIDs:   decommissionedIDs,
		RemovedArtifacts:    removed,
	}, nil
}

func (e *Engine) refuseIfInUse(ctx context.Context, applicationID, appName string) error {
	q := store.New(e.Pool)
	anyDeps, err := q.ListDeploymentsByApplicationDesc(ctx, appName)
	if err != nil {
		return err
	}
	if len(anyDeps) > 0 {
		return domain.Conflict(fmt.Sprintf("nothing has ever been deployed for %s, but %s has deployments in other tiers: decommission it there, since its artifacts are shared by name", applicationID, appName))
	}
	unsettled, err := q.ListUnsettledDeploymentRequestsForApp(ctx, appName)
	if err != nil {
		return err
	}
	if len(unsettled) > 0 {
		return domain.Conflict(fmt.Sprintf("%s has a deployment request held for manual deployment: its artifacts are about to be deployed, so they are not purged; approve or decline that request first", appName))
	}
	return nil
}

// requireRunnable is the deployment that owns the place's service. A failed, rolled-back, or
// refused deployment on top of a serving one does not take ownership from it.
func (e *Engine) requireRunnable(ctx context.Context, applicationID, appName string, envID *string) (store.PdDeployment, error) {
	deps, err := store.New(e.Pool).ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{
		ApplicationName: appName, EnvironmentID: envID,
	})
	if err != nil {
		return store.PdDeployment{}, err
	}
	if len(deps) == 0 {
		return store.PdDeployment{}, domain.NotFound(fmt.Sprintf("nothing has ever been deployed for %s, so there is nothing to run", applicationID))
	}
	if d, ok := runnableRow(deps); ok {
		return d, nil
	}
	return store.PdDeployment{}, domain.Conflict(fmt.Sprintf("%s never reached the orchestrator, so no service carries this application yet", applicationID))
}

func hasContainer(d store.PdDeployment) bool {
	return strings.TrimSpace(deref(d.ContainerName)) != ""
}

// runnableRow picks the deployment that owns the place's service from its rows, newest first,
// considering only rows with a non-empty container_name:
//  1. the newest row deployedRows considers deployed (ACTIVE, or an unreplaced SCALED_TO_ZERO);
//  2. an unreplaced GONE row beneath ROLLED_BACK rows (Swarm rolled those back to the predecessor);
//  3. otherwise the newest row with a container (e.g. a first FAILED or STARTING deployment).
func runnableRow(deps []store.PdDeployment) (store.PdDeployment, bool) {
	deployed := deployedRows(deps)
	for _, d := range deps {
		if deployed[d.ID] && hasContainer(d) {
			return d, true
		}
	}
	for _, d := range deps {
		if d.Status == "GONE" && hasContainer(d) {
			return d, true
		}
		if d.Status == "ROLLED_BACK" {
			continue
		}
		if d.Status == "DECOMMISSIONED" || hasContainer(d) {
			break
		}
	}
	for _, d := range deps {
		if hasContainer(d) {
			return d, true
		}
	}
	return store.PdDeployment{}, false
}

// deployedRows are the ids of the rows that say the place is still deployed, of its rows newest
// first: every ACTIVE one, and a SCALED_TO_ZERO one unless a newer deployment took its place. A
// deployment over a stopped one leaves that row as it is, so an older one is only history.
func deployedRows(deps []store.PdDeployment) map[string]bool {
	out := map[string]bool{}
	replaced := false
	for _, d := range deps {
		switch d.Status {
		case "ACTIVE":
			out[d.ID] = true
			replaced = true
		case "SCALED_TO_ZERO":
			if !replaced {
				out[d.ID] = true
			}
			replaced = true
		case "GONE", "DECOMMISSIONED":
			replaced = true
		}
	}
	return out
}

func (e *Engine) resolveActiveForAction(ctx context.Context, applicationID, appName, envID, verb, noun string) (store.PdEnvironment, store.PdDeployment, store.PdDeploymentRequest, error) {
	return e.activeOf(ctx, applicationID, appName, envID, verb, noun, true)
}

// activeOf is the live deployment of a place. decides says that one that has not ended is a refusal.
func (e *Engine) activeOf(ctx context.Context, applicationID, appName, envID, verb, noun string, decides bool) (store.PdEnvironment, store.PdDeployment, store.PdDeploymentRequest, error) {
	q := store.New(e.Pool)
	tier, err := q.GetEnvironmentByID(ctx, envID)
	if errors.Is(err, pgx.ErrNoRows) {
		return store.PdEnvironment{}, store.PdDeployment{}, store.PdDeploymentRequest{}, domain.NotFound("No such environment: " + envID)
	}
	if err != nil {
		return store.PdEnvironment{}, store.PdDeployment{}, store.PdDeploymentRequest{}, err
	}
	deps, err := q.ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{
		ApplicationName: appName, EnvironmentID: &envID,
	})
	if err != nil {
		return store.PdEnvironment{}, store.PdDeployment{}, store.PdDeploymentRequest{}, err
	}
	if len(deps) == 0 {
		return store.PdEnvironment{}, store.PdDeployment{}, store.PdDeploymentRequest{}, domain.NotFound(fmt.Sprintf("nothing has ever been deployed for %s, so there is nothing to %s", applicationID, verb))
	}
	for _, d := range deps {
		if decides && (d.Status == "QUEUED" || d.Status == "STARTING") {
			return store.PdEnvironment{}, store.PdDeployment{}, store.PdDeploymentRequest{}, domain.Conflict(fmt.Sprintf("deployment %s of %s is %s: it decides what runs, so %s waits for it", d.ID, applicationID, d.Status, noun))
		}
	}
	var active *store.PdDeployment
	for i := range deps {
		if deps[i].Status == "ACTIVE" {
			active = &deps[i]
			break
		}
	}
	if active == nil {
		return store.PdEnvironment{}, store.PdDeployment{}, store.PdDeploymentRequest{}, domain.Conflict(fmt.Sprintf("%s has no ACTIVE deployment to %s: its newest is %s", applicationID, verb, deps[0].Status))
	}
	reqRow, err := q.FindDeploymentRequestByDeploymentID(ctx, &active.ID)
	if errors.Is(err, pgx.ErrNoRows) && active.Version != nil {
		reqRow, err = q.FindNewestDeploymentRequestForAppVersion(ctx, store.FindNewestDeploymentRequestForAppVersionParams{
			ApplicationName: appName, Version: *active.Version,
		})
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return store.PdEnvironment{}, store.PdDeployment{}, store.PdDeploymentRequest{}, domain.Conflict(fmt.Sprintf("no release request is on record for %s@%s, so there is nothing to redeploy", appName, deref(active.Version)))
	}
	if err != nil {
		return store.PdEnvironment{}, store.PdDeployment{}, store.PdDeploymentRequest{}, err
	}
	if reqRow.RepoID == nil || *reqRow.RepoID == "" || active.Version == nil || *active.Version == "" {
		return store.PdEnvironment{}, store.PdDeployment{}, store.PdDeploymentRequest{}, domain.Conflict(fmt.Sprintf("%s's live deployment names no released version of a repository", appName))
	}
	return tier, *active, reqRow, nil
}

// redeployJob is one redeploy or rollback on the worker.
type redeployJob struct {
	depID, appName, version string
	tier                    store.PdEnvironment
	reqRow                  store.PdDeploymentRequest
	causationID             *string
	replaces                string // the deployment that was ACTIVE when it was asked for
	commit                  string // the commit to deploy where the row has it, or "" for that of the tag

	firstAt, triedAt time.Time // set once its row is held QUEUED for an unreadable spec
	replacesUnknown  bool      // lastActive could not be read when held; resolve in RetryRedeploys
	needsQueue       bool      // row could not be set back to QUEUED when held; write in RetryRedeploys
	waitDetail       string    // detail to write with QUEUED when needsQueue is true
	nodes            bool      // it waits for nodes-control
	nodesReady       bool      // CheckNodes found that it can go on
	cutoverStorage   bool      // explicit operator cutover from legacy Docker volumes to /srv directories
}

func (e *Engine) redeployOne(ctx context.Context, job redeployJob) {
	parsed := spec.Defaults()
	commitSha := ""
	unreadable, retryable := "", false
	var stored *begun
	if !job.firstAt.IsZero() { // its row is there
		stored = e.storedSpec(ctx, job.depID)
	}
	if stored != nil {
		parsed, commitSha = stored.spec, stored.commitSha
	} else if e.GitHost != nil {
		rev := cmp.Or(job.commit, tagRef(job.version))
		repo, variant := repositoryOfRequest(job.reqRow), deref(job.reqRow.Variant)
		s, sha, found, err := e.releasedSpecAt(ctx, job.reqRow, job.version, rev)
		if err == nil && !found && job.reqRow.OwedID != nil && variant == "" {
			sha, err = e.GitHost.Commit(ctx, repo, rev)
		}
		if err == nil && !s.Declared && variant == "" {
			unreadable, err = e.missesDefinition(ctx, repo, job.appName, job.depID)
		}
		switch {
		case err != nil:
			unreadable, retryable = err.Error(), mayAnswerLater(err)
		case unreadable != "":
		case found:
			parsed, commitSha = s, sha
		case sha == "":
			unreadable = "the release has no " + specPathOf(variant)
		default:
			commitSha = sha
		}
	}
	q := store.New(e.Pool)
	now := time.Now().UTC()
	port := int32(parsed.UpstreamPort)
	if port <= 0 {
		port = domain.DefaultUpstreamPort
	}
	held := !job.firstAt.IsZero()
	err := domain.InTx(ctx, e.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		var err error
		if held {
			err = q.SetDeploymentSpec(ctx, store.SetDeploymentSpecParams{
				ID: job.depID, CommitSha: strPtrOrNil(commitSha), Routes: strPtrOrNil(strings.Join(parsed.Routes, ",")),
				UpstreamPort: &port, BrowserHost: strPtrOrNil(browserHostOf(job.appName, parsed)), ApiDocs: strPtrOrNil(parsed.ApiDocs),
				RollbackFloor: strPtrOrNil(parsed.RollbackFloor), RollbackFloorReason: strPtrOrNil(parsed.RollbackFloorReason),
			})
		} else {
			_, err = q.InsertDeployment(ctx, store.InsertDeploymentParams{
				ID: job.depID, ApplicationName: job.appName, EnvironmentID: &job.tier.ID,
				CommitSha: strPtrOrNil(commitSha), Status: "QUEUED", CreatedAt: now,
				CausationID: job.causationID, Routes: strPtrOrNil(strings.Join(parsed.Routes, ",")),
				UpstreamPort: &port, BrowserHost: strPtrOrNil(browserHostOf(job.appName, parsed)),
				ApiDocs: strPtrOrNil(parsed.ApiDocs), Version: &job.version,
				RollbackFloor: strPtrOrNil(parsed.RollbackFloor), RollbackFloorReason: strPtrOrNil(parsed.RollbackFloorReason),
			})
		}
		if err != nil || unreadable != "" || stored != nil {
			return err
		}
		return storeSpec(ctx, q, job.depID, parsed, commitSha)
	})
	e.dropOldSpecs(ctx)
	if err != nil {
		e.log().Error("failed recording a redeploy", "application", job.appName, "error", err)
		if held && !stopping(ctx) {
			e.holdRedeploy(job) // its row is there, so it is tried again rather than left QUEUED
		}
		return
	}
	// A git host that does not answer is asked again on the observation's cadence, off the worker.
	if retryable && (!held || time.Since(job.firstAt) < RedeployRetryDeadline) {
		if !held {
			job.firstAt = now
		}
		detail := "[waiting: the deployments.yml of " + job.appName + "@" + job.version + " could not be read yet: " + unreadable + "]"
		_ = q.UpdateDeploymentDetailOnly(ctx, store.UpdateDeploymentDetailOnlyParams{ID: job.depID, Detail: &detail})
		e.holdRedeploy(job)
		return
	}
	// The defaults in place of a file that could not be read would take the live service's TLS,
	// routes, volumes and resources away.
	if unreadable != "" {
		e.refuseRedeploy(ctx, job.depID, job.appName, job.tier, job.version, deref(job.reqRow.Variant), job.causationID,
			"[not redeployed: the deployments.yml of "+job.appName+"@"+job.version+" could not be read: "+unreadable+"; nothing was changed]")
		return
	}
	req := job.reqRow
	e.recordEndpoints(ctx, peers.RepositoryRef{RepoID: deref(req.RepoID), ProjectID: deref(req.ProjectID), RepoName: deref(req.RepoName)}, job.appName, job.version, commitSha, deref(req.Variant), parsed)
	execCtx := ctx
	if job.cutoverStorage {
		execCtx = withCutoverStorage(ctx)
	}
	if !e.executeDeployment(execCtx, job.depID, job.appName, job.tier, deref(job.reqRow.ProjectID), deref(job.reqRow.RepoID), parsed, job.version, commitSha, deref(job.reqRow.Variant)) && !stopping(ctx) {
		if job.firstAt.IsZero() {
			job.firstAt = now
		}
		e.holdRedeploy(job)
	}
}

func (e *Engine) holdRedeploy(job redeployJob) {
	job.triedAt = time.Now()
	e.retryMu.Lock()
	e.heldRedeploys[job.depID] = job
	e.retryMu.Unlock()
}

func (e *Engine) dropHeldRedeploy(depID string) {
	e.retryMu.Lock()
	delete(e.heldRedeploys, depID)
	e.retryMu.Unlock()
}

type pendingSettlement struct {
	environmentID string
	app           string
	seq           uint64
	run           func(context.Context) bool
}

func (e *Engine) deferSettlement(depID, environmentID, app string, fn func(context.Context) bool) {
	e.retryMu.Lock()
	e.pendingSettlementSeq++
	e.pendingSettlements[depID] = pendingSettlement{
		environmentID: environmentID,
		app:           app,
		seq:           e.pendingSettlementSeq,
		run:           fn,
	}
	e.retryMu.Unlock()
}

func (e *Engine) hasPendingSettlements() bool {
	e.retryMu.Lock()
	n := len(e.pendingSettlements)
	e.retryMu.Unlock()
	return n > 0
}

func (e *Engine) flushSettlements(ctx context.Context) {
	e.flushSettlementsWhere(ctx, func(pendingSettlement) bool { return true })
}

func (e *Engine) flushSettlementsWhere(ctx context.Context, match func(pendingSettlement) bool) {
	type queued struct {
		id string
		p  pendingSettlement
	}
	e.retryMu.Lock()
	if len(e.pendingSettlements) == 0 {
		e.retryMu.Unlock()
		return
	}
	if stopping(ctx) {
		clear(e.pendingSettlements)
		e.retryMu.Unlock()
		return
	}
	snapshot := make([]queued, 0, len(e.pendingSettlements))
	for id, p := range e.pendingSettlements {
		snapshot = append(snapshot, queued{id: id, p: p})
	}
	e.retryMu.Unlock()
	var ids []queued
	for _, item := range snapshot {
		if match(item.p) {
			ids = append(ids, item)
		}
	}
	if len(ids) == 0 {
		return
	}
	slices.SortFunc(ids, func(a, b queued) int { return cmp.Compare(a.p.seq, b.p.seq) })
	for _, item := range ids {
		if stopping(ctx) {
			e.retryMu.Lock()
			clear(e.pendingSettlements)
			e.retryMu.Unlock()
			return
		}
		e.retryMu.Lock()
		p, ok := e.pendingSettlements[item.id]
		if !ok {
			e.retryMu.Unlock()
			continue
		}
		delete(e.pendingSettlements, item.id)
		e.retryMu.Unlock()
		if p.run == nil {
			continue
		}
		if !p.run(ctx) && !stopping(ctx) {
			e.retryMu.Lock()
			if _, exists := e.pendingSettlements[item.id]; !exists {
				e.pendingSettlements[item.id] = p
			}
			e.retryMu.Unlock()
		}
	}
}

// newerSettledForPlace reports a later deployment of the same place that has already taken over
// (live, stopped, retired, or gone), so an older STARTING row must not cut over on top of it.
func newerSettledForPlace(ctx context.Context, q *store.Queries, cur store.PdDeployment) (*store.PdDeployment, error) {
	deps, err := q.ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{
		ApplicationName: cur.ApplicationName, EnvironmentID: cur.EnvironmentID,
	})
	if err != nil {
		return nil, err
	}
	for i := range deps {
		d := &deps[i]
		if d.ID == cur.ID || d.Seq == nil || cur.Seq == nil || *d.Seq <= *cur.Seq {
			continue
		}
		switch d.Status {
		case "ACTIVE", "SCALED_TO_ZERO", "DECOMMISSIONED", "GONE":
			return d, nil
		}
	}
	return nil, nil
}

// newerStartingForPlace reports whether a later deployment of the same place is under way.
func newerStartingForPlace(ctx context.Context, q *store.Queries, cur store.PdDeployment) (bool, error) {
	deps, err := q.ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{
		ApplicationName: cur.ApplicationName, EnvironmentID: cur.EnvironmentID,
	})
	return slices.ContainsFunc(deps, func(d store.PdDeployment) bool {
		return d.Status == "STARTING" && d.Seq != nil && cur.Seq != nil && *d.Seq > *cur.Seq
	}), err
}

func supersededByDetail(newer store.PdDeployment) string {
	if newer.Status == "ACTIVE" {
		return "[superseded: the later deployment " + newer.ID + " (" + tagOfRow(newer) + ") is live]"
	}
	return "[superseded: the later deployment " + newer.ID + " (" + tagOfRow(newer) + ") is " + newer.Status + "]"
}

func (e *Engine) supersedeIfInFlight(ctx context.Context, depID, detail string, at time.Time) bool {
	wctx, done := outlivingStop(ctx)
	defer done()
	err := domain.InTx(wctx, e.Pool, func(tx pgx.Tx) error {
		tq := store.New(tx)
		cur, err := tq.GetDeploymentByID(wctx, depID)
		if errors.Is(err, pgx.ErrNoRows) {
			return tq.DropRenameSwap(wctx, depID)
		}
		if err != nil {
			return err
		}
		if err := tq.DropRenameSwap(wctx, depID); err != nil || !inFlight(cur) {
			return err
		}
		return tq.UpdateDeploymentStatus(wctx, store.UpdateDeploymentStatusParams{
			ID: depID, Status: "SUPERSEDED", Detail: &detail, FinishedAt: &at,
		})
	})
	if err != nil {
		e.log().Error("could not record a superseded deployment", "deployment", depID, "error", err)
		return false
	}
	return true
}

func (e *Engine) trySupersede(ctx context.Context, depID, detail string) bool {
	return e.supersedeIfInFlight(ctx, depID, detail, time.Now().UTC())
}

// RetryRedeploys tries the held redeploys again, the one tried longest ago first, within the tick's
// budget. One whose place has moved on since is dropped: it would put an older version back, or
// start what a person stopped.
func (e *Engine) RetryRedeploys(ctx context.Context) {
	e.flushSettlements(ctx)
	e.sweepSwaps(ctx)
	e.settleVerdicts(ctx)

	e.retryMu.Lock()
	jobs := slices.Collect(maps.Values(e.heldRedeploys))
	e.retryMu.Unlock()
	slices.SortFunc(jobs, func(a, b redeployJob) int { return a.triedAt.Compare(b.triedAt) })

	started := time.Now()
	q := store.New(e.Pool)
	for _, job := range jobs {
		if ctx.Err() != nil || time.Since(started) > redeployRetryBudget {
			return
		}
		if job.nodes && !job.nodesReady && !job.needsQueue {
			continue // CheckNodes asks beside the worker
		}
		// A newer version that is still being watched has replaced nothing yet: its verdict comes first.
		e.settlePlace(ctx, job.tier.ID, job.appName)
		if job.needsQueue || job.reqRow.ID == "" || job.replacesUnknown {
			cur, err := q.GetDeploymentByID(ctx, job.depID)
			if errors.Is(err, pgx.ErrNoRows) {
				e.dropHeldRedeploy(job.depID)
				continue
			}
			if err != nil {
				continue
			}
			if cur.Status != "QUEUED" && cur.Status != "STARTING" {
				e.dropHeldRedeploy(job.depID)
				continue
			}
			if job.needsQueue {
				if err := q.UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{
					ID: job.depID, Status: "QUEUED", Detail: strPtrOrNil(job.waitDetail),
				}); err != nil {
					continue
				}
				job.needsQueue = false
				job.waitDetail = ""
				e.holdRedeploy(job)
			}
			if job.reqRow.ID == "" {
				req, err := e.requestOfRow(ctx, cur)
				if errors.Is(err, pgx.ErrNoRows) {
					if m, err := e.openMove(ctx); err != nil || m != nil && m.EnvironmentID == job.tier.ID {
						continue // it may wait for that one (waitsForMove)
					}
					e.dropHeldRedeploy(job.depID)
					e.refuseRedeploy(ctx, job.depID, job.appName, job.tier, job.version, "", job.causationID,
						"[not redeployed: no release request is on record for "+job.appName+"@"+job.version+"; nothing was changed]")
					continue
				}
				if err != nil {
					continue
				}
				job.reqRow = req
				if job.commit == "" && deref(req.DeploymentID) == job.depID {
					job.commit = deref(req.CommitSha)
				}
				e.holdRedeploy(job)
			}
			if job.replacesUnknown {
				deps, err := q.ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{
					ApplicationName: job.appName, EnvironmentID: &job.tier.ID,
				})
				if err != nil {
					continue
				}
				var newerActive, prior *store.PdDeployment
				for i := range deps {
					d := &deps[i]
					if d.ID == job.depID {
						continue
					}
					if d.Status == "ACTIVE" && d.Seq != nil && cur.Seq != nil && *d.Seq > *cur.Seq {
						newerActive = d
						break
					}
					if prior == nil {
						switch d.Status {
						case "ACTIVE", "SCALED_TO_ZERO", "DECOMMISSIONED", "GONE":
							prior = d
						}
					}
				}
				if newerActive != nil {
					if e.trySupersede(ctx, job.depID, "[superseded: the later deployment "+newerActive.ID+" ("+tagOfRow(*newerActive)+") is live]") {
						e.dropHeldRedeploy(job.depID)
					}
					continue
				}
				if prior != nil {
					if prior.Status == "GONE" && deref(job.reqRow.DeploymentID) == job.depID {
						job.replaces = ""
					} else {
						job.replaces = prior.ID
					}
				}
				job.replacesUnknown = false
				e.holdRedeploy(job)
			}
		}
		if deref(job.reqRow.DeploymentID) == job.depID {
			var err error
			if job.replaces, err = e.nowReplaces(ctx, job); err != nil {
				continue
			}
		}
		// One resumed after a restart may have been the first of its place, and replaces nothing.
		replaced := store.PdDeployment{Status: "ACTIVE"}
		if job.replaces != "" {
			var err error
			if replaced, err = q.GetDeploymentByID(ctx, job.replaces); err != nil {
				continue
			}
		} else if newer, err := e.lastActive(ctx, job.appName, job.tier.ID, job.depID); err != nil {
			continue
		} else if newer != nil {
			// Something was deployed while the first deployment of the place waited.
			if e.trySupersede(ctx, job.depID, "[superseded: the later deployment "+newer.ID+" ("+tagOfRow(*newer)+") is live]") {
				e.dropHeldRedeploy(job.depID)
			}
			continue
		}
		if replaced.Status != "ACTIVE" {
			detail := "[not redeployed: deployment " + replaced.ID + ", which it was to replace, is " + replaced.Status + " by now; nothing was changed]"
			if swap, err := e.swapOf(ctx, job.depID); err != nil {
				continue
			} else if swap != nil { // nothing serves, so it does not just end
				e.dropHeldRedeploy(job.depID)
				e.refuseRedeploy(ctx, job.depID, job.appName, job.tier, job.version, deref(job.reqRow.Variant), job.causationID, detail)
				continue
			}
			if e.trySupersede(ctx, job.depID, detail) {
				e.dropHeldRedeploy(job.depID)
			}
			continue
		}
		e.dropHeldRedeploy(job.depID)
		e.redeployOne(ctx, job)
	}
}

// nowReplaces is what the deployment of a release replaces by now. An older version may have waited beside
// it and gone live first, or the live one may be gone, which stops no release. Otherwise it is what it was.
func (e *Engine) nowReplaces(ctx context.Context, job redeployJob) (string, error) {
	q := store.New(e.Pool)
	row, err := q.GetDeploymentByID(ctx, job.depID)
	if err != nil {
		return "", err
	}
	live, err := e.lastActive(ctx, job.appName, job.tier.ID, job.depID)
	if err != nil {
		return "", err
	}
	if live != nil {
		if live.Seq != nil && row.Seq != nil && *live.Seq < *row.Seq {
			return live.ID, nil
		}
		return job.replaces, nil
	}
	if job.replaces != "" {
		if was, err := q.GetDeploymentByID(ctx, job.replaces); err != nil || was.Status == "GONE" {
			return "", err
		}
	}
	return job.replaces, nil
}

func (e *Engine) refuseRedeploy(ctx context.Context, depID, appName string, tier store.PdEnvironment, version, variant string, causationID *string, detail string) {
	e.log().Warn("refusing a redeploy", "application", appName, "version", version, "detail", detail)
	e.recordFailure(ctx, failedDeployment{
		row:      store.PdDeployment{ID: depID, ApplicationName: appName, EnvironmentID: &tier.ID, Version: &version, CausationID: causationID},
		tierName: tier.Name, variant: variant, status: "FAILED", detail: detail, event: detail,
	})
}

// QueueRedeployLive queues a live redeploy of (app, envName) for rollout hooks (certs, egress, public-name).
func (e *Engine) QueueRedeployLive(ctx context.Context, appName, envName, why string) error {
	env, err := store.New(e.Pool).GetEnvironmentByName(ctx, envName)
	if err != nil {
		return err
	}
	if _, err := e.Redeploy(ctx, domain.ApplicationKeyOf(&env.ID, appName)); err != nil {
		return err // not logged here: a caller may ask again every few seconds
	}
	e.log().Info("queuing rollout redeploy", "application", appName, "environment", envName, "why", why)
	return nil
}

func replaceLeadingStamp(existing, newStamp string) string {
	if existing == "" {
		return newStamp
	}
	firstLine, rest, hasNL := strings.Cut(existing, "\n")
	for _, pref := range stampPrefixes {
		if strings.HasPrefix(firstLine, pref) {
			if hasNL && rest != "" {
				return newStamp + "\n" + rest
			}
			return newStamp
		}
	}
	return newStamp + "\n" + existing
}

// releasePublishOwners removes any pd_publish_owner entries held by appName in envID.
func (e *Engine) releasePublishOwners(ctx context.Context, envID, appName string) error {
	if e.Pool == nil {
		return nil
	}
	rows, err := store.New(e.Pool).ListPublishOwnersByEnvironment(ctx, envID)
	if err != nil {
		return err
	}
	for _, r := range rows {
		if r.ApplicationName == appName {
			if err := store.New(e.Pool).DeletePublishOwnerByID(ctx, r.ID); err != nil {
				return err
			}
		}
	}
	return nil
}
