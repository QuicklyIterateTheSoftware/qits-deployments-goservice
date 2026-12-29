package deploy

// A retired application is not started again by a release that the platform opened by itself
// (qits-5137, qits-5142). Its repository stays, so qits-maintenance goes on releasing it: for a new
// version of a library, or a memory limit. Such a release is recorded where it would have been
// deployed, as DECOMMISSIONED with the reason, and is announced as DeploymentSkipped, which is what
// lets the release request finish.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

const skippedRelease = "[not deployed: this application is retired, and the platform opened this release by itself; nobody asked for it. A release that somebody asks for deploys the application again]"

// neverRan reports whether a DECOMMISSIONED row is of a deployment that never had a service: a
// release that was skipped, refused or waiting. It served nothing, so it is nothing to go back to.
func neverRan(d store.PdDeployment) bool {
	return d.Status == "DECOMMISSIONED" && strings.TrimSpace(deref(d.ContainerName)) == ""
}

// isRetired reports whether what was deployed last in a place was retired. A deployment that failed
// before it had a service does not count, so it does not end a retirement. A place without any
// deployment is a new application.
func (e *Engine) isRetired(ctx context.Context, appName, envID string) (bool, error) {
	rows, err := store.New(e.Pool).ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{
		ApplicationName: appName, EnvironmentID: &envID,
	})
	if err != nil {
		return false, err
	}
	for _, r := range rows {
		switch {
		case r.Status == "DECOMMISSIONED":
			return true, nil
		case r.Status == "ACTIVE", r.Status == "SCALED_TO_ZERO", r.Status == "GONE", strings.TrimSpace(deref(r.ContainerName)) != "":
			return false, nil
		}
	}
	return false, nil
}

// skipRetired records an application of a release as skipped in each tier where it is retired, if
// nobody asked for the release. It returns the tiers that are left, or why that is not known now: then
// the release waits. What can never be known is held for a person instead.
func (e *Engine) skipRetired(ctx context.Context, in ReleaseInput, appName, variant string, s spec.Spec, commitSha string, tiers []store.PdEnvironment) (left []store.PdEnvironment, unknown string) {
	if in.DeployHold {
		return tiers, "" // a person approves it before anything is deployed
	}
	for _, tier := range tiers {
		p := place{variant, tier.ID}
		if in.state.isDone(p) {
			left = append(left, tier)
			continue
		}
		retired, err := e.isRetired(ctx, appName, tier.ID)
		if err != nil {
			return nil, "whether it is retired could not be read: " + err.Error()
		}
		if !retired {
			left = append(left, tier)
			continue
		}
		automatic, err := e.isAutomatic(ctx, in)
		var never *unknowable
		switch {
		case errors.As(err, &never):
			in.state.holdFor(p, "held for manual deployment: the application is retired, and "+never.why+", so it is not known whether somebody asked for this release")
			left = append(left, tier)
		case err != nil:
			return nil, appName + " is retired, and whether somebody asked for this release could not be read: " + err.Error()
		case !automatic:
			left = append(left, tier)
		default:
			if err := e.recordSkipped(ctx, in, appName, tier, s, commitSha, variant); err != nil {
				return nil, requestNotStored
			}
		}
	}
	return left, ""
}

// unknowable is that no later answer will say whether somebody asked for a release.
type unknowable struct{ why string }

func (u *unknowable) Error() string { return u.why }

// isAutomatic reports whether the platform opened a release by itself and nobody asked for it. One
// announced by hand without a release request was asked for by that.
func (e *Engine) isAutomatic(ctx context.Context, in ReleaseInput) (bool, error) {
	id := strings.TrimSpace(deref(in.ReleaseRequestQualifiedID))
	switch {
	case id == "" && in.Door == DoorManual:
		return false, nil
	case id == "":
		return false, &unknowable{"the release names no release request"}
	case e.Release == nil:
		return false, errors.New("this deployer has no qits-release client")
	}
	automatic, found, err := e.Release.Automatic(ctx, in.Repo.RepoID, id)
	if err == nil && !found {
		return false, &unknowable{"qits-release does not know the release request " + id}
	}
	return automatic, err
}

// recordSkipped stores a deployment that did not happen, with its request, and announces it.
func (e *Engine) recordSkipped(ctx context.Context, in ReleaseInput, appName string, tier store.PdEnvironment, s spec.Spec, commitSha, variant string) error {
	ctx, done := outlivingStop(ctx)
	defer done()
	now := time.Now().UTC()
	project := strPtrOrNil(e.ProjectDirectory.StoredForm(ctx, in.Repo.ProjectID))
	reason := skippedRelease
	var declared *string
	if variant == "" {
		declared = strPtrOrNil(strings.Join(s.Variants, ","))
	}
	p := place{variant, tier.ID}
	o := in.state.opened(p)
	waiting, err := e.waitingRows(ctx, in)
	if err != nil {
		return err
	}
	verdict := newVerdict(o.deploymentID, in.CausationID, now, domain.DeploymentSkippedEvent{
		ApplicationName: appName, CommitSha: strPtrOrNil(commitSha), DeploymentID: o.deploymentID,
		Detail:        "the application " + appName + " is retired, and nobody asked for this release",
		EnvironmentID: &tier.ID, EnvironmentName: &tier.Name, FinishedAt: now,
		ProjectID: strPtrOrNil(in.Repo.ProjectID), RunID: in.RunID, Variant: strPtrOrNil(variant), Version: in.Version,
	})
	if err := domain.InTx(ctx, e.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		if o.tried {
			if _, err := q.GetDeploymentRequestByID(ctx, o.requestID); !errors.Is(err, pgx.ErrNoRows) {
				return err // stored by an earlier try, or not known
			}
		}
		o.tried = true
		if _, err := q.InsertDeployment(ctx, store.InsertDeploymentParams{
			ID: o.deploymentID, ApplicationName: appName, EnvironmentID: &tier.ID, CommitSha: strPtrOrNil(commitSha),
			RunID: in.RunID, Status: "DECOMMISSIONED", Detail: &reason, CreatedAt: now, FinishedAt: &now,
			CausationID: in.CausationID, OwedID: in.askID(), Version: &in.Version,
		}); err != nil {
			return err
		}
		// The row that said that this release waits for its file.
		if id := rowsByEnvironment(waiting, appName)[tier.ID]; id != "" {
			if err := q.UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{
				ID: id, Status: "DECOMMISSIONED", Detail: &reason, FinishedAt: &now,
			}); err != nil {
				return err
			}
		}
		// Like a refused request it names no deployment: its readers then show the reason, and not
		// that a newer deployment replaced it.
		if _, err := q.InsertDeploymentRequest(ctx, store.InsertDeploymentRequestParams{
			ID: o.requestID, CausationID: in.CausationID, OwedID: in.askID(), ApplicationName: appName, Version: in.Version,
			EnvironmentID: &tier.ID, PackageName: in.PackageName, RepoID: strPtrOrNil(in.Repo.RepoID),
			ProjectID: project, QualityGate: "UNMET", GateDetail: &reason, CreatedAt: now, GateSettledAt: &now,
			Priority: in.Priority, Variant: strPtrOrNil(variant), DeclaredVariants: declared,
			ReleaseRequestQualifiedID: in.ReleaseRequestQualifiedID, RepoName: strPtrOrNil(in.Repo.RepoName),
		}); err != nil {
			return err
		}
		return verdict.record(ctx, q)
	}); err != nil {
		e.unstored(in, appName, err)
		return err
	}
	in.state.finished(p)
	e.log().Info(fmt.Sprintf("%s@%s is not deployed in %s", appName, in.Version, tier.Name), "why", reason)
	e.settleVerdicts(ctx)
	return nil
}
