package deploy

// qits-5006: what a deployment hands the public ingress, and the services it serves.

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/certs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicingress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

// checkPublicIngress refuses an ingress that is not the one there may be. Every path to a deployment
// asks it, by the release's own request, whatever was checked when the release came in.
func (e *Engine) checkPublicIngress(ctx context.Context, row store.PdDeployment, tier store.PdEnvironment, project domain.Project, s spec.Spec) error {
	if !s.PublicIngress {
		return nil
	}
	req, err := e.requestOfRow(ctx, row)
	if err != nil {
		return err
	}
	repository := ""
	if name := deref(req.RepoName); name != "" {
		repository = project.Slug + "/" + name
	}
	if err := spec.CheckPublicIngress(s, row.ApplicationName, repository, row.ApplicationName+"@"+deref(row.Version)); err != nil {
		return err
	}
	switch {
	case !tier.Designated:
		return errors.New("the public ingress runs in the platform's environment alone, and " + tier.Name + " is another one")
	case e.PublicIngress == nil || e.Certs == nil:
		return errors.New("this deployer cannot hand out the table and the certificate of the public ingress")
	}
	return nil
}

// requestOfRow is the request of the release a deployment is of. A redeploy or a rollback has none
// of its own.
func (e *Engine) requestOfRow(ctx context.Context, row store.PdDeployment) (store.PdDeploymentRequest, error) {
	q := store.New(e.Pool)
	req, err := q.FindDeploymentRequestByDeploymentID(ctx, &row.ID)
	if errors.Is(err, pgx.ErrNoRows) {
		req, err = q.FindNewestDeploymentRequestForAppVersion(ctx, store.FindNewestDeploymentRequestForAppVersionParams{
			ApplicationName: row.ApplicationName, Version: deref(row.Version),
		})
	}
	return req, err
}

// handPublicEndpoints completes svc with the table, for the ingress, and with the place where its
// https endpoints are registered, for a service that has one, refused or not: opening it again then
// needs no other deployment than the ingress's. After an error neither is known, and svc must not be
// deployed.
func (e *Engine) handPublicEndpoints(ctx context.Context, svc *swarm.ServiceSpec, tier store.PdEnvironment, project domain.Project, s spec.Spec, version string) error {
	if !tier.Designated || e.PublicIngress == nil || e.Endpoints == nil {
		return nil
	}
	if s.PublicIngress {
		table, err := e.PublicIngress.Table(ctx)
		if err != nil {
			return err
		}
		if err := table.Check(); err != nil {
			return err
		}
		svc.PublicEndpointTableJSON, svc.PublicEndpointDigest = table.Encode()
	}
	has, err := e.Endpoints.HasPath(ctx, tier.ID, svc.ApplicationName, version)
	if err != nil {
		return err
	}
	if has {
		svc.PublicEndpointHost = publicingress.Host(project.Slug, e.PlatformDomain)
	}
	return nil
}

// nameStillServed is why row may not be deployed yet: a running ingress still admits its application,
// by its name alone, to the paths that an application of another repository had under that name. The
// name is free once that one is decommissioned, which the ingress learns with its next table. When
// the ingress cannot be read, it may serve the name. A name that only one repository has ever had is
// not asked for, so an ingress that is out of order holds nothing else up.
func (e *Engine) nameStillServed(ctx context.Context, row store.PdDeployment, tier store.PdEnvironment) error {
	if e.PublicIngress == nil {
		return nil
	}
	had, err := store.New(e.Pool).ListRepositoriesDeployedAs(ctx, store.ListRepositoriesDeployedAsParams{
		ApplicationName: row.ApplicationName, EnvironmentID: &tier.ID, But: row.ID,
	})
	if err != nil {
		return err
	}
	if len(had) == 0 {
		return nil
	}
	own, err := e.requestOfRow(ctx, row)
	if err != nil {
		return err
	}
	ref := peers.RepositoryRef{RepoID: deref(own.RepoID), ProjectID: deref(own.ProjectID), RepoName: deref(own.RepoName)}
	foreign := map[string]bool{} // by project: whether its last release of this name was another repository's
	for _, r := range had {
		other := peers.RepositoryRef{RepoID: deref(r.RepoID), ProjectID: deref(r.ProjectID), RepoName: deref(r.RepoName)}
		project := e.projectSlug(ctx, other.ProjectID)
		if _, known := foreign[project]; !known {
			sameID := ref.RepoID != "" && ref.RepoID == other.RepoID
			foreign[project] = !sameID && (e.reposDiffer(ctx, other, ref) || project != e.projectSlug(ctx, ref.ProjectID))
		}
	}
	if !slices.Contains(slices.Collect(maps.Values(foreign)), true) {
		return nil
	}
	handed, err := e.PublicIngress.Handed(ctx)
	if err != nil {
		return fmt.Errorf("whether the public ingress still serves the earlier application %s of another repository is not known: %w", row.ApplicationName, err)
	}
	for _, h := range handed {
		if h.Application == row.ApplicationName && h.Environment == tier.Name && foreign[h.Project] {
			return fmt.Errorf("the public ingress still serves the application %s of the project %s, which another repository released, and would take this one for it", row.ApplicationName, h.Project)
		}
	}
	return nil
}

// settleEndpoints brings the endpoints up to date with what is deployed and answered, and the public
// ingress with them, without waiting for the next observation.
func (e *Engine) settleEndpoints(ctx context.Context) {
	if e.Endpoints != nil {
		e.Endpoints.Reconcile(ctx)
	}
	if e.PublicIngress != nil {
		e.PublicIngress.CheckRollout(ctx)
	}
}

// SettleAnswer goes on with a person's answer to an endpoint.
func (e *Engine) SettleAnswer(ctx context.Context) {
	e.CloseRefusedPorts(ctx)
	e.settleEndpoints(ctx)
}

// waitForCertificate leaves the ingress's deployment QUEUED when qits-certificates may give it its
// certificate soon: it learns of a new project a little later than the ingress is released, and it
// may not be able to answer now. False once the refusal is final.
func (e *Engine) waitForCertificate(ctx context.Context, row store.PdDeployment, tier store.PdEnvironment, why error) bool {
	return certs.MayComeLater(why) && e.waitLater(ctx, row, tier, "[waiting for the certificate of the public ingress; it is asked for again: "+why.Error()+"]")
}

// waitLater leaves a deployment that has changed nothing QUEUED, and RetryRedeploys goes on with it.
// False once it has waited too long.
func (e *Engine) waitLater(ctx context.Context, row store.PdDeployment, tier store.PdEnvironment, detail string) bool {
	if time.Since(row.CreatedAt) > RedeployRetryDeadline || stopping(ctx) {
		return false
	}
	req, err := e.requestOfRow(ctx, row)
	if err != nil {
		return false
	}
	live, err := e.lastActive(ctx, row.ApplicationName, tier.ID, row.ID)
	if err != nil {
		return false
	}
	if err := store.New(e.Pool).UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{ID: row.ID, Status: "QUEUED", Detail: &detail}); err != nil {
		return false
	}
	job := redeployJob{
		depID: row.ID, appName: row.ApplicationName, version: deref(row.Version), tier: tier, reqRow: req,
		causationID: row.CausationID, firstAt: row.CreatedAt,
	}
	if live != nil {
		job.replaces = live.ID
	}
	e.log().Warn("a deployment waits", "application", job.appName, "version", job.version, "deployment", row.ID, "why", detail)
	e.holdRedeploy(job)
	return true
}
