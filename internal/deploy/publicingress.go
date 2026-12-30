package deploy

// qits-5006: the deployment of the public ingress, and what the services it serves are handed.

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/certs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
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
	case e.Certs == nil:
		return errors.New("this deployer cannot hand out the certificate of the public ingress")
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

// handPublicEndpoints completes svc with the place where its https endpoints are registered, for a
// service that has one, refused or not: it is told also while another service has the path. After an
// error it is not known, and svc must not be deployed.
func (e *Engine) handPublicEndpoints(ctx context.Context, svc *swarm.ServiceSpec, tier store.PdEnvironment, project domain.Project, version string) error {
	if !tier.Designated || e.PublicIngress == nil || e.Endpoints == nil {
		return nil
	}
	has, err := e.Endpoints.HasPath(ctx, tier.ID, svc.ApplicationName, version)
	if err != nil {
		return err
	}
	if has {
		svc.PublicEndpointHost = publicingress.Host(project.Slug, e.PlatformDomain)
		svc.PublicEndpointPort = e.publicEndpointPort(ctx, tier)
		if e.PlatformDomain != "" {
			svc.PublicSessionHost = publicingress.SessionHost(e.PlatformDomain)
		}
	}
	return nil
}

// publicEndpointPort is the port of the public hosts that a service is handed: 443 while the deployed
// release of the ingress publishes it, else 8443 (qits-5347). So it follows a rollback of the ingress.
// 8443 is open in both cases, so it is also the answer when the release cannot be read: no deployment
// fails for that.
func (e *Engine) publicEndpointPort(ctx context.Context, tier store.PdEnvironment) int {
	ingress, err := e.lastActive(ctx, spec.PublicIngressApplication, tier.ID, "")
	if err == nil && ingress == nil {
		return spec.PublicIngressPort
	}
	has := false
	if err == nil {
		has, err = e.Endpoints.Publishes(ctx, ingress.ApplicationName, tagOfRow(*ingress), spec.PublicHTTPSPort)
	}
	if err != nil {
		e.log().Warn("whether the public ingress publishes 443 is not known; the service is handed 8443, which is always open", "error", err)
	}
	if has {
		return spec.PublicHTTPSPort
	}
	return spec.PublicIngressPort
}

// settleEndpoints brings the endpoints up to date with what is deployed, and what the services state
// with them, without waiting for the next observation.
func (e *Engine) settleEndpoints(ctx context.Context) {
	if e.Endpoints != nil {
		e.Endpoints.Reconcile(ctx)
	}
	e.settleStatements(ctx)
}

// waitForCertificate leaves the ingress's deployment QUEUED when qits-certificates may give it its
// certificate soon: it learns of a new project a little later than the ingress is released, it may not
// be able to answer now, or it has only a temporary one while a trusted one runs (certs.KeepTrusted).
// False once the refusal is final.
func (e *Engine) waitForCertificate(ctx context.Context, row store.PdDeployment, tier store.PdEnvironment, why error) bool {
	return certs.MayComeLater(why) && e.waitLater(ctx, row, tier, waitingFor+"the certificate of the public ingress; it is asked for again: "+why.Error()+"]")
}

// waitForNeed is waitLater for a deployment that needs something that cannot be reached now, as after a
// restart of the host (qits-5570). False when why is a refusal, or once it has waited too long.
func (e *Engine) waitForNeed(ctx context.Context, row store.PdDeployment, tier store.PdEnvironment, why error) bool {
	return domain.IsNotReached(why) && e.waitLater(ctx, row, tier, waitingFor+"something it needs that cannot be reached; it is tried again: "+why.Error()+"]")
}

// waitingFor begins the detail of a row that waitLater left QUEUED.
const waitingFor = "[waiting for "

func waits(row store.PdDeployment) bool { return strings.HasPrefix(deref(row.Detail), waitingFor) }

// waitLater leaves a deployment that has changed nothing QUEUED, and RetryRedeploys goes on with it.
// False once it has waited too long: RedeployRetryDeadline since it was asked for, or since this process
// started. row is as it was before this try, and says whether the wait was logged.
func (e *Engine) waitLater(ctx context.Context, row store.PdDeployment, tier store.PdEnvironment, detail string) bool {
	if time.Since(e.waitsSince(row)) > RedeployRetryDeadline {
		return false
	}
	return e.waitHowever(ctx, row, tier, false, detail)
}

func (e *Engine) waitsSince(row store.PdDeployment) time.Time { return e.since(row.CreatedAt) }

// since is a time, or when this process started if that was later.
func (e *Engine) since(at time.Time) time.Time {
	if at.Before(e.started) {
		return e.started
	}
	return at
}

// waitHowever is waitLater without an end. unrequested is that a row waits too when its version has no request; whoever
// goes on with it refuses it then.
func (e *Engine) waitHowever(ctx context.Context, row store.PdDeployment, tier store.PdEnvironment, unrequested bool, detail string) bool {
	since := e.waitsSince(row)
	if stopping(ctx) {
		return false
	}
	req, err := e.requestOfRow(ctx, row)
	if errors.Is(err, pgx.ErrNoRows) && !unrequested {
		return false
	}
	reqMissing := err != nil
	live, err := e.lastActive(ctx, row.ApplicationName, tier.ID, row.ID)
	replacesUnknown := err != nil
	if stopping(ctx) {
		return false
	}
	var needsQueue bool
	var waitDetail string
	if err := store.New(e.Pool).UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{ID: row.ID, Status: "QUEUED", Detail: &detail}); err != nil {
		if stopping(ctx) {
			return false
		}
		e.log().Warn("could not store that a deployment waits; it is tried again", "application", row.ApplicationName, "version", deref(row.Version), "deployment", row.ID, "error", err)
		needsQueue = true
		waitDetail = detail
	}
	commit := deref(row.CommitSha)
	if !reqMissing && commit == "" && deref(req.DeploymentID) == row.ID {
		commit = deref(req.CommitSha)
	}
	job := redeployJob{
		depID: row.ID, appName: row.ApplicationName, version: deref(row.Version), commit: commit,
		tier: tier, reqRow: req, causationID: row.CausationID, firstAt: since,
		nodes:           strings.HasPrefix(detail, waitingForNodes),
		replacesUnknown: replacesUnknown, needsQueue: needsQueue, waitDetail: waitDetail,
	}
	if live != nil {
		job.replaces = live.ID
	}
	if !waits(row) {
		e.log().Warn("a deployment waits", "application", job.appName, "version", job.version, "deployment", row.ID, "why", detail)
	}
	e.holdRedeploy(job)
	return true
}

// waitForTables is waitHowever for a deployment that must not go on, since the tables did not answer.
func (e *Engine) waitForTables(ctx context.Context, row store.PdDeployment, tier store.PdEnvironment, why error) bool {
	return e.waitHowever(ctx, row, tier, true, waitingFor+"the tables of this service, which did not answer; it is tried again: "+firstLineOf(why.Error())+"]")
}
