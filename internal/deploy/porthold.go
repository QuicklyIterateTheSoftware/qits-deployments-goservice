package deploy

// qits-5003: swarm opens a published port together with its service, so a deployment that publishes a
// port no person has approved waits. A release waits as a held deployment request before it has a
// deployment. Everything else, a redeploy, a rollback or what a restart left, is stopped by
// executeDeployment before it changes anything, and gets a held request then.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// Decider is who answers a held request.
type Decider struct {
	Name string
	// Person: the caller has proved a person's own sign-in. Only a person ends a hold for a port.
	Person bool
}

func (d Decider) name() string {
	if strings.TrimSpace(d.Name) == "" {
		return "an operator"
	}
	return d.Name
}

// deployInTier deploys a release in one tier, or holds or refuses it, unless that was done before. It
// reports whether it is done.
func (e *Engine) deployInTier(ctx context.Context, in ReleaseInput, appName string, tier store.PdEnvironment, s spec.Spec, commitSha, variant string) bool {
	p := place{variant, tier.ID}
	if in.state.isDone(p) {
		return true
	}
	ports, err := e.undecidedPorts(ctx, in, appName, tier, s)
	if stopping(ctx) {
		return false // the owed release stays, and the next process asks again
	}
	refusal := portRefusal(ports)
	if err != nil {
		refusal = portsUnknown(err)
	}
	if refusal != "" {
		return e.refuseInTiers(ctx, in, appName, []store.PdEnvironment{tier}, s, commitSha, variant, refusal)
	}
	depID, queued, err := e.queueForTier(ctx, in, appName, tier, s, commitSha, variant, ports, "")
	if err != nil {
		return false
	}
	if queued {
		in.state.redeployed = in.state.redeployed || in.state.again
		if !e.executeDeployment(ctx, depID, appName, tier, in.Repo.ProjectID, in.Repo.RepoID, s, in.Version, commitSha, variant) {
			return false // its row stays QUEUED, and the next attempt goes on with it
		}
	}
	in.state.finished(p)
	return true
}

// undecidedPorts is which published ports of a release no person has approved. It is empty for a
// release that executeDeployment fails before it looks at the ports.
func (e *Engine) undecidedPorts(ctx context.Context, in ReleaseInput, appName string, tier store.PdEnvironment, s spec.Spec) ([]endpoints.Undecided, error) {
	if len(s.Publishes) == 0 || spec.CheckPublishes(s.Publishes) != nil {
		return nil, nil
	}
	project, err := e.projectOf(ctx, in.Repo.ProjectID, appName, tier.ID)
	if err != nil {
		return nil, nil
	}
	declared, err := e.declareEndpoints(ctx, endpoints.Deploying{
		EnvironmentID: tier.ID, Application: appName, Version: in.Version, Project: project.Slug,
		Predecessor: renamedPredecessorOf(appName, s), Publishes: s.Publishes,
	})
	return declared.Ports, err
}

// declareEndpoints fails only when the deployment publishes a port, since it may not go on then.
func (e *Engine) declareEndpoints(ctx context.Context, d endpoints.Deploying) (endpoints.Declared, error) {
	if e.Endpoints == nil {
		if len(d.Publishes) > 0 {
			return endpoints.Declared{}, errors.New("this deployer keeps no endpoints")
		}
		return endpoints.Declared{}, nil
	}
	declared, err := e.Endpoints.Declare(ctx, d)
	if err != nil && len(d.Publishes) == 0 {
		return endpoints.Declared{}, nil // logged; nothing is public because of it
	}
	return declared, err
}

func portsUnknown(err error) string {
	return "[not deployed: whether a person approved the ports it publishes could not be read: " + err.Error() + "; nothing was changed]"
}

// portRefusal is why a deployment is refused rather than held: a person has said no to a port.
func portRefusal(ports []endpoints.Undecided) string {
	for _, p := range ports {
		if p.Refused != "" {
			return "[not deployed: it publishes a port that a person refused: " + p.Refused +
				". Release it without the `publishes:` entry, or have a person approve the endpoint " + p.ID + " and deploy it again; nothing was changed]"
		}
	}
	return ""
}

// portsStillApproved asks again, right before a deployment opens its ports: a person may have refused
// one during the image pull. It answers why the deployment must not go on.
func (e *Engine) portsStillApproved(ctx context.Context, row store.PdDeployment, d endpoints.Deploying) string {
	if len(d.Publishes) == 0 {
		return ""
	}
	declared, err := e.declareEndpoints(ctx, d)
	why := portRefusal(declared.Ports)
	switch {
	case err != nil:
		why = portsUnknown(err)
	case why == "" && len(declared.Ports) > 0:
		why = e.holdForPorts(ctx, row, declared.Ports)
	}
	return strings.Replace(why, "; nothing was changed]", "; no service was changed]", 1)
}

func portHoldDetail(ports []endpoints.Undecided) string {
	targets := make([]string, len(ports))
	for i, p := range ports {
		targets[i] = p.Target
	}
	return "held until a person approves the published port " + strings.Join(targets, ", ")
}

func portIDs(ports []endpoints.Undecided) []string {
	out := make([]string, len(ports))
	for i, p := range ports {
		out[i] = p.ID
	}
	return out
}

// holdForPorts records that the deployment row, which has changed nothing yet, waits for its ports,
// and answers with what is wrong with the row. Its approval makes another deployment.
func (e *Engine) holdForPorts(ctx context.Context, row store.PdDeployment, ports []endpoints.Undecided) string {
	detail := portHoldDetail(ports)
	fail := func(err error) string {
		return "[not deployed: " + detail + ", and its request could not be recorded: " + err.Error() + "; nothing was changed]"
	}
	q := store.New(e.Pool)
	req, err := q.FindDeploymentRequestByDeploymentID(ctx, &row.ID)
	replaces := req.ReplacesDeploymentID
	if errors.Is(err, pgx.ErrNoRows) {
		// A redeploy or a rollback. Its approval is worth nothing once something else is live.
		active, aErr := e.lastActive(ctx, row.ApplicationName, deref(row.EnvironmentID), row.ID)
		if aErr != nil {
			return fail(aErr)
		}
		if active != nil {
			replaces = &active.ID
		}
		req, err = q.FindNewestDeploymentRequestForAppVersion(ctx, store.FindNewestDeploymentRequestForAppVersionParams{
			ApplicationName: row.ApplicationName, Version: deref(row.Version),
		})
	}
	if err != nil {
		return fail(err)
	}
	id, err := holdRequest(ctx, q, store.InsertDeploymentRequestParams{
		CausationID: row.CausationID, ApplicationName: row.ApplicationName, Version: deref(row.Version), EnvironmentID: row.EnvironmentID,
		PackageName: req.PackageName, RepoID: req.RepoID, ProjectID: req.ProjectID, RepoName: req.RepoName, Variant: req.Variant,
		Priority: req.Priority, ReleaseRequestQualifiedID: req.ReleaseRequestQualifiedID, ReplacesDeploymentID: replaces,
	}, ports)
	if err != nil {
		return fail(err)
	}
	e.HoldIssues.Nudge()
	return "[not deployed: " + detail + "; the deployment request " + id + " waits for that; nothing was changed]"
}

// holdRequest holds r for ports: on the request that already waits for the same, or as a new one.
func holdRequest(ctx context.Context, q *store.Queries, r store.InsertDeploymentRequestParams, ports []endpoints.Undecided) (string, error) {
	detail := portHoldDetail(ports)
	if r.DeployHold {
		detail = deref(r.GateDetail) + ", and " + detail
	}
	again, err := q.HoldAgainForEndpoints(ctx, store.HoldAgainForEndpointsParams{
		WaitingEndpoints: portIDs(ports), GateDetail: &detail, ApplicationName: r.ApplicationName, EnvironmentID: r.EnvironmentID,
		Version: r.Version, ReplacesDeploymentID: r.ReplacesDeploymentID, DeployHold: r.DeployHold,
	})
	if err != nil {
		return "", err
	}
	if len(again) > 0 {
		return again[0], nil
	}
	r.ID, r.CreatedAt = ids.New().String(), time.Now().UTC()
	r.QualityGate, r.GateDetail, r.GateSettledAt, r.DeploymentID = "UNMET", &detail, nil, nil
	r.WaitingEndpoints = portIDs(ports)
	_, err = q.InsertDeploymentRequest(ctx, r)
	return r.ID, err
}

// requirePerson refuses anybody but a person while a port r is held for is not approved. Once a
// person has approved them all, only the hold of the release is left, if there is one.
func (e *Engine) requirePerson(ctx context.Context, r store.PdDeploymentRequest, by Decider, verb string) error {
	if by.Person || r.WaitingEndpoints == nil {
		return nil
	}
	if e.Endpoints != nil {
		left, err := e.Endpoints.Undecided(ctx, r.WaitingEndpoints)
		if err != nil {
			return err
		}
		if len(left) == 0 {
			return nil
		}
	}
	return domain.Forbidden(fmt.Sprintf("The deployment request %s waits for a person to approve a public port, so only a person can %s it, with their own sign-in: no agent, no desk and no service", r.ID, verb))
}

// SettlePortHolds goes on with what a person has decided about the ports: it deploys a request that
// waited for nothing else, and ends one whose port was refused or whose deployment has been replaced
// since. An open port that was refused is closed. It runs on the worker after each answer and with
// each observation.
func (e *Engine) SettlePortHolds(ctx context.Context) {
	if e.Endpoints == nil {
		return
	}
	e.closeRefusedPorts(ctx)
	q := store.New(e.Pool)
	rows, err := q.ListRequestsWaitingForEndpoints(ctx)
	if err != nil {
		e.log().Warn("the deployments held for a port could not be read", "error", err)
		return
	}
	for _, r := range rows {
		if stopping(ctx) {
			return
		}
		log := e.log().With("request", r.ID, "application", r.ApplicationName, "version", r.Version)
		if r.ReplacesDeploymentID != nil {
			replaced, err := q.GetDeploymentByID(ctx, *r.ReplacesDeploymentID)
			if err == nil && replaced.Status != "ACTIVE" {
				if err := e.endPortHold(ctx, r.ID, "not deployed: deployment "+replaced.ID+", which it was to replace, is "+replaced.Status+" by now", nil); err != nil {
					log.Warn("a held redeploy could not be ended", "error", err)
				}
				continue
			}
		}
		left, err := e.Endpoints.Undecided(ctx, r.WaitingEndpoints)
		if err != nil {
			log.Warn("the ports a deployment is held for could not be read", "error", err)
			continue
		}
		if i := slices.IndexFunc(left, func(p endpoints.Undecided) bool { return p.Refused != "" }); i >= 0 {
			by, err := e.Endpoints.DeciderOf(ctx, left[i].ID)
			if err == nil {
				err = e.endPortHold(ctx, r.ID, "declined: "+left[i].Refused, &by)
			}
			if err != nil {
				log.Warn("a deployment whose port was refused could not be declined", "error", err)
			}
			continue
		}
		if len(left) > 0 || r.DeployHold {
			continue
		}
		if r.ReplacesDeploymentID == nil {
			if tip, err := e.Tips.IsTip(ctx, r.ApplicationName, r.Version); err != nil || !tip {
				continue // a newer release has taken its place
			}
		}
		by, err := e.Endpoints.DeciderOf(ctx, r.WaitingEndpoints[len(r.WaitingEndpoints)-1])
		if err == nil {
			_, err = e.ApproveRequest(ctx, r.ID, Decider{Name: by})
		}
		if err != nil {
			log.Warn("a deployment whose ports were approved could not be deployed; the next observation tries again", "error", err)
		}
	}
}

// closeRefusedPorts closes what a running service publishes although a person refused it: a port that
// was open when it was refused, or that swarm opened again when it rolled a failed update back. The
// service runs on without the port, and its version cannot be deployed again.
func (e *Engine) closeRefusedPorts(ctx context.Context) {
	if e.Endpoints == nil || e.Driver == nil || stopping(ctx) {
		return
	}
	ports, err := e.Endpoints.RefusedPorts(ctx, func() ([]swarm.PublishedPort, bool) { return e.Driver.PublishedPorts(ctx) })
	if err != nil {
		e.log().Warn("whether a refused port is open is not known; the next observation asks again", "error", err)
		return
	}
	for _, p := range ports {
		if err := e.Driver.ClosePort(ctx, p.Service, p.Port); err != nil {
			e.log().Warn("a refused port is still open; the next observation tries again", "service", p.Service, "port", p.Port, "error", err)
			continue
		}
		e.log().Info("closed a port that a person refused", "service", p.Service, "port", p.Port)
	}
}

// endPortHold settles a held request without a deployment. by is nil when nobody declined it.
func (e *Engine) endPortHold(ctx context.Context, id, detail string, by *string) error {
	now := time.Now().UTC()
	var row store.PdDeploymentRequest
	if err := domain.InTx(ctx, e.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		var err error
		if row, err = q.GetDeploymentRequestByIDForUpdate(ctx, id); err != nil {
			return err
		}
		if err := requireHeld(row, "decline"); err != nil {
			return err
		}
		return q.DeclineDeploymentRequestRow(ctx, store.DeclineDeploymentRequestRowParams{ID: id, GateDetail: &detail, GateSettledAt: &now, DeclinedBy: by})
	}); err != nil {
		return err
	}
	e.announceDeclined(ctx, row, by, detail, now)
	e.HoldIssues.Nudge()
	return nil
}
