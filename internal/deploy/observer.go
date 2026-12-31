package deploy

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

const strikesToDemote = 2

// Observer polls live Swarm services and reconciles ACTIVE / FAILED / GONE / SCALED_TO_ZERO rows,
// including qits-4270 (emitting DeploymentActive on every recovery by observation, whatever the row
// was before: a GONE or SCALED_TO_ZERO row may never have been heard when it first went ACTIVE).
type Observer struct {
	Engine *Engine

	mu      sync.Mutex
	strikes map[string]int

	unmanaged string // the services that tellOfUnmanaged has named
}

// tellOfUnmanaged names the services that nodes-control does not have (qits-5768), once for each set of them. The
// others are deployed as ever. These run on, and are refused a deployment, a restart and a removal until they are moved.
func (o *Observer) tellOfUnmanaged(ctx context.Context) {
	names, known := o.Engine.Driver.NotAtNodes(ctx)
	if !known || strings.Join(names, " ") == o.unmanaged {
		return
	}
	if o.unmanaged = strings.Join(names, " "); len(names) > 0 {
		o.Engine.log().Warn("nodes-control does not have these services, so this deployer can only move them there: they run on, and each is refused a deployment, a restart, a scale and a removal until `qits deployments homes move --to nodes` (a copy that a bootstrap started by hand is replaced by the first deployment of its service)", "services", names)
	}
}

// ObserveOnce executes one observation pass across each place's newest deployment row, its newest
// ACTIVE one, and any unreplaced SCALED_TO_ZERO or GONE row beneath newer failed or rolled-back
// attempts: after a failed update or a restore the serving version is the older row. A row that
// never got a container, such as a refused redeploy's, does not hide the one below it.
func (o *Observer) ObserveOnce(ctx context.Context) {
	if o.Engine == nil || o.Engine.Driver == nil {
		return
	}
	o.tellOfUnmanaged(ctx)
	q := store.New(o.Engine.Pool)
	rows, err := q.ListLatestObservableDeployments(ctx)
	if err != nil {
		return
	}

	seen := map[string]bool{}
	recovered := map[string]bool{} // places whose row was recovered in this pass
	for _, r := range rows {
		if recovered[domain.ApplicationKeyOf(r.EnvironmentID, r.ApplicationName)] {
			continue // the recovery settled this place already
		}
		if r.ContainerName == nil || strings.TrimSpace(*r.ContainerName) == "" {
			continue
		}
		switch r.Status {
		case "ACTIVE", "FAILED", "GONE", "SCALED_TO_ZERO":
		default:
			continue
		}
		seen[r.ID] = true
		if o.Engine.watched(deref(r.EnvironmentID), r.ApplicationName) {
			continue // Swarm decides whether this older version comes back
		}
		// When public-ingress is hosted on a standalone public-endpoint machine (qits-5995),
		// there is intentionally no Swarm service for it: never demote its ACTIVE row to GONE,
		// and recover a row previously marked GONE while hosted there.
		if r.ApplicationName == spec.PublicIngressApplication && o.Engine.PublicIngress != nil {
			_, onPublicEndpoint, err := o.Engine.PublicIngress.ActivePublicEndpoint(ctx)
			if err != nil {
				continue // cannot tell now: no strike, and none forgotten
			}
			if onPublicEndpoint {
				o.clearStrike(r.ID)
				if r.Status == "GONE" {
					at := settlingTime()
					stamp := fmt.Sprintf("[recovered by observation at %s: public-ingress is hosted on a standalone public-endpoint]", at.Format(time.RFC3339))
					detail := stamp
					if r.Detail != nil && *r.Detail != "" {
						detail = stamp + "\n" + *r.Detail
					}
					_ = q.UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{
						ID: r.ID, Status: "ACTIVE", Detail: &detail, FinishedAt: &at,
					})
				}
				continue
			}
		}
		cname := *r.ContainerName
		observed := o.Engine.Driver.Observe(ctx, cname)
		if observed.Unanswered {
			continue // what is not known says nothing of the service: no strike, and none forgotten
		}
		at := settlingTime()

		switch r.Status {
		case "FAILED", "GONE", "SCALED_TO_ZERO":
			if observed.Healthy() {
				if !o.serves(ctx, r, cname) {
					continue
				}
				// Read first: once the row is ACTIVE no later pass announces it, so a row whose
				// service cannot be read now stays as it is for the next one.
				var access liveAccess
				announce := r.UpstreamPort != nil && r.Version != nil
				if announce {
					info, ok := o.Engine.Driver.RunningImage(ctx, cname)
					if !ok {
						continue
					}
					announce = info.DeploymentID == r.ID || imageCarriesTag(info.Image, *r.Version)
				}
				if announce {
					var ok bool
					if access, ok = o.Engine.liveServiceAccess(ctx, cname); !ok {
						continue
					}
				}
				verdict := newVerdict(r.ID, r.CausationID, at, nil)
				if announce {
					verdict.event = o.Engine.adoptedEvent(ctx, r, access, at)
				}
				if r.EnvironmentID != nil {
					verdict.cleanup = &cleanup{}
				}
				err := domain.InTx(ctx, o.Engine.Pool, func(tx pgx.Tx) error {
					tq := store.New(tx)
					cur, err := tq.GetDeploymentByID(ctx, r.ID)
					if err != nil {
						return err
					}
					if cur.Status != "FAILED" && cur.Status != "GONE" && cur.Status != "SCALED_TO_ZERO" {
						return nil
					}
					_ = tq.DecommissionActiveDeploymentsForPlace(ctx, store.DecommissionActiveDeploymentsForPlaceParams{
						ApplicationName: cur.ApplicationName, EnvironmentID: cur.EnvironmentID, FinishedAt: &at, ID: cur.ID,
					})
					stamp := fmt.Sprintf("[recovered by observation at %s: container %s is %s, so this deployment is serving]",
						at.Format(time.RFC3339), cname, observed.State)
					detail := stamp
					if cur.Detail != nil && *cur.Detail != "" {
						detail = stamp + "\n" + *cur.Detail
					}
					if announce {
						if err := access.record(ctx, tq, cur.ID); err != nil {
							return err
						}
					}
					if err := tq.UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{
						ID: cur.ID, Status: "ACTIVE", Detail: &detail, FinishedAt: &at,
					}); err != nil {
						return err
					}
					return verdict.record(ctx, tq)
				})
				if err == nil {
					recovered[domain.ApplicationKeyOf(r.EnvironmentID, r.ApplicationName)] = true
					o.Engine.settleVerdicts(ctx)
				}
				// Postgres may have it although it did not say so. The next pass then finds it recorded, and
				// else observes the row again.
			}

		case "ACTIVE":
			if isDeadObservation(observed.State, observed.Gone) {
				if reps, ok := o.Engine.Driver.DesiredReplicas(ctx, cname); ok && reps == 0 {
					o.clearStrike(r.ID)
					detail := fmt.Sprintf("[scaled to 0 as observed at %s: %s is declared to run no tasks, so this place is stopped rather than gone]",
						at.Format(time.RFC3339), cname)
					_ = q.UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{
						ID: r.ID, Status: "SCALED_TO_ZERO", Detail: &detail, FinishedAt: &at,
					})
					continue
				}
				if o.incStrike(r.ID) >= strikesToDemote {
					o.clearStrike(r.ID)
					desc := observed.State
					if observed.Gone != "" {
						desc = "gone"
					}
					detail := fmt.Sprintf("[gone by observation at %s: container %s is %s on %d consecutive observations]",
						at.Format(time.RFC3339), cname, desc, strikesToDemote)
					_ = q.UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{
						ID: r.ID, Status: "GONE", Detail: &detail, FinishedAt: &at,
					})
				}
			} else {
				o.clearStrike(r.ID)
			}
		}
	}

	o.Engine.RecordMissingAccess(ctx)

	// Prune strike map.
	o.mu.Lock()
	for id := range o.strikes {
		if !seen[id] {
			delete(o.strikes, id)
		}
	}
	o.mu.Unlock()
}

// serves reports whether the healthy service under a FAILED, GONE, or SCALED_TO_ZERO row's name
// can be that row's. One whose label names another deployment proves nothing about it, whatever
// became of that other row: swarm or the deployer put it back, and recovering this row would
// record the wrong version as live and decommission the one that serves. A service whose image
// cannot be read is no proof either; the next pass asks again. A service without the label is
// no deployment's, and one with this row's label by its tasks, since a start-first predecessor
// may still be the one running.
func (o *Observer) serves(ctx context.Context, row store.PdDeployment, service string) bool {
	info, ok := o.Engine.Driver.RunningImage(ctx, service)
	if !ok {
		return false
	}
	if info.DeploymentID == "" {
		return false // it was started by hand
	}
	return info.DeploymentID == row.ID && o.Engine.Driver.ServesDeployment(ctx, swarm.ServiceSpec{
		ServiceName: o.Engine.Driver.LiveName(ctx, service), DeploymentID: row.ID,
	})
}

func (o *Observer) incStrike(id string) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.strikes == nil {
		o.strikes = map[string]int{}
	}
	o.strikes[id]++
	return o.strikes[id]
}

func (o *Observer) clearStrike(id string) {
	o.mu.Lock()
	delete(o.strikes, id)
	o.mu.Unlock()
}

func isDeadObservation(state, gone string) bool {
	if gone != "" {
		return true
	}
	status, _, _ := strings.Cut(strings.ToLower(state), "/")
	return status == "exited" || status == "dead"
}

// HoldIssues opens and resolves qits-projects issues for held deployment requests.
type HoldIssues struct {
	Engine  *Engine
	nudgeCh chan struct{}
	once    sync.Once
}

func (h *HoldIssues) ch() chan struct{} {
	h.once.Do(func() { h.nudgeCh = make(chan struct{}, 1) })
	return h.nudgeCh
}

// Nudge wakes the hold-issue sweep asynchronously.
func (h *HoldIssues) Nudge() {
	select {
	case h.ch() <- struct{}{}:
	default:
	}
}

// Run sweeps on nudges and periodic ticks until ctx is cancelled.
func (h *HoldIssues) Run(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-h.ch():
			h.Sweep(ctx)
		case <-t.C:
			h.Sweep(ctx)
		}
	}
}

// Sweep opens issues for newly held requests and resolves issues for settled/superseded requests.
func (h *HoldIssues) Sweep(ctx context.Context) {
	if h.Engine.Projects == nil {
		return
	}
	q := store.New(h.Engine.Pool)
	envs, _ := q.ListEnvironments(ctx)
	envNames := map[string]string{}
	for _, e := range envs {
		envNames[e.ID] = e.Name
	}

	h.releaseIssues(ctx, q)

	// Open pass.
	if rows, err := q.ListHeldRequestsNeedingIssue(ctx); err == nil {
		criteria, err := criteriaOf(ctx, q, rows...)
		if err != nil {
			rows = nil // the next pass files them, with the cause
		}
		for _, r := range rows {
			if r.ProjectID == nil || *r.ProjectID == "" {
				continue
			}
			if isTip, _ := h.Engine.Tips.IsTip(ctx, r.ApplicationName, r.Version); !isTip {
				continue
			}
			tierSuffix := ""
			if r.EnvironmentID != nil && envNames[*r.EnvironmentID] != "" {
				tierSuffix = " in " + envNames[*r.EnvironmentID]
			}
			title := fmt.Sprintf("Deploy held: %s@%s%s", r.ApplicationName, r.Version, tierSuffix)
			var holder, reason, workItem string
			if h.Engine.Release != nil && r.RepoID != nil && r.ReleaseRequestQualifiedID != nil {
				if held, ok, _ := h.Engine.Release.GetReleaseRequest(ctx, *r.RepoID, *r.ReleaseRequestQualifiedID); ok {
					holder, reason, workItem = held.Holder, held.Reason, held.WorkItem
				}
			}
			desc := formatHoldDescription(r.ID, holder, reason)
			c, ended := criteria[r.ID]
			if ended = ended && c.State == AutoResolveImpossible; ended {
				desc = withApproveCommand(r.ID, "Does not start by itself any more: "+strings.TrimSuffix(deref(c.Detail), ".")+".")
			}
			qid, err := h.Engine.Projects.OpenHoldIssue(ctx, *r.ProjectID, title, desc, workItem)
			if err != nil || qid == "" {
				continue
			}
			_ = domain.InTx(ctx, h.Engine.Pool, func(tx pgx.Tx) error {
				tq := store.New(tx)
				if ended {
					if err := tq.SetAutoResolveIssue(ctx, store.SetAutoResolveIssueParams{RequestID: r.ID, Revision: c.Revision, Issue: &qid}); err != nil {
						return err
					}
				}
				return tq.SetDeploymentRequestHoldIssue(ctx, store.SetDeploymentRequestHoldIssueParams{
					ID: r.ID, HoldIssue: &qid,
				})
			})
		}
	}

	// Resolve pass.
	if rows, err := q.ListOpenHoldIssues(ctx); err == nil {
		now := time.Now().UTC()
		criteria, err := criteriaOf(ctx, q, rows...)
		if err != nil {
			rows = nil // who approved is not known; the next pass resolves them
		}
		for _, r := range rows {
			if r.HoldIssue == nil || *r.HoldIssue == "" {
				continue
			}
			tierSuffix := ""
			if r.EnvironmentID != nil && envNames[*r.EnvironmentID] != "" {
				tierSuffix = " in " + envNames[*r.EnvironmentID]
			}
			var resolveReason string
			switch {
			case r.ApprovedAt != nil && criteria[r.ID].State == AutoResolveMet:
				resolveReason = fmt.Sprintf("%s; %s@%s deploys%s.", capitalize(deref(r.GateDetail)), r.ApplicationName, r.Version, tierSuffix)
			case r.ApprovedAt != nil:
				by := deref(r.ApprovedBy)
				if by == "" {
					by = "an operator"
				}
				resolveReason = fmt.Sprintf("Approved by %s; %s@%s deploys%s.", by, r.ApplicationName, r.Version, tierSuffix)
			case r.DeclinedAt != nil:
				d := deref(r.GateDetail)
				if d == "" {
					d = "declined by " + deref(r.DeclinedBy)
				}
				resolveReason = fmt.Sprintf("%s; %s@%s does not deploy.", capitalize(d), r.ApplicationName, r.Version)
			case r.QualityGate == "MET" || r.GateSettledAt != nil:
				d := deref(r.GateDetail)
				if d == "" {
					d = r.QualityGate
				}
				resolveReason = fmt.Sprintf("The gate settled (%s); %s@%s no longer waits.", d, r.ApplicationName, r.Version)
			default:
				if isTip, err := h.Engine.Tips.IsTip(ctx, r.ApplicationName, r.Version); err == nil && !isTip {
					resolveReason = fmt.Sprintf("Superseded by %s's newer release, a later release; %s will not deploy.", r.ApplicationName, r.Version)
				}
			}
			if resolveReason == "" {
				continue
			}
			if err := h.Engine.Projects.ResolveHoldIssue(ctx, *r.HoldIssue, resolveReason); err != nil {
				continue
			}
			_ = q.ResolveDeploymentRequestHoldIssue(ctx, store.ResolveDeploymentRequestHoldIssueParams{
				ID: r.ID, HoldIssueResolvedAt: &now,
			})
		}
	}
}

// releaseIssues resolves the issues that do not fit what a held request waits for: nobody has to act
// while it starts by itself, and once it can no longer, an issue with the cause takes the place of the
// one that was filed before. The request then counts as one without an issue. So one is filed again when
// somebody has to act again, also by the deployer before this one, which knows no criteria, when it is
// put back.
func (h *HoldIssues) releaseIssues(ctx context.Context, q *store.Queries) {
	rows, err := q.ListOpenHoldIssues(ctx)
	if err != nil {
		return
	}
	criteria, err := criteriaOf(ctx, q, rows...)
	if err != nil {
		return
	}
	for _, r := range rows {
		c, ok := criteria[r.ID]
		if !ok || r.QualityGate == "MET" || r.GateSettledAt != nil {
			continue
		}
		var why string
		switch {
		case c.State == AutoResolveWaiting:
			if c.Follows != nil {
				c.ReleaseRequest = c.Follows
			}
			why = "Starts by itself when " + criterionText(c) + "."
		case c.State == AutoResolveImpossible && deref(c.Issue) != deref(r.HoldIssue):
			why = "Does not start by itself any more; a new issue says why."
		default:
			continue
		}
		if isTip, err := h.Engine.Tips.IsTip(ctx, r.ApplicationName, r.Version); err != nil || !isTip {
			continue // superseded, which the resolve pass says
		}
		if err := h.Engine.Projects.ResolveHoldIssue(ctx, *r.HoldIssue, why); err != nil {
			continue
		}
		_ = q.ForgetHoldIssue(ctx, store.ForgetHoldIssueParams{ID: r.ID, HoldIssue: r.HoldIssue})
	}
}

func formatHoldDescription(reqID, holder, reason string) string {
	var head string
	switch {
	case holder != "" && reason != "":
		head = fmt.Sprintf("Held by %s: %s.", holder, strings.TrimSuffix(reason, "."))
	case reason != "":
		head = fmt.Sprintf("Held: %s.", strings.TrimSuffix(reason, "."))
	case holder != "":
		head = fmt.Sprintf("Held by %s.", holder)
	default:
		head = "Deployment request held for manual deployment."
	}
	return withApproveCommand(reqID, head)
}

// withApproveCommand is head and how to approve the request, in at most 280 characters: head is cut.
func withApproveCommand(reqID, head string) string {
	tail := fmt.Sprintf(" Approve: qits deployments requests approve --request %s (or decline).", reqID)
	full := head + tail
	if len(full) <= 280 {
		return full
	}
	budget := 280 - len(tail) - 1
	if budget <= 0 {
		return strings.TrimSpace(tail)
	}
	for !utf8.RuneStart(head[budget]) {
		budget-- // not inside a character
	}
	return head[:budget] + "…" + tail
}

func capitalize(s string) string {
	if s == "" {
		return s
	}
	return strings.ToUpper(s[:1]) + s[1:]
}
