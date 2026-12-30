package deploy

// What waits for nodes-control (qits-5343) is watched beside the deploy worker: whether it can go on, so that
// the worker does not wait with it, and for how long it has waited, so that somebody is told.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

// nodesWaitAlarm is how long a deployment or a move waits for nodes-control before somebody is told.
const nodesWaitAlarm = 15 * time.Minute

const (
	waitOfDeployment = "deployment"
	waitOfMove       = "move"
)

const waitingForNodes = waitingFor + "nodes-control"

func (e *Engine) hasNodes() bool { return e.Driver != nil && e.Driver.Nodes != nil }

func (e *Engine) watchNodes(ctx context.Context) {
	t := time.NewTicker(e.NodesCheckEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if e.CheckNodes(ctx) && e.nodesPending.CompareAndSwap(false, true) {
				e.Enqueue(func(wctx context.Context) {
					defer e.nodesPending.Store(false)
					e.RetryRedeploys(wctx)
				})
			}
			e.TellOfNodesWaits(ctx)
		}
	}
}

// CheckNodes finds out which of the held deployments that wait for nodes-control can go on, for RetryRedeploys,
// and reports whether any can.
func (e *Engine) CheckNodes(ctx context.Context) (any bool) {
	answers := e.Driver.NodesAnswer(ctx) // for the moves too, which have no held deployment
	e.retryMu.Lock()
	var waiting []redeployJob
	for _, job := range e.heldRedeploys {
		if job.nodes {
			waiting = append(waiting, job)
		}
	}
	e.retryMu.Unlock()
	for _, job := range waiting {
		service := domain.WireAlias(job.tier.Name, job.appName)
		ready := answers && e.Driver.ReadyAtNodes(ctx, service)
		e.retryMu.Lock()
		if now, held := e.heldRedeploys[job.depID]; held && now.triedAt.Equal(job.triedAt) {
			now.nodesReady = ready
			e.heldRedeploys[job.depID] = now
			any = any || ready
		}
		e.retryMu.Unlock()
	}
	return any
}

// nodesWaitBegins stores since when a deployment waits for nodes-control, unless that is stored already.
func (e *Engine) nodesWaitBegins(ctx context.Context, row store.PdDeployment, service string) {
	err := store.New(e.Pool).BeginNodesWait(ctx, store.BeginNodesWaitParams{
		ID: row.ID, Kind: waitOfDeployment, Service: service, Application: domain.ApplicationKeyOf(row.EnvironmentID, row.ApplicationName), Since: time.Now().UTC(),
	})
	if err != nil && !stopping(ctx) {
		e.log().Warn("since when a deployment waits for nodes-control could not be stored; it is tried again", "deployment", row.ID, "error", err)
	}
}

// TellOfNodesWaits says of each deployment and each move that has waited for nodes-control for longer than
// nodesWaitAlarm that it does, once: a WARN, and an issue in the application's project, as a held deployment has
// one. The issue is resolved when the wait is over. Everything about it is in pd_nodes_wait.
func (e *Engine) TellOfNodesWaits(ctx context.Context) {
	q := store.New(e.Pool)
	moves := map[string]homes.Home{}
	for _, home := range e.Driver.Nodes.Homes.Away() {
		if !home.State.Moving() {
			continue
		}
		moves[home.ID] = home
		if err := q.BeginNodesWait(ctx, store.BeginNodesWaitParams{
			ID: home.ID, Kind: waitOfMove, Service: home.Service, Application: home.Application, Since: home.MovingSince,
		}); err != nil {
			return // the next pass
		}
	}
	waits, err := q.ListNodesWaits(ctx)
	if err != nil {
		return
	}
	for _, w := range waits {
		if stopping(ctx) {
			return
		}
		envID, app, err := parseApplicationID(w.Application, false)
		if err != nil {
			continue
		}
		var what, todo, over string
		waiting := false
		project := ""
		own, _ := e.ownWaits.Load().(string)
		if w.Kind == waitOfMove {
			// The next move of the service may have the same id. It began later.
			home, moving := moves[w.ID]
			if !moving || !home.MovingSince.Equal(w.Since) {
				over = "The move has ended: " + w.Service + " is at home in " + string(e.Driver.HomeOf(w.Service).State) + "."
			}
			waiting = over == ""
			what = "The move of " + w.Service + " hangs, " + string(home.State)
			todo = "Nobody writes the service meanwhile. " + nodesTodo
		} else {
			row, err := q.GetDeploymentByID(ctx, w.ID)
			switch {
			case errors.Is(err, pgx.ErrNoRows):
				over = "The deployment is not on record any more."
			case err != nil:
				continue
			case row.Status != "QUEUED" && row.Status != "STARTING":
				over = "The deployment has ended: " + row.Status + "."
			default:
				// While it is being tried, it may be under way. The deployer's own is not tried again, only asked for.
				waiting = row.Status == "QUEUED" && strings.HasPrefix(deref(row.Detail), waitingForNodes) || own == row.ID ||
					row.Status == "STARTING" && e.atWorkOn(row.ID) // a rename that is being undone
			}
			what = "The deployment of " + w.Service + " waits for nodes-control, " + tagOfRow(row)
			todo = nodesTodo
			if waiting && own != row.ID {
				swap, err := e.swapOf(ctx, row.ID)
				if err != nil {
					continue
				}
				if swap != nil && (swap.FailedStatus != nil || row.Status == "STARTING") {
					what = "The rename of " + swap.Predecessor + " to " + swap.Successor + " " + tagOfRow(row) + " is not settled, and perhaps neither of the two serves"
					todo = swapTodo(*swap)
				}
			}
			if req, err := e.requestOfRow(ctx, row); err == nil {
				project = deref(req.ProjectID)
			}
		}
		if over != "" {
			if w.Issue == nil && w.FilingAt != nil { // the answer may have been lost
				if w.Issue, err = e.findNodesIssue(ctx, w); err != nil {
					continue
				}
			}
			if w.Issue != nil && (e.Projects == nil || e.Projects.ResolveHoldIssue(ctx, *w.Issue, over) != nil) {
				continue
			}
			_ = q.EndNodesWait(ctx, w.ID)
			continue
		}
		if !waiting || time.Since(w.Since) < nodesWaitAlarm {
			continue
		}
		since := w.Since.UTC().Format("2006-01-02 15:04 UTC")
		if w.ToldAt == nil {
			now := time.Now().UTC()
			if q.NodesWaitTold(ctx, store.NodesWaitToldParams{ID: w.ID, ToldAt: &now}) != nil {
				continue // it would be told again
			}
			e.log().Warn(what, "service", w.Service, "application", app, "since", since, "id", w.ID, "todo", todo)
		}
		if w.Issue != nil || e.Projects == nil {
			continue
		}
		if project == "" {
			if project = e.projectOfPlace(ctx, app, deref(envID)); project == "" {
				continue
			}
		}
		if w.FilingAt != nil {
			if w.Issue, err = e.findNodesIssue(ctx, w); err != nil {
				continue
			}
		} else {
			now := time.Now().UTC()
			if q.NodesWaitFiling(ctx, store.NodesWaitFilingParams{ID: w.ID, FilingAt: &now}) != nil {
				continue
			}
		}
		if w.Issue == nil {
			issue, err := e.Projects.OpenHoldIssue(ctx, project, nodesIssueTitle(w), what+". "+todo, "")
			if err != nil || issue == "" {
				if !stopping(ctx) {
					e.log().Warn("no issue could be filed for what waits for nodes-control; it is tried again", "service", w.Service, "error", err)
				}
				continue
			}
			w.Issue = &issue
		}
		_ = q.NodesWaitFiled(ctx, store.NodesWaitFiledParams{ID: w.ID, Issue: w.Issue}) // else the next pass finds it
	}
}

// nodesTodo is what somebody can do who is told.
const nodesTodo = "It goes on by itself once nodes-control answers. See `qits deployments homes list`, `qits nodes list` and the last deployment of nodes-control. By hand: \"Where a service is at home\" in the deployer's README."

// swapTodo is nodesTodo for a rename that has stopped its predecessor. It may wait for something that does not pass by
// itself, such as room on the node.
func swapTodo(swap store.PdRenameSwap) string {
	return "It is tried again until it works, and the log of qits-deployments says what is missing. If that does not pass by itself, release a newer version of " +
		swap.Successor + ", which goes on with the rename. Or give " + swap.Predecessor + " up (`qits deployments retire --application " + swap.Predecessor +
		" --keep-database`), and it is not put back. If nodes-control does not answer: `qits nodes list`, and \"Where a service is at home\" in the deployer's README."
}

// nodesIssueTitle is another one for each wait, so that its issue is found again.
func nodesIssueTitle(w store.PdNodesWait) string {
	return fmt.Sprintf("%s: a %s waits for nodes-control since %s", w.Service, w.Kind, w.Since.UTC().Format("2006-01-02 15:04:05 UTC"))
}

func (e *Engine) findNodesIssue(ctx context.Context, w store.PdNodesWait) (*string, error) {
	if e.Projects == nil {
		return nil, nil
	}
	id, err := e.Projects.FindOpenIssue(ctx, nodesIssueTitle(w))
	return strPtrOrNil(id), err
}

// projectOfPlace is the project of what is live in a place, "" while that is not known.
func (e *Engine) projectOfPlace(ctx context.Context, app, envID string) string {
	live, err := e.lastActive(ctx, app, envID, "")
	if err != nil || live == nil {
		return ""
	}
	req, err := e.requestOfRow(ctx, *live)
	if err != nil {
		return ""
	}
	return deref(req.ProjectID)
}
