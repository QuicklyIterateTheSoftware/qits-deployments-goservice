package deploy

// What a restart leaves: rows still QUEUED or STARTING. nodes-control says what became of each:
//   - it has a request of the deployment: it is waited for as the interrupted process would have, so
//     it becomes ACTIVE only on that verdict. The deployer updates itself this way every time;
//   - it has none: it is deployed again, on the same row. Every step before the service's
//     update can be repeated, and the update itself is one request that nodes-control has or has not. Not
//     the deployer's own update, which would stop this process again for a version that did not
//     start, and not a row older than deployAgainWithin.
// A row this process fails is announced: the interrupted one said nothing (handover.go).

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

const interruptedDetail = "[interrupted by a qits-deployments restart]"

// deployAgainWithin bounds how old a row may be to be deployed again, so that one whose deployment
// stops the deployer each time does not do so for good.
const deployAgainWithin = time.Hour

// How long the startup asks what a service runs while that is not known. Vars for the tests.
var (
	answerPatience = time.Minute
	answerPause    = 2 * time.Second
)

// leftRows are the in-flight rows the startup sweep could not settle at once.
type leftRows struct {
	failed  []failedDeployment // renames whose failure is recorded (swap.go)
	adopted []adoptedRow
	again   []store.PdDeployment // never applied
}

// adoptedRow is a STARTING row whose service already runs it.
type adoptedRow struct {
	row      store.PdDeployment
	tier     store.PdEnvironment
	spec     swarm.ServiceSpec // what the runtime and the tables know of it; the release's file is not read
	declared *spec.Spec        // the definition it began with, nil when none is stored
	own      bool              // the deployer's own service
}

// SweepInFlight adopts or settles QUEUED/STARTING deployments after a deployer restart.
func (e *Engine) SweepInFlight(ctx context.Context) {
	e.settleVerdicts(ctx)
	e.resume(ctx, e.sweepInFlight(ctx))
}

func (e *Engine) resume(ctx context.Context, left leftRows) {
	// First, as it holds nothing: what is undone waits for its results.
	e.watchOwn(ctx, left.adopted)
	for _, f := range left.failed { // nothing serves meanwhile
		if stopping(ctx) {
			return
		}
		e.recordFailure(ctx, f)
	}
	e.resumeAdopted(ctx, left.adopted)
	for _, r := range left.again {
		if stopping(ctx) {
			return // the rows stay for the next start
		}
		e.deployAgain(ctx, r)
	}
}

// sweepInFlight settles every in-flight row the runtime can already answer for and returns the
// ones swarm is deploying and the ones it has never heard of.
func (e *Engine) sweepInFlight(ctx context.Context) leftRows {
	var left leftRows
	rows, err := store.New(e.Pool).ListInFlightDeployments(ctx)
	if err != nil {
		e.log().Error("could not read the deployments a restart interrupted; the next start does", "error", err)
		return left
	}
	for _, r := range rows {
		if stopping(ctx) {
			break
		}
		e.sweepRow(ctx, r, &left)
	}
	return left
}

// sweepRow is sweepInFlight for one row.
func (e *Engine) sweepRow(ctx context.Context, r store.PdDeployment, left *leftRows) {
	if e.Driver == nil {
		e.failInterrupted(ctx, r, interruptedDetail, true)
		return
	}
	// public-ingress runs solely on a standalone public-endpoint machine, never as a Swarm service (qits-6061):
	// an interrupted deployment is never adopted from Swarm and is simply run again idempotently.
	if r.ApplicationName == spec.PublicIngressApplication {
		left.again = append(left.again, r)
		return
	}
	// A deployment that may have stopped the predecessor of a rename: before any service is looked at.
	switch swap, err := e.swapOf(ctx, r.ID); {
	case err != nil:
		e.log().Error("could not read whether an interrupted deployment is a rename under way; it is tried again", "application", r.ApplicationName, "deployment", r.ID, "error", err)
		e.deferSettlement(r.ID, deref(r.EnvironmentID), r.ApplicationName, func(tctx context.Context) bool {
			if _, err := e.swapOf(tctx, r.ID); err != nil || stopping(tctx) {
				return stopping(tctx)
			}
			var left leftRows
			e.sweepRow(tctx, r, &left)
			e.resume(tctx, left)
			return true
		})
		return
	case swap != nil && swap.FailedStatus != nil:
		left.failed = append(left.failed, failedDeployment{row: r}) // the record has the rest
		return
	case swap != nil:
		r.ContainerName = &swap.SuccessorService
		switch a, adopt, waits := e.nodesKnow(ctx, r, swap.SuccessorService); {
		case adopt:
			left.adopted = append(left.adopted, a)
		case !waits:
			left.again = append(left.again, r) // the stop can be repeated
		}
		return
	}
	container := strings.TrimSpace(deref(r.ContainerName))
	if container != "" {
		a, adopt, waits := e.nodesKnow(ctx, r, container)
		if adopt {
			left.adopted = append(left.adopted, a)
		}
		if adopt || waits {
			return
		}
	}
	if r.Status != "STARTING" || container == "" {
		left.again = append(left.again, r)
		return
	}
	info, gone, answered := e.askRunning(ctx, container)
	if stopping(ctx) {
		return
	}
	if !answered {
		e.failInterrupted(ctx, r, interruptedBecause("nodes-control did not say what "+container+" runs; the observation recovers this deployment if it is live"), true)
		return
	}
	if gone {
		if e.Driver.IsResolver(r.ApplicationName) {
			// Private services need it to find anything, also what a deployment of it asks.
			try := func(tctx context.Context) bool {
				restored, known := e.restoreMissingResolver(tctx, r)
				if !known {
					return stopping(tctx)
				}
				detail := interruptedDetail
				if restored != "" {
					detail = restored + "\n" + detail
				}
				e.failInterrupted(tctx, r, detail, true)
				return true
			}
			if !try(ctx) {
				e.deferSettlement(r.ID, deref(r.EnvironmentID), r.ApplicationName, try)
			}
			return
		}
		left.again = append(left.again, r)
		return
	}
	if info.DeploymentID == "" {
		left.again = append(left.again, r) // also when its image is of the version: it was started without a definition
		return
	}
	// Only a deployer started without its name is taken for another service: its row is waited for on the worker,
	// and swarm.Driver.Apply does not touch it.
	own, _ := e.isOwnService(ctx, container)
	ver := deref(r.Version)
	if info.DeploymentID == r.ID {
		a := e.rowSpec(ctx, r)
		a.spec.ServiceName = e.Driver.LiveName(ctx, container)
		a.spec.DeploymentID, a.spec.ImageRef = info.DeploymentID, info.Image
		a.own = own
		left.adopted = append(left.adopted, a)
		return
	}
	runningTag := tagOfImage(info.Image)
	// An ask for an older version than the live one means it.
	if runningTag != "" && ver != "" && IsNewerVersion(runningTag, ver) && r.OwedID == nil && !e.replacesActive(ctx, r) {
		e.supersede(ctx, r, fmt.Sprintf("[superseded: %s is already running %s]", container, runningTag))
		return
	}
	if own {
		e.failInterrupted(ctx, r, interruptedBecause("the deployer runs another deployment, and it does not put itself through its own update a second time"), false)
		return
	}
	left.again = append(left.again, r)
}

// askRunning reads what a service runs. While that is not known it is asked again for a while: nobody has said that the service is gone.
func (e *Engine) askRunning(ctx context.Context, service string) (info swarm.RunningImageInfo, gone, answered bool) {
	for until := time.Now().Add(answerPatience); ; {
		if info, ok := e.Driver.RunningImage(ctx, service); ok {
			return info, false, true
		}
		if e.Driver.ServiceGone(ctx, service) {
			return info, true, true
		}
		if time.Now().After(until) {
			return info, false, false
		}
		select {
		case <-ctx.Done():
			return info, false, false
		case <-time.After(answerPause):
		}
	}
}

// deployAgain runs a deployment that never reached swarm once more, on its own row, with the
// deployments.yml it began with.
func (e *Engine) deployAgain(ctx context.Context, r store.PdDeployment) {
	q := store.New(e.Pool)
	refuse := func(why string) {
		e.failInterrupted(ctx, r, interruptedBecause("not deployed again, since "+why), true)
	}
	if cur, err := q.GetDeploymentByID(ctx, r.ID); err != nil || (cur.Status != "QUEUED" && cur.Status != "STARTING") {
		return
	}
	if age := time.Since(r.CreatedAt); age > deployAgainWithin {
		refuse(fmt.Sprintf("it was asked for %s ago", age.Round(time.Minute)))
		return
	}
	if r.EnvironmentID == nil {
		refuse("it names no environment")
		return
	}
	tier, err := q.GetEnvironmentByID(ctx, *r.EnvironmentID)
	if err != nil {
		refuse("its environment could not be read: " + err.Error())
		return
	}
	active, err := e.lastActive(ctx, r.ApplicationName, tier.ID, r.ID)
	if err != nil {
		refuse("what is live could not be read: " + err.Error())
		return
	}
	if active != nil && active.Seq != nil && r.Seq != nil && *active.Seq > *r.Seq {
		e.supersede(ctx, r, "[superseded: the later deployment "+active.ID+" ("+tagOfRow(*active)+") is live]")
		return
	}
	job := redeployJob{depID: r.ID, appName: r.ApplicationName, version: deref(r.Version), commit: deref(r.CommitSha), tier: tier, causationID: r.CausationID, firstAt: time.Now().UTC()}
	if active != nil {
		job.replaces = active.ID
	}
	job.reqRow, err = q.FindDeploymentRequestByDeploymentID(ctx, &r.ID)
	if errors.Is(err, pgx.ErrNoRows) {
		// A redeploy or a rollback has no request of its own. It acts on what is live.
		if active == nil {
			refuse("nothing is live that it could replace")
			return
		}
		job.reqRow, err = q.FindNewestDeploymentRequestForAppVersion(ctx, store.FindNewestDeploymentRequestForAppVersionParams{
			ApplicationName: r.ApplicationName, Version: job.version,
		})
	}
	if err != nil {
		refuse("the request of its release could not be read: " + err.Error())
		return
	}
	if job.commit == "" && deref(job.reqRow.DeploymentID) == r.ID {
		job.commit = deref(job.reqRow.CommitSha)
	}
	e.log().Info("deploying again what a restart interrupted before it reached swarm", "application", r.ApplicationName, "version", job.version, "deployment", r.ID)
	if deref(job.reqRow.DeclaredVariants) != "" && deref(job.reqRow.DeploymentID) == r.ID && !job.reqRow.DeployHold {
		// Its variants come after it and have no rows yet, so the whole release runs again, on new
		// rows. Nothing is announced: the new rows speak for the release. Not so for a release that
		// was held: each of its variants has a request of its own by then, so only this row is
		// deployed again.
		req := job.reqRow
		var state *releaseState
		if r.OwedID != nil {
			state = &releaseState{again: true} // what is on record for the ask is read with it
		} else if r.CausationID != nil {
			// What the release has elsewhere is not deployed a second time.
			recorded, err := q.ListRequestsOfRelease(ctx, store.ListRequestsOfReleaseParams{
				RepoID: deref(req.RepoID), PackageName: req.PackageName, Version: job.version, ApplicationName: r.ApplicationName,
			})
			if err != nil {
				refuse("what is on record for its release could not be read: " + err.Error())
				return
			}
			for i := range recorded {
				if recorded[i].Variant == nil && deref(recorded[i].EnvironmentID) == tier.ID {
					recorded[i].Interrupted = true // this row
				}
			}
			state = &releaseState{recorded: recorded, again: true}
		}
		stored := e.storedSpec(ctx, r.ID)
		now, detail := time.Now().UTC(), interruptedBecause("its release is deployed again with its variants")
		if err := domain.InTx(ctx, e.Pool, func(tx pgx.Tx) error {
			tq := store.New(tx)
			failed := "FAILED"
			// When it has stopped a predecessor, the new row goes on with that, or else sweepSwaps puts it back.
			if err := tq.FailRenameSwap(ctx, store.FailRenameSwapParams{DeploymentID: r.ID, FailedStatus: &failed, FailedDetail: detail, FailedEvent: detail}); err != nil {
				return err
			}
			return tq.UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{ID: r.ID, Status: failed, Detail: &detail, FinishedAt: &now, Interrupted: true})
		}); err != nil {
			e.log().Error("could not hand an interrupted deployment on to its release", "application", r.ApplicationName, "deployment", r.ID, "error", err)
			return
		}
		e.processRelease(ctx, ReleaseInput{
			RunID: r.RunID, Repo: peers.RepositoryRef{RepoID: deref(req.RepoID), ProjectID: deref(req.ProjectID), RepoName: deref(req.RepoName)},
			ApplicationName: cmp.Or(PackageAppName(deref(req.PackageName)), r.ApplicationName), Version: job.version,
			PackageName: req.PackageName, Priority: req.Priority, ReleaseRequestQualifiedID: req.ReleaseRequestQualifiedID,
			CausationID: r.CausationID, OwedID: deref(r.OwedID), Door: DoorManual, state: state, begun: stored,
		})
		return
	}
	if err := q.UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{ID: r.ID, Status: "QUEUED"}); err != nil {
		e.log().Error("could not queue an interrupted deployment again", "application", r.ApplicationName, "deployment", r.ID, "error", err)
		if !stopping(ctx) {
			job.needsQueue = true
			e.holdRedeploy(job)
		}
		return
	}
	e.redeployOne(ctx, job)
}

// replacesActive reports whether a row is a redeploy or rollback of what is live: it has no request
// of its own, and the live deployment is the older row. Its version may be the older one on purpose.
func (e *Engine) replacesActive(ctx context.Context, r store.PdDeployment) bool {
	if _, err := store.New(e.Pool).FindDeploymentRequestByDeploymentID(ctx, &r.ID); !errors.Is(err, pgx.ErrNoRows) {
		return false
	}
	active, err := e.lastActive(ctx, r.ApplicationName, deref(r.EnvironmentID), r.ID)
	return err == nil && active != nil && active.Seq != nil && r.Seq != nil && *active.Seq < *r.Seq
}

func interruptedBecause(why string) string {
	return strings.TrimSuffix(interruptedDetail, "]") + ": " + why + "]"
}

// failInterrupted settles a row whose deployment a restart ended, and announces it. With redrive
// the owed-release sweep may still deploy its release afresh, a bounded number of times.
func (e *Engine) failInterrupted(ctx context.Context, r store.PdDeployment, detail string, redrive bool) {
	e.recordFailure(ctx, failedDeployment{row: r, tierName: e.tierNameOf(ctx, r), variant: e.variantOf(ctx, r),
		status: "FAILED", detail: detail, event: detail, interrupted: redrive})
}

func (e *Engine) supersede(ctx context.Context, r store.PdDeployment, detail string) {
	if stopping(ctx) {
		return
	}
	now := time.Now().UTC()
	try := func(tctx context.Context) bool {
		if stopping(tctx) {
			return true
		}
		return e.supersedeIfInFlight(tctx, r.ID, detail, now) || stopping(tctx)
	}
	if !try(ctx) {
		e.deferSettlement(r.ID, deref(r.EnvironmentID), r.ApplicationName, try)
	}
}

func (e *Engine) tierNameOf(ctx context.Context, r store.PdDeployment) string {
	return deref(e.environmentName(ctx, r.EnvironmentID))
}

func (e *Engine) variantOf(ctx context.Context, r store.PdDeployment) string {
	req, err := store.New(e.Pool).FindDeploymentRequestByDeploymentID(ctx, &r.ID)
	if err != nil {
		return ""
	}
	return deref(req.Variant)
}

// repositoryOf is the repository a deployment's request was released from, "" when no request
// is on record for it.
func (e *Engine) repositoryOf(ctx context.Context, depID string) string {
	req, err := store.New(e.Pool).FindDeploymentRequestByDeploymentID(ctx, &depID)
	if err != nil {
		return ""
	}
	return deref(req.RepoID)
}

// rowSpec is what the tables know of a row's service: its place, its settings and its claims. The
// settings are all that are stored, also what its version retires, which only its file says. The image
// is that of the stored definition. Without one it stays empty: a variant, or an application with image:,
// runs one of another name, and the live service may be back at the version before.
func (e *Engine) rowSpec(ctx context.Context, r store.PdDeployment) adoptedRow {
	a := adoptedRow{row: r}
	q := store.New(e.Pool)
	if r.EnvironmentID != nil {
		a.tier, _ = q.GetEnvironmentByID(ctx, *r.EnvironmentID)
	}
	a.spec = swarm.ServiceSpec{
		ServiceName: deref(r.ContainerName), EnvironmentID: deref(r.EnvironmentID), EnvironmentName: a.tier.Name,
		ApplicationID: domain.ApplicationKeyOf(r.EnvironmentID, r.ApplicationName), ApplicationName: r.ApplicationName,
		DeploymentID: r.ID, CommitSha: deref(r.CommitSha), RepositoryID: e.repositoryOf(ctx, r.ID),
	}
	a.spec.ExtraEnv, a.spec.SecretEnvKeys = e.settingsFor(ctx, r.ApplicationName, a.tier.Name)
	a.spec.TrustAnchorsPEM, a.spec.TrustAnchorsDigest = trustAnchors()
	if e.Resources != nil {
		a.spec.Resources, _ = e.Resources.RecordedBindings(ctx, r.ApplicationName, a.tier.Name)
	}
	if stored := e.storedSpec(ctx, r.ID); stored != nil {
		a.declared = &stored.spec
		a.spec.ImageRef = e.imageOfRow(r, stored.spec)
	}
	return a
}

// resumeAdopted waits for swarm's verdict on every adopted row but the deployer's own (watchOwn), and settles it.
// It holds the worker, as its deployment did.
func (e *Engine) resumeAdopted(ctx context.Context, adopted []adoptedRow) {
	for _, a := range adopted {
		if !a.own {
			e.settleAdopted(ctx, a, e.Driver.ResumeConverged(ctx, a.spec, e.resumeTimeout(ctx, a.spec.ServiceName)))
		}
	}
}

// watchOwn waits for the verdict on the deployer's own row, beside the worker: its update is
// complete only once this process has been healthy for swarm's monitoring time, and most else
// must not wait for that. It is watched like any other (watch.go), so what could undo it does wait:
// the next version of the deployer, and a service that this process needs to become healthy.
func (e *Engine) watchOwn(ctx context.Context, adopted []adoptedRow) {
	wait := func(a adoptedRow) swarm.ConvergeResult {
		for {
			conv := e.Driver.ResumeConverged(ctx, a.spec, e.resumeTimeout(ctx, a.spec.ServiceName))
			// It is asked for until nodes-control says: it is not requested again.
			if conv.Status != swarm.ConvergeUnknown || stopping(ctx) {
				e.ownWaits.Store("")
				return conv
			}
			e.nodesWaitBegins(ctx, a.row, a.spec.ServiceName)
			e.ownWaits.Store(a.row.ID)
			select {
			case <-ctx.Done():
			case <-time.After(e.Driver.Nodes.Pace.Poll):
			}
		}
	}
	for _, a := range adopted {
		if a.own {
			w := &watch{environmentID: deref(a.row.EnvironmentID), app: a.row.ApplicationName}
			w.settle = func(conv swarm.ConvergeResult) { e.settleAdopted(ctx, a, conv) }
			e.watches = append(e.watches, w)
			go func() {
				w.verdict = wait(a) // ends with ctx
				e.ended <- w
			}()
		}
	}
}

func (e *Engine) adoptedGoneGrace() time.Duration {
	if e.AdoptedGoneGrace > 0 {
		return e.AdoptedGoneGrace
	}
	return defaultAdoptedGoneGrace
}

func (e *Engine) settleAdopted(ctx context.Context, a adoptedRow, conv swarm.ConvergeResult) {
	r := a.row
	service := *r.ContainerName
	if stopping(ctx) {
		return // stopped again: the row stays STARTING for the next start
	}
	if conv.Status == swarm.ConvergeUnknown && e.waitForNodes(ctx, r, a.tier, conv.Event) {
		return
	}
	// This process is the deployment, so a verdict that never came does not make it a failure
	// while swarm still runs it.
	if conv.Status == swarm.ConvergeFailed && a.own && e.Driver.ServesDeployment(ctx, a.spec) {
		conv = swarm.ConvergeResult{Status: swarm.ConvergeHealthy}
	}
	now := settlingTime()
	looked := false // for the service of a rename that is healthy
	var goneSince time.Time
	try := func(tctx context.Context) bool {
		if stopping(tctx) {
			return true
		}
		cur, err := store.New(e.Pool).GetDeploymentByID(tctx, r.ID)
		if errors.Is(err, pgx.ErrNoRows) {
			return true
		}
		if err != nil {
			e.log().Error("could not read an adopted deployment to settle it", "application", r.ApplicationName, "deployment", r.ID, "error", err)
			return stopping(tctx)
		}
		if cur.Status != "STARTING" {
			e.settleVerdicts(tctx) // an earlier try may have settled it, and its answer was lost (qits-5682)
			return true
		}
		swap, err := e.swapOf(tctx, r.ID)
		if err != nil {
			e.log().Error("could not read whether an adopted deployment is a rename under way", "application", r.ApplicationName, "deployment", r.ID, "error", err)
			return stopping(tctx)
		}
		if swap != nil && a.tier.ID == "" {
			if a.tier, err = store.New(e.Pool).GetEnvironmentByID(tctx, swap.EnvironmentID); err != nil {
				return stopping(tctx)
			}
		}
		if swap != nil && conv.Status == swarm.ConvergeUnknown {
			// Without a verdict nothing of a rename is undone. It was waited for already, so it is only asked for.
			if conv = e.Driver.ResultNow(tctx, a.spec); conv.Status == swarm.ConvergeUnknown || stopping(tctx) {
				e.nodesWaitBegins(tctx, r, service)
				return stopping(tctx)
			}
		}
		if conv.Status == swarm.ConvergeHealthy {
			if newer, err := newerSettledForPlace(tctx, store.New(e.Pool), cur); err != nil {
				e.log().Error("could not check whether an adopted deployment was superseded", "application", r.ApplicationName, "deployment", r.ID, "error", err)
				return stopping(tctx)
			} else if newer != nil {
				return e.supersedeIfInFlight(tctx, r.ID, supersededByDetail(*newer), now) || stopping(tctx)
			}
			predecessor, renamed := "", false
			if swap != nil {
				predecessor, renamed = swap.Predecessor, true
			} else {
				if a.declared == nil {
					stored, err := e.readStoredSpec(tctx, r.ID)
					if err != nil {
						e.log().Error("could not read the stored definition of an adopted deployment", "application", r.ApplicationName, "deployment", r.ID, "error", err)
						return stopping(tctx)
					}
					if stored != nil {
						a.declared = &stored.spec
					}
				}
				if a.declared != nil {
					predecessor = renamedPredecessorOf(r.ApplicationName, *a.declared)
				}
				if predecessor != "" {
					if a.tier.ID == "" && r.EnvironmentID != nil {
						if tier, err := store.New(e.Pool).GetEnvironmentByID(tctx, *r.EnvironmentID); err == nil {
							a.tier = tier
						} else if !errors.Is(err, pgx.ErrNoRows) {
							e.log().Error("could not read the environment of an adopted rename", "application", r.ApplicationName, "deployment", r.ID, "error", err)
							return stopping(tctx)
						}
					}
					if a.tier.ID != "" {
						rename, err := e.renameOf(tctx, r.ID, r.ApplicationName, a.tier, predecessor, nil)
						if err != nil {
							e.log().Error("could not check whether an adopted deployment renames a deployed predecessor", "application", r.ApplicationName, "deployment", r.ID, "error", err)
							return stopping(tctx)
						}
						renamed = rename != nil
					}
				}
			}
			// Read before the row changes, as the observation does. A row that cannot be announced yet
			// is left the way sweepInFlight leaves one whose service cannot be read: the observation
			// recovers and announces it, also after another restart.
			live := false
			if looked { // the swarm has had the time to show it
				info, known := e.Driver.RunningImage(tctx, service)
				live = known && info.DeploymentID == r.ID
			} else {
				live = e.Driver.AwaitLive(tctx, service, r.ID)
			}
			access, ok := e.liveServiceAccess(tctx, service)
			ok = ok && live
			if !ok && (swap != nil || renamed || (predecessor != "" && a.tier.ID != "" && e.retirementOwed(tctx, retirement{
				predecessor: predecessor, successor: r.ApplicationName, successorService: service, tier: a.tier,
			}))) {
				looked = true
				if stopping(tctx) {
					return true
				}
				if !live && e.Driver.ServiceGone(tctx, service) {
					if goneSince.IsZero() {
						goneSince = time.Now()
					} else if time.Since(goneSince) >= e.adoptedGoneGrace() {
						why := "[" + service + " was healthy, and is gone since]"
						e.recordFailure(tctx, failedDeployment{row: r, tierName: a.tier.Name, variant: e.variantOf(tctx, r), status: "FAILED", detail: why, event: why, decided: true})
						return true
					}
				} else {
					goneSince = time.Time{}
				}
				e.nodesWaitBegins(tctx, r, service)
				return false // its predecessor is still to be retired, which the observation does not do
			}
			goneSince = time.Time{}
			if !ok {
				detail := interruptedDetail + "\n[" + service + " runs this deployment, but its access could not be read: the observation settles and announces it]"
				e.log().Warn("an adopted deployment could not be announced yet; the observation does it", "application", r.ApplicationName, "service", service)
				wctx, done := outlivingStop(tctx)
				err := domain.InTx(wctx, e.Pool, func(tx pgx.Tx) error {
					tq := store.New(tx)
					cur, err := tq.GetDeploymentByID(wctx, r.ID)
					if errors.Is(err, pgx.ErrNoRows) || (err == nil && cur.Status != "STARTING") {
						return nil
					}
					if err != nil {
						return err
					}
					if newer, err := newerSettledForPlace(wctx, tq, cur); err != nil {
						return err
					} else if newer != nil {
						sd := supersededByDetail(*newer)
						return tq.UpdateDeploymentStatus(wctx, store.UpdateDeploymentStatusParams{
							ID: r.ID, Status: "SUPERSEDED", Detail: &sd, FinishedAt: &now,
						})
					}
					return tq.UpdateDeploymentStatus(wctx, store.UpdateDeploymentStatusParams{
						ID: r.ID, Status: "FAILED", Detail: &detail, FinishedAt: &now, Interrupted: true,
					})
				})
				done()
				if err != nil {
					e.log().Error("could not record an adopted deployment as FAILED", "application", r.ApplicationName, "deployment", r.ID, "error", err)
					return stopping(tctx)
				}
				return true
			}
			detail := fmt.Sprintf("[adopted at startup: %s is running this deployment]", service)
			// Accepted (qits-4310): Certs.AfterDeploy does not run here. Whether the replaced service
			// held its own certificate was known only to the process that applied the update, so an
			// adoption that leaves tls: own leaves the own set behind. It costs renewals and grants
			// nothing.
			verdict := newVerdict(r.ID, r.CausationID, now, e.adoptedEvent(tctx, r, access, now))
			verdict.cleanup = &cleanup{}
			verdicts := []pendingVerdict{verdict}
			if predecessor != "" && a.tier.ID != "" {
				// As the cutover of a process that was not interrupted.
				verdict.cleanup = &cleanup{Predecessor: predecessor, Renamed: renamed, Endpoints: true}
				verdicts = []pendingVerdict{newVerdict(r.ID, r.CausationID, now, replacedEvent(r.ID, predecessor, a.tier, access.exposure, now)), verdict}
			}
			wctx, done := outlivingStop(tctx)
			err := domain.InTx(wctx, e.Pool, func(tx pgx.Tx) error {
				tq := store.New(tx)
				cur, err := tq.GetDeploymentByID(wctx, r.ID)
				if errors.Is(err, pgx.ErrNoRows) || (err == nil && cur.Status != "STARTING") {
					return nil
				}
				if err != nil {
					return err
				}
				if newer, err := newerSettledForPlace(wctx, tq, cur); err != nil {
					return err
				} else if newer != nil {
					if err := tq.DropRenameSwap(wctx, r.ID); err != nil {
						return err
					}
					sd := supersededByDetail(*newer)
					return tq.UpdateDeploymentStatus(wctx, store.UpdateDeploymentStatusParams{
						ID: r.ID, Status: "SUPERSEDED", Detail: &sd, FinishedAt: &now,
					})
				}
				if err := tq.DecommissionActiveDeploymentsForPlace(wctx, store.DecommissionActiveDeploymentsForPlaceParams{
					ApplicationName: r.ApplicationName, EnvironmentID: r.EnvironmentID, FinishedAt: &now, ID: r.ID,
				}); err != nil {
					return err
				}
				if err := tq.RecordDeploymentAccess(wctx, store.RecordDeploymentAccessParams{
					DeploymentID: r.ID, Exposure: access.exposure, PublicName: access.publicName != nil && *access.publicName, Replaces: strPtrOrNil(predecessor),
				}); err != nil {
					return err
				}
				if swap != nil {
					if err := tq.UpdateDeploymentContainerName(wctx, store.UpdateDeploymentContainerNameParams{ID: r.ID, ContainerName: &service}); err != nil {
						return err
					}
				}
				if err := tq.DropRenameSwap(wctx, r.ID); err != nil {
					return err
				}
				if err := tq.UpdateDeploymentStatus(wctx, store.UpdateDeploymentStatusParams{
					ID: r.ID, Status: "ACTIVE", Detail: &detail, FinishedAt: &now,
				}); err != nil {
					return err
				}
				for _, v := range verdicts {
					if err := v.record(wctx, tq); err != nil {
						return err
					}
				}
				return nil
			})
			done()
			if err != nil {
				e.log().Error("could not record an adopted deployment as ACTIVE", "application", r.ApplicationName, "error", err)
				return stopping(tctx)
			}
			e.settleVerdicts(tctx)
			return true
		}

		if newer, err := newerSettledForPlace(tctx, store.New(e.Pool), cur); err != nil {
			e.log().Error("could not check whether an adopted deployment was superseded", "application", r.ApplicationName, "deployment", r.ID, "error", err)
			return stopping(tctx)
		} else if newer != nil {
			return e.supersedeIfInFlight(tctx, r.ID, supersededByDetail(*newer), now) || stopping(tctx)
		}
		status, restored := "FAILED", ""
		switch {
		case conv.Status == swarm.ConvergeRolledBack:
			status = "ROLLED_BACK"
		case swap != nil: // recordFailure puts the predecessor back
		case e.Driver.IsResolver(r.ApplicationName):
			sentence, known := e.restoreResolverOf(tctx, a)
			if !known {
				return stopping(tctx) // the row stays STARTING, also for the next process
			}
			restored = sentence + "\n"
		}
		detail, eventDetail := restored+failureText(conv.Detail), restored+failureText(conv.Event)
		e.recordFailure(tctx, failedDeployment{row: r, tierName: a.tier.Name, variant: e.variantOf(tctx, r), status: status, detail: detail, event: eventDetail, decided: conv.Status != swarm.ConvergeUnknown})
		return true
	}
	if !try(ctx) {
		e.deferSettlement(r.ID, deref(r.EnvironmentID), r.ApplicationName, try)
	}
}

// restoreResolverOf is rollBackResolver for a deployment an earlier process applied. The failed
// release's definition, the stored one or else its file, says what an update must undo; the restore does
// not depend on it, except when nothing else says how the previous version is configured.
func (e *Engine) restoreResolverOf(ctx context.Context, a adoptedRow) (sentence string, known bool) {
	plan := e.planResolverRestore(ctx, a.tier, a.row.ApplicationName, a.row.ID, nil)
	failed := a.spec
	if a.declared == nil {
		readCtx, cancel := context.WithTimeout(ctx, restorePlanTimeout)
		defer cancel()
		if read, _, _, err := e.declaredBy(readCtx, a.row); err != nil {
			plan.failedUnreadable = err.Error()
		} else {
			a.declared, a.spec.ImageRef = &read, e.imageOfRow(a.row, read)
		}
	}
	if a.declared != nil {
		declared := *a.declared
		failed = declaredSpec(a.row.ApplicationName, a.spec.ServiceName, a.tier, declared)
		failed.DeploymentID, failed.CommitSha, failed.ImageRef = a.spec.DeploymentID, a.spec.CommitSha, a.spec.ImageRef
		failed.RepositoryID = a.spec.RepositoryID
		failed.ProjectSlug, failed.Component = a.spec.ProjectSlug, a.spec.Component
		if hasPrivateVolumes(declared.Volumes) {
			if failed.ProjectSlug == "" {
				if project, err := e.projectOfRow(ctx, a.row); err == nil {
					failed.ProjectSlug = project.Slug
				}
			}
			if failed.ProjectSlug != "" && failed.Component == "" {
				failed.Component = e.resolveComponent(ctx, failed.ProjectSlug, failed.RepositoryID, e.repoNameOfDeployment(ctx, a.row.ID))
			}
		}
		failed.ExtraEnv, failed.WithheldEnv = withholdRetired(a.spec.ExtraEnv, declared.RetiredSettings)
		failed.SecretEnvKeys, failed.Resources = a.spec.SecretEnvKeys, a.spec.Resources
		failed.TrustAnchorsPEM, failed.TrustAnchorsDigest = a.spec.TrustAnchorsPEM, a.spec.TrustAnchorsDigest
		if e.Certs != nil && declared.TLS != "" {
			project, err := e.projectOfRow(ctx, a.row)
			if err != nil {
				e.log().Warn("the names of a failed resolver are unknown to its restore", "application", a.row.ApplicationName, "error", err)
			}
			failed.Access.ServedHosts = e.Certs.ServedHosts(project, a.tier.Name, deref(a.row.BrowserHost))
		}
	}
	return e.rollBackResolver(ctx, a.tier, failed, plan, deref(a.row.Version))
}

// restoreMissingResolver creates the last ACTIVE resolver again when the deployer was stopped
// after it had removed the service, and says what came of it. Nothing of the service is left, so
// this needs the version's own definition, from its stored spec or else its file from the git host.
func (e *Engine) restoreMissingResolver(ctx context.Context, r store.PdDeployment) (sentence string, known bool) {
	a := e.rowSpec(ctx, r)
	plan := e.planResolverRestore(ctx, a.tier, r.ApplicationName, r.ID, nil)
	if plan.err == nil && plan.previous == nil {
		return "", true
	}
	if plan.err == nil && plan.declared == nil {
		e.log().Error("the resolver has no service and could not be created again", "application", r.ApplicationName, "error", plan.unreadable)
		return "[the resolver has NO service, and the configuration of its last ACTIVE deployment " +
			plan.previous.ID + " (" + tagOfRow(*plan.previous) + ") could not be read: " + plan.unreadable + "]", true
	}
	return e.rollBackResolver(ctx, a.tier, a.spec, plan, deref(r.Version))
}
