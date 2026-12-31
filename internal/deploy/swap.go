package deploy

// The swap of a rename that stops the predecessor before the successor is made (qits-5967). While it is under way
// neither may run, and only this deployer brings one of them back. So what it needs for that is stored in pd_rename_swap:
//
//  1. before the stop: which deployment of the predecessor is put back, where it ran, and its id at nodes-control;
//  2. when the deployment in charge has failed, before anything is removed or put back: why. It is then never deployed
//     again, by this process or another one, and failSwap brings the predecessor back;
//  3. in the transaction that settles the deployment in charge the record is deleted.
//
// The rule for everything here: what is not known sends nothing. The row stays as it is, and it is asked again.

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

// swapOf is the swap that a deployment is in charge of, nil for none.
func (e *Engine) swapOf(ctx context.Context, depID string) (*store.PdRenameSwap, error) {
	return oneSwap(store.New(e.Pool).GetRenameSwapOfDeployment(ctx, depID))
}

func oneSwap(s store.PdRenameSwap, err error) (*store.PdRenameSwap, error) {
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &s, nil
}

func inFlight(d store.PdDeployment) bool { return d.Status == "QUEUED" || d.Status == "STARTING" }

// ran reports whether a row says that its deployment has been live.
func ran(d store.PdDeployment) bool {
	switch d.Status {
	case "ACTIVE", "SCALED_TO_ZERO", "GONE":
		return true
	}
	return d.Status == "DECOMMISSIONED" && hasContainer(d) // else it was retired before it was made
}

func isLater(a, b store.PdDeployment) bool { return a.Seq != nil && b.Seq != nil && *a.Seq > *b.Seq }

// swapAhead is the open swap that a deployment of a rename goes on with, nil for none. superseded is the later
// deployment that is in charge of it instead, and busy says why the deployment has to wait for the swap of another
// application.
func (e *Engine) swapAhead(ctx context.Context, row store.PdDeployment, envID, predecessor string) (swap *store.PdRenameSwap, superseded *store.PdDeployment, busy string, err error) {
	q := store.New(e.Pool)
	if swap, err = oneSwap(q.GetRenameSwap(ctx, store.GetRenameSwapParams{EnvironmentID: envID, Predecessor: predecessor})); swap == nil || err != nil || swap.DeploymentID == row.ID {
		return swap, nil, "", err
	}
	inCharge, err := q.GetDeploymentByID(ctx, swap.DeploymentID)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, nil, "", err
	}
	switch {
	case ran(inCharge): // a version of this service that does not know the table has settled it
		return nil, nil, "", nil
	case swap.Successor != row.ApplicationName:
		return nil, nil, predecessor + " is being renamed to " + swap.Successor + " by the deployment " + swap.DeploymentID, nil
	case isLater(inCharge, row):
		return nil, &inCharge, "", nil
	}
	return swap, nil, "", nil
}

// lostRow stands for the row of a deployment in charge that is not on record any more. Every other one is later.
func lostRow(swap store.PdRenameSwap) store.PdDeployment {
	return store.PdDeployment{ID: swap.DeploymentID, ApplicationName: swap.Successor, EnvironmentID: &swap.EnvironmentID, Seq: new(int64)}
}

// openSwap stores the swap before the predecessor is stopped, or takes over the one of an older deployment. The swap of an
// earlier try stays as it is, since the predecessor may be stopped by now. After an error nothing may be stopped: unsaid is
// that of nodes-control, unstored that of the tables.
func (e *Engine) openSwap(ctx context.Context, row store.PdDeployment, tier store.PdEnvironment, r *renameCutover, successorService string) (unsaid, unstored error) {
	was := r.swap
	if was != nil && was.DeploymentID == row.ID && was.PredecessorDeployment == r.row.ID {
		return nil, nil
	}
	home := e.Driver.Nodes.Homes.Of(r.service)
	next := store.PutRenameSwapParams{
		EnvironmentID: tier.ID, Predecessor: r.predecessor, DeploymentID: row.ID, PredecessorDeployment: r.row.ID,
		PredecessorService: r.service, PredecessorSwarm: home.Swarm, PredecessorNodesID: home.ID,
		Successor: row.ApplicationName, SuccessorService: successorService, OpenedAt: time.Now().UTC(),
	}
	if was == nil {
		there, err := e.Driver.Exists(ctx, successorService)
		if err != nil {
			return err, nil
		}
		// One that has never been live is what an earlier failure left. It goes, as it always did.
		next.SuccessorWasThere = there && !r.firstDeploy
	} else {
		next.SuccessorWasThere = was.SuccessorWasThere
		if was.PredecessorDeployment == r.row.ID {
			how, err := e.Driver.ReturnOf(ctx, r.service, was.PredecessorNodesID, was.PredecessorDeployment)
			if err != nil {
				return err, nil
			}
			if how == swarm.ReturnOpen || how == swarm.ReturnEnding { // it does not run
				next.PredecessorNodesID, next.PredecessorSwarm = was.PredecessorNodesID, was.PredecessorSwarm
			}
		}
	}
	fin := settlingTime()
	return nil, domain.InTx(ctx, e.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		if was != nil && was.DeploymentID != row.ID {
			if err := e.settleTakenOver(ctx, q, *was, row, fin); err != nil {
				return err
			}
		}
		return q.PutRenameSwap(ctx, next)
	})
}

// settleTakenOver settles the deployment whose swap a later one takes over. Nothing is put back for it.
func (e *Engine) settleTakenOver(ctx context.Context, q *store.Queries, was store.PdRenameSwap, by store.PdDeployment, fin time.Time) error {
	old, err := q.GetDeploymentByID(ctx, was.DeploymentID)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && !inFlight(old) {
		return nil
	}
	if err != nil {
		return err
	}
	note := "the later deployment " + by.ID + " (" + tagOfRow(by) + ") goes on with the rename of " + was.Predecessor
	if was.FailedStatus == nil {
		detail := "[superseded: " + note + "]"
		return q.UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{ID: old.ID, Status: "SUPERSEDED", Detail: &detail, FinishedAt: &fin})
	}
	return e.failRow(ctx, q, e.failureOf(ctx, old, was, "nothing was put back, since "+note), fin)
}

// waitsForSwap leaves a deployment QUEUED whose application is the predecessor of a rename that is not settled: the
// successor may still be there, and has what the two cannot have at once. After an error nothing was changed.
func (e *Engine) waitsForSwap(ctx context.Context, row store.PdDeployment, tier store.PdEnvironment) (bool, error) {
	swap, err := oneSwap(store.New(e.Pool).GetRenameSwap(ctx, store.GetRenameSwapParams{EnvironmentID: tier.ID, Predecessor: row.ApplicationName}))
	if swap == nil || err != nil {
		return false, err
	}
	return e.waitHowever(ctx, row, tier, true, waitingFor+"the rename to "+swap.Successor+" by the deployment "+swap.DeploymentID+" to be settled; it goes on by itself]"), nil
}

// resultOnce waits for the result of a deployment that is part of a swap, for its whole time only once: every other
// deployment waits behind it. After that it only asks.
func (e *Engine) resultOnce(ctx context.Context, depID string, s swarm.ServiceSpec, timeout time.Duration) (conv swarm.ConvergeResult) {
	key := depID + " " + s.ServiceName
	if _, waited := e.waitedFor.Load(key); waited {
		conv = e.Driver.ResultNow(ctx, s)
	} else {
		conv = e.Driver.ResumeConverged(ctx, s, timeout)
	}
	if conv.Status == swarm.ConvergeUnknown {
		e.waitedFor.Store(key, true)
	} else {
		e.waitedFor.Delete(key)
	}
	return conv
}

// failureOf is the failure that is recorded for the deployment in charge of a swap, with what became of the predecessor.
func (e *Engine) failureOf(ctx context.Context, row store.PdDeployment, swap store.PdRenameSwap, sentence string) failedDeployment {
	return failedDeployment{
		row: row, tierName: e.tierNameOf(ctx, row), variant: e.variantOf(ctx, row), status: deref(swap.FailedStatus),
		detail: joinLines(sentence, swap.FailedDetail), event: joinLines(sentence, swap.FailedEvent), interrupted: swap.FailedInterrupted,
	}
}

// failSwap settles a deployment that is in charge of a swap and has failed: it stores why, brings the predecessor back,
// and settles the row with both. False while something of that is not known: it is to be called again, and the next process
// goes on with it too.
func (e *Engine) failSwap(ctx context.Context, f failedDeployment, fin time.Time) (done bool) {
	q := store.New(e.Pool)
	unread := func(what string, err error) bool {
		if !stopping(ctx) {
			e.log().Error("a rename that failed is not settled yet, since "+what+"; it is tried again", "application", f.row.ApplicationName, "deployment", f.row.ID, "error", err)
		}
		return false
	}
	swap, err := e.swapOf(ctx, f.row.ID)
	if err != nil {
		return unread("its record could not be read", err)
	}
	if swap == nil { // settled by an earlier try whose answer was lost, or taken over
		return f.status == "" || e.settleFailure(ctx, f, fin)
	}
	row, err := q.GetDeploymentByID(ctx, swap.DeploymentID)
	if errors.Is(err, pgx.ErrNoRows) {
		row = lostRow(*swap)
	} else if err != nil {
		return unread("its row could not be read", err)
	}
	row.ContainerName = &swap.SuccessorService
	place, err := q.ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{ApplicationName: swap.Successor, EnvironmentID: &swap.EnvironmentID})
	if err != nil {
		return unread("the later deployments could not be read", err)
	}
	for _, d := range place {
		if isLater(d, row) && ran(d) {
			return e.supersedeIfInFlight(ctx, row.ID, supersededByDetail(d), fin)
		}
	}
	for _, d := range place {
		if isLater(d, row) && inFlight(d) && hasContainer(d) {
			return unread("the later deployment "+d.ID+" is under way", nil)
		}
	}

	if swap.FailedStatus == nil {
		if !f.decided && inFlight(row) {
			// An earlier try may have requested it, and nobody has heard what became of that.
			if e.Driver.Nodes.Homes.Of(swap.SuccessorService).State == homes.Nodes {
				requested, known := e.Driver.RequestedAtNodes(ctx, swap.SuccessorService, row.ID)
				if !known {
					e.nodesWaitBegins(ctx, row, swap.SuccessorService)
					return false
				}
				if requested {
					return e.adoptInSwap(ctx, row, *swap)
				}
			}
		}
		status := f.status
		if status == "ROLLED_BACK" {
			status = "FAILED" // it is the rename that failed
		}
		if err := domain.InTx(ctx, e.Pool, func(tx pgx.Tx) error {
			tq := store.New(tx)
			if row.Status == "QUEUED" { // it does not wait for another try
				if err := tq.UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{ID: row.ID, Status: "STARTING", Detail: row.Detail}); err != nil {
					return err
				}
			}
			return tq.FailRenameSwap(ctx, store.FailRenameSwapParams{
				DeploymentID: row.ID, FailedStatus: &status, FailedDetail: f.detail, FailedEvent: f.event, FailedInterrupted: f.interrupted,
			})
		}); err != nil {
			return unread("why it failed could not be stored", err)
		}
		if swap, err = e.swapOf(ctx, row.ID); err != nil || swap == nil || swap.FailedStatus == nil {
			return unread("why it failed could not be read", err)
		}
	}

	sentence, known := e.undoSwap(ctx, row, *swap, f.cert)
	if !known || stopping(ctx) {
		return false
	}
	return e.settleFailure(ctx, e.failureOf(ctx, row, *swap, sentence), fin)
}

// adoptInSwap waits for the result of a successor that nodes-control was asked for, and settles its row by that.
func (e *Engine) adoptInSwap(ctx context.Context, row store.PdDeployment, swap store.PdRenameSwap) (done bool) {
	if row.Status == "QUEUED" {
		if err := store.New(e.Pool).UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{ID: row.ID, Status: "STARTING", Detail: row.Detail}); err != nil {
			return false
		}
		row.Status = "STARTING"
	}
	a := e.rowSpec(ctx, row)
	a.spec.ServiceName = swap.SuccessorService
	e.settleAdopted(ctx, a, e.resultOnce(ctx, row.ID, a.spec, e.resumeTimeout(ctx, swap.SuccessorService)))
	return true
}

// undoSwap brings the predecessor of a failed rename back, and says in one sentence what became of it. known is false
// while that is not known. It can be called again at any time, also by another process: what is on its way is not
// requested twice, and what was not stopped is left alone.
//
// First the successor, which holds the ports, the volumes and the old address:
//
//	was there before the swap    it is left alone
//	was not there                it is removed; until that is confirmed nothing else happens
//
// Then the predecessor, by swarm.Driver.ReturnOf:
//
//	ReturnOpen                   it is requested, and its result is waited for
//	ReturnEnding                 the end of its removal is waited for, then as ReturnOpen
//	ReturnAsked, ReturnFailed    only its result is waited for
//	ReturnStays, ReturnLater     nothing
//
// A refusal of the restore is final, but not for want of room on the node, and one of the certificate only after
// RedeployRetryDeadline. A result is waited for once, and then only asked for.
func (e *Engine) undoSwap(ctx context.Context, row store.PdDeployment, swap store.PdRenameSwap, cert *swarm.ResourceBinding) (sentence string, known bool) {
	pred := swap.Predecessor
	unknown := func(err error) (string, bool) {
		if !stopping(ctx) {
			e.nodesWaitBegins(ctx, row, swap.PredecessorService)
			e.log().Warn("a rename failed, and it is not known yet whether its predecessor is back; it is asked again", "application", swap.Successor, "predecessor", pred, "deployment", row.ID, "error", err)
		}
		return "", false
	}
	notDone := func(why string) (string, bool) {
		return "the successor did not go live, and its predecessor " + pred + " " + why, true
	}
	q := store.New(e.Pool)
	tier, err := q.GetEnvironmentByID(ctx, swap.EnvironmentID)
	if errors.Is(err, pgx.ErrNoRows) {
		return notDone("was not put back, since the environment is gone")
	} else if err != nil {
		return unknown(err)
	}

	if !swap.SuccessorWasThere {
		if err := e.Driver.RemoveService(ctx, swap.SuccessorService); err != nil {
			return unknown(fmt.Errorf("the failed successor %s is not removed: %w", swap.SuccessorService, err))
		}
	}

	rows, err := q.ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{ApplicationName: pred, EnvironmentID: &swap.EnvironmentID})
	if err != nil {
		return unknown(err)
	}
	i := slices.IndexFunc(rows, func(d store.PdDeployment) bool { return d.ID == swap.PredecessorDeployment })
	if slices.ContainsFunc(rows, func(d store.PdDeployment) bool { return i >= 0 && isLater(d, rows[i]) && ran(d) }) {
		return notDone("has another deployment by now, so it was not restored")
	}
	if i < 0 || rows[i].Status == "DECOMMISSIONED" {
		return notDone("was retired meanwhile, so it was not restored")
	}
	last := rows[i]
	rowDesc := last.ID + " (" + deref(last.Version) + ")"

	how, err := e.Driver.ReturnOf(ctx, swap.PredecessorService, swap.PredecessorNodesID, last.ID)
	if err != nil {
		return unknown(err)
	}
	if how == swarm.ReturnEnding {
		if err := e.Driver.RemoveService(ctx, swap.PredecessorService); err != nil {
			return unknown(fmt.Errorf("the predecessor %s is still being removed: %w", swap.PredecessorService, err))
		}
		how = swarm.ReturnOpen
	}
	switch how {
	case swarm.ReturnStays:
		return notDone("was not stopped and runs on; the rename is not cut over")
	case swarm.ReturnLater:
		return notDone("has another deployment by now, so it was not restored")
	}

	const stopped = "the successor did not go live after its predecessor "
	var conv swarm.ConvergeResult
	did := "was put back already, from"
	if how == swarm.ReturnOpen {
		refused := func(err error) (string, bool) {
			e.log().Error(fmt.Sprintf("Rename cutover %s -> %s failed and %s could NOT be restored: %v", pred, swap.Successor, pred, err))
			return stopped + pred + " was stopped for it, and restoring " + pred + " from its last ACTIVE deployment " + rowDesc +
				" was refused — " + pred + " is NOT serving: " + err.Error(), true
		}
		restored, err := e.predecessorSpec(ctx, tier, row, swap, last, cert)
		if errors.Is(err, errSpecUnrecoverable) {
			e.certRefusedAt.Delete(row.ID)
			return refused(err)
		}
		if errors.Is(err, errNoCertificate) && !stopping(ctx) {
			first, _ := e.certRefusedAt.LoadOrStore(row.ID, time.Now())
			if time.Since(first.(time.Time)) > RedeployRetryDeadline {
				e.certRefusedAt.Delete(row.ID)
				// Its clients reach it by TLS only, so without a certificate it would not serve either.
				return refused(err)
			}
		} else if !stopping(ctx) {
			e.certRefusedAt.Delete(row.ID)
		}
		if err != nil {
			return unknown(fmt.Errorf("what its predecessor needs could not be read: %w", err))
		}
		e.Driver.RanIn(swap.PredecessorService, swap.PredecessorSwarm)
		if _, err := e.Driver.Apply(ctx, restored); err != nil && (swarm.Undecided(err) || stopping(ctx) || nodescontrol.Is(err, nodescontrol.CodeNoSpace)) {
			// It had room before the stop: the memory of the successor may still count, or another service took it.
			return unknown(err)
		} else if err != nil {
			return refused(err)
		}
		did = "was restored from"
		conv = e.resultOnce(ctx, row.ID, restored, e.convergeTimeout(spec.Spec{UpdateOrder: restored.UpdateOrder, StopGracePeriod: restored.StopGracePeriod}))
	} else {
		// Only so that the values are known that a result must not show.
		bindings, env, secret, err := e.handedToPredecessor(ctx, tier, swap)
		if err != nil {
			return unknown(err)
		}
		conv = e.resultOnce(ctx, row.ID, swarm.ServiceSpec{
			ServiceName: swap.PredecessorService, ApplicationName: pred, DeploymentID: last.ID, Resources: bindings, ExtraEnv: env, SecretEnvKeys: secret,
		}, e.resumeTimeout(ctx, swap.PredecessorService))
	}
	if conv.Status == swarm.ConvergeUnknown || stopping(ctx) {
		return unknown(errors.New(cmp.Or(firstLineOf(conv.Event), "it has no result")))
	}
	serves := " and serves under its own name again"
	if conv.Status != swarm.ConvergeHealthy {
		serves = ""
		if did == "was restored from" {
			serves = ", though it has not converged yet: " + firstLineOf(conv.Event)
		} else {
			did = "was put back already, though it has not converged yet: " + firstLineOf(conv.Event) + ", from"
		}
	}
	e.log().Warn(fmt.Sprintf("Rename cutover %s -> %s failed; %s %s %s", pred, swap.Successor, pred, did, rowDesc), "serves", conv.Status == swarm.ConvergeHealthy)
	return stopped + pred + " was stopped for it, so " + pred + " " + did + " its last ACTIVE deployment " + rowDesc + serves + "; the rename is not cut over", true
}

// handedToPredecessor are the claims and the settings that a predecessor is handed when it is put back.
func (e *Engine) handedToPredecessor(ctx context.Context, tier store.PdEnvironment, swap store.PdRenameSwap) (bindings []swarm.ResourceBinding, env map[string]string, secret []string, err error) {
	if e.Resources != nil {
		// Its own ones first. A database whose claim moved to the successor has the same role and password there.
		seen := map[string]bool{}
		for _, app := range []string{swap.Predecessor, swap.Successor} {
			recorded, err := e.Resources.RecordedBindings(ctx, app, tier.Name)
			if err != nil {
				return nil, nil, nil, err
			}
			for _, b := range recorded {
				if !seen[b.Name] {
					seen[b.Name] = true
					bindings = append(bindings, b)
				}
			}
		}
	}
	// Every stored one: the successor's file does not say what the predecessor reads.
	rows, err := store.New(e.Pool).ListSettings(ctx, store.ListSettingsParams{Column1: swap.Predecessor, Column2: tier.Name})
	if err != nil {
		return nil, nil, nil, err
	}
	env = map[string]string{}
	for _, s := range rows {
		env[s.SettingKey] = s.Value
		if s.Secret {
			secret = append(secret, s.SettingKey)
		}
	}
	return bindings, env, secret, nil
}

// errSpecUnrecoverable marks that neither the successor nor the predecessor has a stored definition or a
// released version on record, so no retry can recover a specification.
var errSpecUnrecoverable = errors.New("neither deployment has a stored definition or released version")

// swapSpec is the definition that the deployment in charge of a swap began with, falling back to the
// predecessor's own definition when the deployment in charge has no row or stored definition.
func (e *Engine) swapSpec(ctx context.Context, row, last store.PdDeployment) (s spec.Spec, err error) {
	q := store.New(e.Pool)
	stored, err := q.GetPreparedSpec(ctx, row.ID)
	if err == nil {
		return s, json.Unmarshal(stored.Spec, &s)
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return s, err
	}
	if deref(row.Version) != "" {
		readCtx, cancel := context.WithTimeout(ctx, restorePlanTimeout)
		defer cancel()
		s, _, _, err = e.declaredBy(readCtx, row)
		return s, err
	}
	stored, err = q.GetPreparedSpec(ctx, last.ID)
	if err == nil {
		return s, json.Unmarshal(stored.Spec, &s)
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return s, err
	}
	if deref(last.Version) == "" {
		return s, errSpecUnrecoverable
	}
	readCtx, cancel := context.WithTimeout(ctx, restorePlanTimeout)
	defer cancel()
	s, _, _, err = e.declaredBy(readCtx, last)
	return s, err
}

// errNoCertificate marks that qits-certificates has refused a certificate, and was reached.
var errNoCertificate = errors.New("the certificate was refused")

// predecessorImage is the image name of the predecessor's own definition, or else of the successor's, s. Without image: it
// is the application's name.
func (e *Engine) predecessorImage(ctx context.Context, swap store.PdRenameSwap, s spec.Spec) (string, error) {
	switch stored, err := store.New(e.Pool).GetPreparedSpec(ctx, swap.PredecessorDeployment); {
	case err == nil:
		s = spec.Spec{}
		if err := json.Unmarshal(stored.Spec, &s); err != nil {
			return "", err
		}
	case !errors.Is(err, pgx.ErrNoRows): // it was deployed before definitions were stored
		return "", err
	}
	return cmp.Or(s.Image, swap.Predecessor), nil
}

// predecessorSpec is the predecessor's service as its deployment last ran it: that row's image, under its own name and
// address, on the claims as they now stand. What the row cannot say is taken from the successor's definition, which is
// the same repository one release later. cert is the certificate that the successor was handed, nil when this process does
// not have it. After an error the predecessor is not to be requested, as it would lack something.
func (e *Engine) predecessorSpec(ctx context.Context, tier store.PdEnvironment, row store.PdDeployment, swap store.PdRenameSwap, last store.PdDeployment, cert *swarm.ResourceBinding) (swarm.ServiceSpec, error) {
	pred := swap.Predecessor
	s, err := e.swapSpec(ctx, row, last)
	if err != nil {
		return swarm.ServiceSpec{}, fmt.Errorf("the definition of %s: %w", swap.Successor, err)
	}
	bindings, extraEnv, secretKeys, err := e.handedToPredecessor(ctx, tier, swap)
	if err != nil {
		return swarm.ServiceSpec{}, err
	}
	image, err := e.predecessorImage(ctx, swap, s)
	if err != nil {
		return swarm.ServiceSpec{}, fmt.Errorf("the image of %s: %w", pred, err)
	}
	access := swarm.AccessShape{
		Ingress:           s.Ingress,
		TLS:               s.TLS,
		PublicName:        s.PublicName,
		DNSResolver:       s.DNSResolver,
		CertificateReload: s.CertificateReload,
	}
	var certSerial string
	if e.Certs != nil && s.TLS != spec.TLSNone {
		projectRow := row
		if deref(row.Version) == "" {
			projectRow = last
		}
		project, err := e.projectOfRow(ctx, projectRow)
		if err != nil {
			return swarm.ServiceSpec{}, err
		}
		access.ServedHosts = e.Certs.ServedHosts(project, tier.Name, deref(last.BrowserHost))
		if cert == nil {
			cert, certSerial, err = e.Certs.ForRename(ctx, pred, swap.Successor, swap.PredecessorService, s.TLS, access.ServedHosts)
			if err != nil && !domain.IsNotReached(err) {
				err = fmt.Errorf("%w: %w", errNoCertificate, err)
			}
			if err != nil {
				return swarm.ServiceSpec{}, err
			}
		}
		if cert != nil {
			if certSerial == "" {
				certSerial = cert.Values["SERIAL"]
			}
			bindings = append(bindings, *cert)
		}
	}
	var projectSlug, component string
	if hasPrivateVolumes(s.Volumes) {
		projectRow := row
		if deref(row.Version) == "" {
			projectRow = last
		}
		if proj, pErr := e.projectOfRow(ctx, projectRow); pErr == nil {
			projectSlug = proj.Slug
			repoID := e.repositoryOf(ctx, last.ID)
			component = e.resolveComponent(ctx, proj.Slug, repoID, e.repoNameOfDeployment(ctx, last.ID))
		}
	}
	return swarm.ServiceSpec{
		PutsBack:             true,
		ServiceName:          swap.PredecessorService,
		EnvironmentID:        tier.ID,
		EnvironmentName:      tier.Name,
		ApplicationID:        domain.ApplicationKeyOf(&tier.ID, pred),
		ApplicationName:      pred,
		DeploymentID:         last.ID,
		RepositoryID:         e.repositoryOf(ctx, last.ID),
		ProjectSlug:          projectSlug,
		Component:            component,
		CommitSha:            deref(last.CommitSha),
		ImageRef:             e.imageRef(image, deref(last.Version)),
		AvailableOnEnv:       s.AvailableOnEnv,
		Exposure:             s.Exposure,
		PlacementNetwork:     placementOf(s.Exposure),
		Aliases:              []string{swap.PredecessorService},
		HealthPath:           resolveHealthPath(pred, s),
		HealthCmd:            s.HealthCmd,
		UpdateOrder:          s.UpdateOrder,
		PublishMode:          s.PublishMode,
		Replicas:             s.Replicas,
		StopGracePeriod:      s.StopGracePeriod,
		Memory:               s.Memory,
		CapAdd:               s.CapAdd,
		Sysctls:              s.Sysctls,
		Volumes:              s.Volumes,
		PrivateVolumeSources: e.Driver.ResolvePredecessorVolumeSources(ctx, swap.PredecessorService, pred, projectSlug, component, s.Volumes),
		Binds:                s.Binds,
		Publishes:            s.Publishes,
		Routing:              routingOfRow(last),
		Access:               access,
		CertificateSerial:    certSerial,
		Resources:            bindings,
		ExtraEnv:             extraEnv,
		SecretEnvKeys:        secretKeys,
	}, nil
}

// sweepSwaps goes on with every swap that nobody is at work on: the tables did not answer when a process
// started, or something else than failSwap has settled the deployment in charge. The worker runs it.
func (e *Engine) sweepSwaps(ctx context.Context) {
	q := store.New(e.Pool)
	swaps, err := q.ListRenameSwaps(ctx)
	if err != nil || e.Driver == nil {
		return // the next pass
	}
	for _, swap := range swaps {
		if stopping(ctx) {
			return
		}
		row, err := q.GetDeploymentByID(ctx, swap.DeploymentID)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		if err != nil {
			row = lostRow(swap)
		}
		if inFlight(row) {
			if !e.atWorkOn(row.ID) {
				var left leftRows
				e.sweepRow(ctx, row, &left)
				e.resume(ctx, left)
			}
			continue
		}
		if ran(row) && row.Status != "DECOMMISSIONED" {
			_ = q.DropRenameSwap(ctx, swap.DeploymentID)
			continue
		}
		if e.atWorkOn(swap.DeploymentID) {
			continue
		}
		place, err := q.ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{ApplicationName: swap.Successor, EnvironmentID: &swap.EnvironmentID})
		if err != nil || slices.ContainsFunc(place, func(d store.PdDeployment) bool { return isLater(d, row) && inFlight(d) }) {
			continue // that one takes the swap over, or fails
		}
		why := "[the deployment ended before the rename was settled]"
		e.failSwap(ctx, failedDeployment{row: row, status: "FAILED", detail: why, event: why, decided: true}, settlingTime())
	}
}

// atWorkOn reports whether this process goes on with a deployment by itself.
func (e *Engine) atWorkOn(depID string) bool {
	e.retryMu.Lock()
	defer e.retryMu.Unlock()
	_, held := e.heldRedeploys[depID]
	_, pending := e.pendingSettlements[depID]
	return held || pending
}

// swapping reports whether the predecessor of a rename may be stopped already, so that a try must not fail for want of an
// answer.
func swapping(r *renameCutover) bool { return r != nil && r.swap != nil }
