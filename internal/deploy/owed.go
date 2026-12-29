package deploy

// What a release is owed (qits-5107). A release taken off the bus, or asked for by hand, is owed until,
// for each designated environment, a request of its application and of each variant it declares is on
// record: deployed, held, refused or failed. finish reads that back before it settles the release. Until
// then the release is held in this process, tried again by RetrySpecReads, and its row stays unsettled
// for the next process, whose OwedReleaseSweep takes it up.
//
// A release asked for by hand (an ask, qits-5297) is deployed whatever is on record for its version. So
// it is judged by its own rows only, which name it as their owed_id.
//
// Nothing is deployed twice: what is on record is left out of every later attempt, and a request
// whose storing gave an error is stored again under the same ids, so that it is found if it was
// stored after all.
//
// An attempt is counted before it runs and uncounted when it ends in a wait or in this process being
// stopped. What stays counted is an attempt that ended the process, one that postgres refused to
// store for what it says, and one that was stopped while it deployed again what a restart had
// interrupted. After MaxOwedAttempts of those the release is given up, which is recorded as its failure.

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// place is where one application of a release goes. The variant is "" for the main application.
type place struct{ variant, environment string }

// storing is the request of a place that is not known to be stored, or whose deployment has not begun.
type storing struct {
	requestID, deploymentID string
	tried                   bool // an earlier try may have stored it without an answer
	stored, queued          bool
	waited                  bool // the deployment row exists: it said that the release waits
}

// releaseState is what this process knows of a release. It goes with the release through its retries.
type releaseState struct {
	done     map[place]bool // stored by this process
	open     map[place]*storing
	holds    map[place]string                 // why a person must approve it, although the release asks for no hold
	recorded []store.ListRequestsOfReleaseRow // read from the tables, for an owed release

	replayed   bool // an earlier process had it
	again      bool // restarts interrupted all its deployments, and those are deployed again
	redeployed bool // one of them was
	counted    bool // an attempt is counted and not uncounted
	settled    bool
	trouble    error  // why this attempt counts as failed
	gaveUp     string // why it is not tried any more, while the record of that is missing
	said       string // the reason to wait that was logged last
}

func (st *releaseState) declined() bool {
	return slices.ContainsFunc(st.recorded, func(r store.ListRequestsOfReleaseRow) bool { return r.Own && r.Declined })
}

// isDone reports whether nothing is left to do for a place. A person's no to a held release is one to
// all of it.
func (st *releaseState) isDone(p place) bool {
	if st.open[p] != nil {
		return st.declined()
	}
	return st.done[p] || st.declined() || slices.ContainsFunc(st.recorded, func(r store.ListRequestsOfReleaseRow) bool {
		// A request without an environment was refused when there was none.
		return deref(r.Variant) == p.variant && (r.EnvironmentID == nil || *r.EnvironmentID == p.environment) && !(st.again && r.Interrupted)
	})
}

// left are the environments in which a variant, or the main application for "", is still to be done.
func (st *releaseState) left(variant string, tiers []store.PdEnvironment) []store.PdEnvironment {
	var out []store.PdEnvironment
	for _, t := range tiers {
		if !st.isDone(place{variant, t.ID}) {
			out = append(out, t)
		}
	}
	return out
}

// main is the application a release was recorded under, and the variants its request declares.
func (st *releaseState) main() (application string, variants []string) {
	for _, r := range st.recorded {
		if r.Variant != nil || !r.Own {
			continue
		}
		application = cmp.Or(application, r.ApplicationName)
		if variants == nil && deref(r.DeclaredVariants) != "" {
			variants = strings.Split(*r.DeclaredVariants, ",")
		}
	}
	return application, variants
}

func (st *releaseState) variantsLeft(tiers []store.PdEnvironment) []string {
	_, declared := st.main()
	return slices.DeleteFunc(declared, func(v string) bool { return len(st.left(v, tiers)) == 0 })
}

// opened is the place's request that is being stored, with the same ids at every try.
func (st *releaseState) opened(p place) *storing {
	if st.open[p] == nil {
		if st.open == nil {
			st.open = map[place]*storing{}
		}
		st.open[p] = &storing{requestID: ids.New().String(), deploymentID: ids.New().String()}
	}
	return st.open[p]
}

func (st *releaseState) holdFor(p place, why string) {
	if st.holds == nil {
		st.holds = map[place]string{}
	}
	st.holds[p] = why
}

func (st *releaseState) finished(p place) {
	if st.done == nil {
		st.done = map[place]bool{}
	}
	st.done[p] = true
	delete(st.open, p)
}

// readRecorded reads what is on record for an owed release: for an ask, what it requested itself, and
// for a release of the bus, every request of its version. One that is not owed is what a restart
// interrupted, and deployAgain has read its record.
func (e *Engine) readRecorded(ctx context.Context, in ReleaseInput) error {
	if in.OwedID == "" {
		return nil
	}
	if in.askID() != nil {
		rows, err := store.New(e.Pool).ListRequestsOfAsk(ctx, in.OwedID)
		if err == nil {
			in.state.recorded = make([]store.ListRequestsOfReleaseRow, len(rows))
			for i, r := range rows {
				in.state.recorded[i] = store.ListRequestsOfReleaseRow(r)
			}
		}
		return err
	}
	rows, err := store.New(e.Pool).ListRequestsOfRelease(ctx, store.ListRequestsOfReleaseParams{
		RepoID: in.Repo.RepoID, PackageName: in.PackageName, Version: in.Version, ApplicationName: in.ApplicationName,
	})
	if err == nil {
		in.state.recorded = rows
	}
	return err
}

// permanent reports whether postgres refused a statement for what it says, so that the same one is
// refused again. Any other error is a database that cannot answer now.
func permanent(err error) bool {
	var refused *pgconn.PgError
	return errors.As(err, &refused) && (strings.HasPrefix(refused.Code, "22") || strings.HasPrefix(refused.Code, "23"))
}

// attempt runs work for a release and settles the release if nothing is left to do.
func (e *Engine) attempt(ctx context.Context, in ReleaseInput, work func(ReleaseInput)) {
	if in.state == nil {
		in.state = &releaseState{}
	}
	if stopping(ctx) || !e.begin(ctx, in) {
		return
	}
	work(in)
	e.finish(ctx, in)
}

// begin counts an attempt of an owed release, and gives the release up when it had all of them.
func (e *Engine) begin(ctx context.Context, in ReleaseInput) bool {
	st := in.state
	st.trouble = nil
	if st.gaveUp != "" {
		var held map[string]string
		if hold := e.holdOf(in); hold != nil {
			held = hold.heldRows
		}
		e.giveUp(ctx, in, held, st.gaveUp)
		return false
	}
	if in.OwedID == "" {
		return true
	}
	if st.counted {
		return true
	}
	row, err := store.New(e.Pool).BeginOwedAttempt(ctx, in.OwedID)
	switch {
	case errors.Is(err, pgx.ErrNoRows): // settled
		e.dropHold(in)
		return false
	case err != nil:
		e.wait(ctx, in, nil, "its attempt could not be recorded: "+err.Error())
		return false
	case row.Attempts > MaxOwedAttempts:
		why := fmt.Sprintf("the deployer ended %d times while it deployed this release", MaxOwedAttempts)
		if row.Detail != nil {
			why = fmt.Sprintf("%d attempts failed, the last one because %s", MaxOwedAttempts, *row.Detail)
		}
		e.giveUp(ctx, in, nil, why)
		return false
	}
	st.counted = true
	return true
}

// finish settles an owed release once everything of it is on record. A process that is being stopped
// settles nothing.
func (e *Engine) finish(ctx context.Context, in ReleaseInput) {
	st := in.state
	if in.OwedID == "" || st.settled || st.gaveUp != "" {
		return
	}
	if stopping(ctx) {
		if !st.redeployed {
			e.uncount(ctx, in)
		}
		return
	}
	if e.holdOf(in) == nil {
		missing, err := e.unrecorded(ctx, in)
		switch {
		case err != nil:
			e.wait(ctx, in, nil, "what is on record for it could not be read: "+err.Error())
		case missing != "":
			st.trouble = errors.New("nothing was recorded for " + missing)
			e.wait(ctx, in, nil, st.trouble.Error())
		default:
			if err := e.settle(ctx, in, "DISCHARGED", nil); err == nil {
				return
			}
			e.wait(ctx, in, nil, "it could not be settled")
		}
	}
	if st.trouble != nil {
		detail := st.trouble.Error()
		_ = store.New(e.Pool).ExplainOwedAttempt(ctx, store.ExplainOwedAttemptParams{ID: in.OwedID, Detail: &detail})
		st.counted = false // the next attempt is counted again
		return
	}
	e.uncount(ctx, in)
}

// uncount takes back an attempt that ended in a wait. While that cannot be written, the next attempt of
// this process is not counted instead.
func (e *Engine) uncount(ctx context.Context, in ReleaseInput) {
	if !in.state.counted {
		return
	}
	ctx, done := outlivingStop(ctx)
	defer done()
	if err := store.New(e.Pool).UncountOwedAttempt(ctx, in.OwedID); err == nil {
		in.state.counted = false
	}
}

// unrecorded names something of an owed release that has no request yet, or is "".
func (e *Engine) unrecorded(ctx context.Context, in ReleaseInput) (string, error) {
	tiers, err := e.designatedTiers(ctx)
	if err != nil {
		return "", err
	}
	if len(tiers) == 0 {
		return "", errors.New(noEnvironment)
	}
	if err := e.readRecorded(ctx, in); err != nil {
		return "", err
	}
	if left := in.state.left("", tiers); len(left) > 0 {
		return in.ApplicationName + " in " + left[0].Name, nil
	}
	if variants := in.state.variantsLeft(tiers); len(variants) > 0 {
		return "the variant " + variants[0] + " of " + in.ApplicationName, nil
	}
	return "", nil
}

const noEnvironment = "no environment is designated"

// settle ends what is owed for a release. The rows that say it waits end with it, unless it was
// deployed: they are then older than its deployment, and the next start settles them.
func (e *Engine) settle(ctx context.Context, in ReleaseInput, outcome string, detail *string) error {
	now := time.Now().UTC()
	if err := store.New(e.Pool).SettleOwedRelease(ctx, store.SettleOwedReleaseParams{
		ID: in.OwedID, SettledAt: &now, Outcome: &outcome, Detail: detail,
	}); err != nil {
		e.log().Warn("a release could not be settled; it is tried again", "application", in.ApplicationName, "version", in.Version, "outcome", outcome, "error", err)
		return err
	}
	if in.state != nil {
		in.state.settled = true
	}
	if outcome == "DISCHARGED" {
		return nil
	}
	rows, _ := e.waitingRows(ctx, in) // else the next start settles them
	if in.state != nil {
		for _, o := range in.state.open {
			if o.stored && o.queued { // a deployment that never began
				rows = append(rows, store.PdDeployment{ID: o.deploymentID})
			}
		}
	}
	for _, r := range rows {
		_ = store.New(e.Pool).UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{ID: r.ID, Status: "SUPERSEDED", Detail: r.Detail, FinishedAt: &now})
	}
	return nil
}

// waitingRows are the rows saying that an owed release waits, the oldest first.
func (e *Engine) waitingRows(ctx context.Context, in ReleaseInput) ([]store.PdDeployment, error) {
	owed := cmp.Or(deref(in.askID()), deref(in.CausationID))
	if in.OwedID == "" || owed == "" {
		return nil, nil
	}
	rows, err := store.New(e.Pool).ListHeldSpecDeployments(ctx)
	return slices.DeleteFunc(rows, func(r store.PdDeployment) bool { return waitOf(r) != owed }), err
}

// waitOf is whose wait a row records: the id of its ask, or of the event of its release. An ask can
// have been caused by an event too.
func waitOf(r store.PdDeployment) string { return cmp.Or(deref(r.OwedID), deref(r.CausationID)) }

// giveUp ends a release that is not tried any more: whatever is not on record for it is recorded as
// failed, for that reason. held are the rows by environment that said it waits.
func (e *Engine) giveUp(ctx context.Context, in ReleaseInput, held map[string]string, why string) {
	if stopping(ctx) {
		return
	}
	st := in.state
	why = strings.ReplaceAll(strings.ToValidUTF8(why, "?"), "\x00", "")
	st.gaveUp = why
	notYet := func(err error) {
		e.wait(ctx, in, &specRetry{heldRows: held, firstAt: time.Now().UTC()}, "it is given up, and that could not be recorded: "+err.Error())
	}
	tiers, err := e.designatedTiers(ctx)
	if err == nil && len(tiers) == 0 {
		err = errors.New(noEnvironment)
	}
	if err == nil {
		err = e.readRecorded(ctx, in)
	}
	if err == nil && len(held) == 0 {
		var rows []store.PdDeployment
		rows, err = e.waitingRows(ctx, in)
		held = rowsByEnvironment(rows, in.ApplicationName)
	}
	if err != nil {
		notYet(err)
		return
	}
	detail := "[not deployed: " + why + ". It is given up: release it again to deploy it]"
	for _, t := range st.left("", tiers) {
		if o := st.opened(place{"", t.ID}); !o.tried && held[t.ID] != "" {
			o.deploymentID, o.waited = held[t.ID], true
		}
	}
	mainApp, _ := st.main()
	mainApp = cmp.Or(mainApp, in.ApplicationName)
	recorded := e.refuseInTiers(ctx, in, mainApp, tiers, spec.Defaults(), "", "", detail)
	for _, v := range st.variantsLeft(tiers) {
		name := mainApp + "-" + v
		recorded = e.refuseInTiers(ctx, in, name[:min(len(name), 64)], tiers, spec.Defaults(), "", v, detail) && recorded
	}
	if !recorded {
		notYet(errors.New(requestNotStored))
		return
	}
	if in.OwedID != "" {
		if err := e.settle(ctx, in, "EXHAUSTED", &detail); err != nil {
			notYet(err)
			return
		}
	}
	e.dropHold(in)
	e.log().Error("a release is given up and not deployed", "application", mainApp, "version", in.Version, "reason", why)
}

func rowsByEnvironment(rows []store.PdDeployment, appName string) map[string]string {
	out := map[string]string{}
	for _, r := range rows {
		if env := deref(r.EnvironmentID); r.ApplicationName == appName && out[env] == "" {
			out[env] = r.ID
		}
	}
	return out
}

// ---- the holds: at most one release of the bus waits for each released name, the newest. An ask waits
// beside it in a slot of its own, since neither stands for the other.

// slotOf is the slot of a released name, or that of an ask, which is its id: deployAgain knows an ask by
// the name that its file gives the application.
func slotOf(releasedName string, askID *string) string { return cmp.Or(deref(askID), releasedName) }

func (in ReleaseInput) slot() string { return slotOf(in.ApplicationName, in.askID()) }

func (e *Engine) isHeldOnSpec(slot string) bool {
	e.retryMu.Lock()
	defer e.retryMu.Unlock()
	_, ok := e.specRetries[slot]
	return ok
}

// holdOf is the hold of this very release, or nil.
func (e *Engine) holdOf(in ReleaseInput) *specRetry {
	e.retryMu.Lock()
	defer e.retryMu.Unlock()
	if held := e.specRetries[in.slot()]; held != nil && held.input.OwedID == in.OwedID && held.input.Version == in.Version {
		return held
	}
	return nil
}

func (e *Engine) dropHold(in ReleaseInput) {
	if e.holdOf(in) != nil {
		e.retryMu.Lock()
		delete(e.specRetries, in.slot())
		e.retryMu.Unlock()
	}
}

// outranks reports whether held stays when a release of its slot comes: a newer version does, and an
// owed one when the same version comes from deployAgain.
func (held *specRetry) outranks(in ReleaseInput) bool {
	c := CompareVersions(held.input.Version, in.Version)
	return c > 0 || c == 0 && held.input.OwedID != "" && in.OwedID == ""
}

func (e *Engine) holdOnSpec(r *specRetry) {
	e.retryMu.Lock()
	defer e.retryMu.Unlock()
	if held := e.specRetries[r.input.slot()]; held != nil && held.outranks(r.input) {
		e.log().Warn("a release does not wait, since another one of its name does", "application", r.input.ApplicationName, "version", r.input.Version, "waiting", held.input.Version)
		return
	}
	e.specRetries[r.input.slot()] = r
}

// takeSpecHold ends the hold of a slot for the release that comes now, and returns it if it is the same
// release's.
func (e *Engine) takeSpecHold(ctx context.Context, in ReleaseInput) *specRetry {
	e.retryMu.Lock()
	held := e.specRetries[in.slot()]
	if held == nil || held.outranks(in) {
		e.retryMu.Unlock()
		return nil
	}
	delete(e.specRetries, in.slot())
	e.retryMu.Unlock()
	if held.input.Version != in.Version {
		// Only a release that is owed itself takes the place of an owed one for good.
		if held.input.OwedID != "" && in.OwedID != "" {
			_ = e.settle(ctx, held.input, "SUPERSEDED", nil) // else the next start does
		}
		return nil
	}
	if st := held.input.state; st != nil && st != in.state {
		in.state.done, in.state.open = st.done, st.open
	}
	return held
}

// wait holds a release until the next RetrySpecReads. waited is its hold that was taken, or nil.
func (e *Engine) wait(ctx context.Context, in ReleaseInput, waited *specRetry, why string) {
	if stopping(ctx) {
		return // the owed release stays, and the next process takes it up
	}
	if in.state.said != why {
		in.state.said = why
		e.log().Warn("a release waits", "application", in.ApplicationName, "version", in.Version, "why", why)
	}
	if waited == nil {
		waited = e.holdOf(in)
	}
	if waited == nil {
		waited = &specRetry{firstAt: time.Now().UTC()}
	}
	waited.input = in
	e.holdOnSpec(waited)
}

// unstored is a request that could not be stored.
func (e *Engine) unstored(in ReleaseInput, appName string, err error) {
	if permanent(err) {
		in.state.trouble = fmt.Errorf("the request of %s could not be stored: %w", appName, err)
	}
	e.log().Error("could not store a deployment request; it is tried again", "application", appName, "version", in.Version, "error", err)
}

// recordWaiting records in each tier that an application waits for a file of its release, on one row
// each however long that takes and however often this process is replaced. It returns the rows by
// environment, had included, and when the wait began if an earlier process began it.
func (e *Engine) recordWaiting(ctx context.Context, in ReleaseInput, appName string, tiers []store.PdEnvironment, detail string, had map[string]string) (map[string]string, time.Time) {
	q := store.New(e.Pool)
	rows := map[string]string{}
	var since time.Time
	if in.state.replayed {
		left, _ := e.waitingRows(ctx, in)
		for _, r := range left {
			env := deref(r.EnvironmentID)
			if r.ApplicationName != appName || had[env] != "" || rows[env] != "" {
				continue
			}
			rows[env] = r.ID
			// The wait for the main file and the one for a variant's have a limit each.
			if ofVariant := func(d string) bool { return strings.Contains(d, "(variant ") }; ofVariant(deref(r.Detail)) == ofVariant(detail) && (since.IsZero() || r.CreatedAt.Before(since)) {
				since = r.CreatedAt
			}
			_ = q.UpdateDeploymentDetailOnly(ctx, store.UpdateDeploymentDetailOnlyParams{ID: r.ID, Detail: &detail})
		}
	}
	for env, id := range had {
		rows[env] = id
	}
	now := time.Now().UTC()
	for _, t := range tiers {
		if rows[t.ID] != "" {
			continue
		}
		id := ids.New().String()
		if _, err := q.InsertDeployment(ctx, store.InsertDeploymentParams{
			ID: id, ApplicationName: appName, EnvironmentID: &t.ID,
			RunID: in.RunID, Status: "SPEC_UNREADABLE", Detail: &detail,
			CreatedAt: now, CausationID: in.CausationID, OwedID: in.askID(), Version: &in.Version,
		}); err == nil {
			rows[t.ID] = id
		}
	}
	// After a start the git host may come up later than this service does.
	if earliest := now.Add(restartPatience - SpecRetryDeadline); !since.IsZero() && since.Before(earliest) {
		since = earliest
	}
	return rows, since
}

// RetrySpecReads tries the held releases again, the one that waits longest first.
func (e *Engine) RetrySpecReads(ctx context.Context) {
	e.retryMu.Lock()
	items := make([]*specRetry, 0, len(e.specRetries))
	for _, it := range e.specRetries {
		items = append(items, it)
	}
	e.retryMu.Unlock()
	slices.SortFunc(items, func(a, b *specRetry) int {
		return cmp.Or(a.firstAt.Compare(b.firstAt), cmp.Compare(a.input.ApplicationName, b.input.ApplicationName))
	})
	for _, it := range items {
		if it.input.OwedID != "" {
			outdated, err := e.isOutdated(ctx, it.input, it.input.ApplicationName)
			if err != nil {
				return // postgres does not answer: the next tick asks again
			}
			if outdated {
				if e.settle(ctx, it.input, "SUPERSEDED", nil) == nil {
					e.dropHold(it.input)
				}
				continue
			}
		}
		e.attempt(ctx, it.input, func(in ReleaseInput) {
			if len(it.variants) > 0 {
				e.deployOwedVariants(ctx, in, it.variants, it.variants)
				return
			}
			e.processRelease(ctx, in)
		})
	}
}

// OwedReleaseSweep takes up the releases that an earlier process left owed, and deploys them here and now,
// the oldest first: queued, they would come after every release that arrived meanwhile. All are taken up
// before the first is deployed, whose request would make an ask that came after it look outdated.
func (e *Engine) OwedReleaseSweep(ctx context.Context) {
	orphans, err := store.New(e.Pool).ListOrphanedOwedReleases(ctx, &e.instanceID)
	if err != nil {
		e.log().Warn("the owed releases could not be read; the next sweep does", "error", err)
		return
	}
	newest := map[string]string{}
	for _, o := range orphans {
		if CompareVersions(o.Version, newest[o.ApplicationName]) > 0 {
			newest[o.ApplicationName] = o.Version
		}
	}
	var due []func()
	for _, o := range orphans {
		if stopping(ctx) {
			return
		}
		in := ReleaseInput{
			EventID:                   o.EventID,
			OwedID:                    o.ID,
			RunID:                     o.RunID,
			Repo:                      peers.RepositoryRef{RepoID: deref(o.RepoID), ProjectID: deref(o.ProjectID), RepoName: deref(o.RepoName)},
			ApplicationName:           o.ApplicationName,
			Version:                   o.Version,
			PackageName:               o.PackageName,
			Priority:                  o.Priority,
			DeployHold:                o.DeployHold,
			ReleaseRequestQualifiedID: o.ReleaseRequestQualifiedID,
			CausationID:               o.CausationID,
			Door:                      Door(o.Door),
			state:                     &releaseState{replayed: true},
		}
		if in.askID() == nil && o.Version != newest[o.ApplicationName] {
			_ = e.settle(ctx, in, "SUPERSEDED", nil)
			continue
		}
		deploy, err := e.takeUp(ctx, in)
		if err != nil {
			e.log().Warn("an owed release could not be taken up; the next sweep does", "application", o.ApplicationName, "version", o.Version, "error", err)
		}
		if deploy != nil {
			due = append(due, deploy)
		}
	}
	for _, deploy := range due {
		deploy() // nothing, once this process is being stopped
	}
}

// takeUp settles a release that an earlier process left owed, or makes it owed by this one and returns
// what deploys it. With an error it is left as it was.
func (e *Engine) takeUp(ctx context.Context, in ReleaseInput) (deploy func(), err error) {
	tiers, err := e.designatedTiers(ctx)
	if err != nil {
		return nil, err
	}
	if err := e.readRecorded(ctx, in); err != nil {
		return nil, err
	}
	requested, decided := false, false
	for _, r := range in.state.recorded {
		if r.Variant == nil {
			requested, decided = true, decided || !r.Interrupted
		}
	}
	whole := func(in ReleaseInput) { e.processRelease(ctx, in) }
	if decided {
		mainLeft, variantsLeft := in.state.left("", tiers), in.state.variantsLeft(tiers)
		if len(mainLeft) == 0 && len(variantsLeft) == 0 {
			return nil, e.settle(ctx, in, "ALREADY_REQUESTED", nil)
		}
		outdated, err := e.isOutdated(ctx, in, in.ApplicationName)
		if err != nil {
			return nil, err
		}
		if outdated {
			return nil, e.settle(ctx, in, "SUPERSEDED", nil)
		}
		if len(mainLeft) > 0 {
			return e.owing(ctx, in, whole)
		}
		return e.owing(ctx, in, func(in ReleaseInput) { e.deployOwedVariants(ctx, in, variantsLeft, nil) })
	}
	if requested {
		why := e.unsettledDeployment(ctx, in, tiers)
		if why != "" {
			if e.undecided[in.OwedID] != why {
				e.undecided[in.OwedID] = why
				e.log().Warn("an interrupted release is not deployed again yet", "application", in.ApplicationName, "version", in.Version, "why", why)
			}
			return nil, nil
		}
		delete(e.undecided, in.OwedID)
	}
	in.state.again = requested
	if in.askID() != nil { // it claims no tip: its version is usually known already
		outdated, err := e.isOutdated(ctx, in, in.ApplicationName)
		if err != nil {
			return nil, err
		}
		if outdated {
			return nil, e.settle(ctx, in, "SUPERSEDED", nil)
		}
		return e.owing(ctx, in, whole)
	}
	advance := e.Tips.Claim
	if requested {
		advance = e.Tips.Reclaim
	}
	ok, err := advance(ctx, in.ApplicationName, in.Version)
	if err != nil {
		return nil, err
	}
	if !ok {
		if e.Tips.isClaimed(in.ApplicationName, in.Version) {
			// Its event came again since the sweep read it, and HandleSoftwareRelease deploys it. If that
			// fails, or another release of this version was claimed, a later sweep decides (qits-5570).
			return nil, nil
		}
		return nil, e.settle(ctx, in, "SUPERSEDED", nil)
	}
	deploy, err = e.owing(ctx, in, whole)
	if err != nil {
		e.Tips.Unclaim(in.ApplicationName, in.Version)
	}
	return deploy, err
}

// unsettledDeployment is why an interrupted release must not be deployed again now, or "": docker does not
// say what became of its deployment, or that is starting or live, and the observation records it. The
// deployment was settled as failed only because docker had not answered at the start (qits-5570).
func (e *Engine) unsettledDeployment(ctx context.Context, in ReleaseInput, tiers []store.PdEnvironment) string {
	if e.Driver == nil {
		return ""
	}
	for _, r := range in.state.recorded {
		i := slices.IndexFunc(tiers, func(t store.PdEnvironment) bool { return t.ID == deref(r.EnvironmentID) })
		if !r.Interrupted || i < 0 {
			continue
		}
		service := e.Driver.LiveName(ctx, domain.WireAlias(tiers[i].Name, r.ApplicationName))
		silent := "docker does not say what " + service + " runs"
		info, ok := e.Driver.RunningImage(ctx, service)
		if !ok {
			if e.Driver.ServiceGone(ctx, service) {
				continue
			}
			return silent
		}
		if info.DeploymentID == "" {
			if !imageCarriesTag(info.Image, in.Version) || e.Driver.StillHandStarted(domain.WireAlias(tiers[i].Name, r.ApplicationName)) {
				continue
			}
		} else if row, err := store.New(e.Pool).GetDeploymentByID(ctx, info.DeploymentID); errors.Is(err, pgx.ErrNoRows) {
			continue
		} else if err != nil {
			return "what " + service + " runs could not be read: " + err.Error()
		} else if row.Status != "FAILED" || !row.Interrupted || deref(row.Version) != in.Version {
			continue
		}
		if info.UpdateState == "updating" || e.Driver.ServesDeployment(ctx, swarm.ServiceSpec{ServiceName: service, DeploymentID: info.DeploymentID}) {
			return service + " runs it already, and the observation records that"
		}
		if e.Driver.Observe(ctx, service).Unanswered {
			return silent
		}
	}
	return ""
}

// owing makes a release owed by this process and returns the first attempt at it.
func (e *Engine) owing(ctx context.Context, in ReleaseInput, work func(ReleaseInput)) (attempt func(), err error) {
	if in, err = e.accept(ctx, in); err != nil {
		return nil, err
	}
	return func() { e.attempt(ctx, in, work) }, nil
}
