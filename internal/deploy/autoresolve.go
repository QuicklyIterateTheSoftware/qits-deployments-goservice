package deploy

// A held deployment can wait for something: a release request that is FINALIZED, or a toggle that has a
// stated value (qits-5209). Once that is met the deployment starts by itself, through the same path as an
// approval (Engine.start). It blocks nothing: people start or decline it as before.
//
// An event only says that it is time to look. What decides is always what qits-release or qits-toggles
// answers then. Nothing is polled: a criterion is read when it is set, at the start of this process, when
// an event names it, and again after a read that failed.

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// The states of a criterion. NOT_USED is not stored: a person settled the request first.
const (
	AutoResolveWaiting    = "WAITING"
	AutoResolveMet        = "MET"
	AutoResolveImpossible = "IMPOSSIBLE"
	AutoResolveNotUsed    = "NOT_USED"
)

const (
	// maxFollowed bounds how many successors of a release request are followed.
	maxFollowed = 20
	// The pauses between two looks at a criterion that could not be read, doubled each time.
	firstPause, longestPause = 5 * time.Second, 5 * time.Minute
	// lookPatience bounds the look that a set takes, which goes on when the caller leaves.
	lookPatience = time.Minute
	// everything is, in the schedule, the reading of all criteria at the start.
	everything = ""
)

var (
	reReleaseRequest = regexp.MustCompile(`(?i)^[a-z0-9][a-z0-9-]{0,78}-rr-[0-9]{1,18}$`)
	reToggle         = regexp.MustCompile(`^[a-z][a-z0-9-]{1,62}$`)

	errCriterionChanged = errors.New("the criterion was changed or removed meanwhile")
)

// ToggleReader reads the value of a toggle now; peers.ErrUndeclaredToggle is a slug nobody declares.
type ToggleReader interface {
	Value(ctx context.Context, slug string) (bool, error)
}

// AutoResolveCriterion is what a held deployment is to wait for: a release request, by its qualified id,
// or a toggle and the value it has to have.
type AutoResolveCriterion struct {
	ReleaseRequest string
	Toggle         string
	Value          *bool
}

// AutoResolveDTO is what PdAutoResolveDto is made from.
type AutoResolveDTO struct {
	ReleaseRequest *string    `json:"releaseRequest"`
	ProjectSlug    *string    `json:"releaseRequestProjectSlug"`
	Follows        *string    `json:"follows"`
	Toggle         *string    `json:"toggle"`
	Value          *bool      `json:"value"`
	State          string     `json:"state"`
	Detail         *string    `json:"detail"`
	SetBy          string     `json:"setBy"`
	SetAt          time.Time  `json:"setAt"`
	EndedAt        *time.Time `json:"endedAt"`
}

// ToggleClaim is a held deployment that waits for a toggle.
type ToggleClaim struct {
	Slug            string
	Value           bool
	ApplicationName string
	Version         string
	EnvironmentName *string
}

// AutoResolver keeps the criteria of the held deployments.
type AutoResolver struct {
	Engine *Engine
	// Now and After are the clock; the real one when nil.
	Now   func() time.Time
	After func(time.Duration) <-chan time.Time

	// edges is held while an edge of the graph of circle.go is checked and written, so of two
	// criteria that would close a circle together the second one sees the first. Nothing is asked
	// over HTTP meanwhile. It is enough because this service runs as one instance (update_order:
	// stop-first in .config/qits/deployments.yml): if that ever changes, it has to become a lock in
	// the database.
	edges sync.Mutex

	mu       sync.Mutex
	due      map[string]time.Time // when to look, by request id
	failures map[string]int       // how often the last looks failed
	back     bool                 // held back until the startup sweep has listed what is QUEUED
	wakeUp   chan struct{}
	done     chan struct{} // closed when the keeper has ended; nil when it never began
}

// --- what is asked for ---------------------------------------------------------------------

// Set makes a held deployment wait for c, in place of what it waited for. When that is met already, the
// deployment starts at once. The error is a domain.HTTPError: 400, 404, 409, or 503 when the owner of the
// criterion gave no usable answer; then nothing was changed.
func (a *AutoResolver) Set(ctx context.Context, id string, c AutoResolveCriterion, actor string) (DeploymentRequestDetailResponse, error) {
	none := DeploymentRequestDetailResponse{}
	if err := c.check(); err != nil {
		return none, err
	}
	if strings.TrimSpace(actor) == "" {
		actor = "an operator"
	}
	r, err := store.New(a.Engine.Pool).GetDeploymentRequestByID(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return none, domain.NotFound("No deployment request " + id)
	}
	if err != nil {
		return none, err
	}
	if err := requireHeld(r, "start by itself"); err != nil {
		return none, err
	}
	isTip, err := a.Engine.Tips.IsTip(ctx, r.ApplicationName, r.Version)
	if err != nil {
		return none, err
	}
	if !isTip {
		return none, domain.Conflict(fmt.Sprintf("%s@%s is no longer the newest release of %s, so it will not deploy", r.ApplicationName, r.Version, r.ApplicationName))
	}

	row := store.SetAutoResolveParams{RequestID: id, Revision: ids.New().String(), SetBy: actor, SetAt: a.now().UTC()}
	write := func() error { return a.store(ctx, row) }
	if c.Toggle != "" {
		row.Toggle, row.ToggleValue = &c.Toggle, c.Value
		if _, err := a.toggle(ctx, c.Toggle); errors.Is(err, peers.ErrUndeclaredToggle) {
			return none, domain.BadRequest("No toggle " + c.Toggle + " is declared")
		} else if err != nil {
			return none, domain.ServiceUnavailable(fmt.Sprintf("the toggle %s could not be read, so nothing was changed: %v", c.Toggle, err))
		}
		err = write()
	} else {
		err = a.setReleaseRequest(ctx, r, c.ReleaseRequest, &row, write)
	}
	if err != nil {
		return none, err
	}

	a.forgetFailures(id) // they were of what it waited for before
	// Only now is it certain that no event is missed: one that came before the write found nothing.
	if a.mayStart(id) {
		looking, cancel := context.WithTimeout(context.WithoutCancel(ctx), lookPatience)
		a.look(looking, id)
		cancel()
	}
	a.Engine.HoldIssues.Nudge()
	return a.Engine.GetRequest(ctx, id)
}

// setReleaseRequest checks the release request ref as what r is to wait for, and writes row.
func (a *AutoResolver) setReleaseRequest(ctx context.Context, r store.PdDeploymentRequest, ref string, row *store.SetAutoResolveParams, write func() error) error {
	unread := func(err error) error {
		return domain.ServiceUnavailable(fmt.Sprintf("what %s waits for could not be read, so nothing was changed: %v", ref, err))
	}
	facts := map[string]requestFacts{}
	seen, err := a.readRelease(ctx, ref, facts)
	if err != nil {
		return unread(err)
	}
	if seen.unknown {
		return domain.BadRequest("qits-release knows no release request " + ref)
	}
	row.ReleaseRequest, row.Follows, row.ReleaseRequestProjectSlug = &seen.request, seen.follows, seen.project
	own, target := deref(r.ReleaseRequestQualifiedID), seen.target()
	refuse := func(why string) error {
		return domain.Conflict(fmt.Sprintf("%s@%s cannot wait for %s: %s", r.ApplicationName, r.Version, seen.request, why))
	}
	if own != "" && seen.request == own {
		return refuse(circleText(own, own, nil))
	}
	if seen.impossible != "" && target != own {
		return refuse(seen.impossible)
	}
	circle, err := a.withoutCircle(ctx, own, target, facts, write)
	var missing unreadFacts
	switch {
	case errors.As(err, &missing):
		return unread(missing.error)
	case circle != "":
		if seen.follows != nil {
			circle = seen.request + " was replaced by " + target + "; " + circle
		}
		return refuse("they would wait for each other. " + circle)
	}
	return err
}

// Remove makes a held deployment wait for a person again. Without a criterion it changes nothing.
func (a *AutoResolver) Remove(ctx context.Context, id string) (DeploymentRequestDetailResponse, error) {
	err := a.whileHeld(ctx, id, func(q *store.Queries) error { return q.DeleteAutoResolve(ctx, id) })
	if err != nil {
		return DeploymentRequestDetailResponse{}, err
	}
	a.Engine.HoldIssues.Nudge()
	return a.Engine.GetRequest(ctx, id)
}

// ToggleClaims are the held deployments that wait for a toggle and can still start.
func (a *AutoResolver) ToggleClaims(ctx context.Context) ([]ToggleClaim, error) {
	rows, err := store.New(a.Engine.Pool).ListToggleWaits(ctx)
	if err != nil {
		return nil, err
	}
	out := []ToggleClaim{}
	for _, r := range rows {
		if isTip, err := a.Engine.Tips.IsTip(ctx, r.ApplicationName, r.Version); err != nil {
			return nil, err
		} else if isTip {
			out = append(out, ToggleClaim(r))
		}
	}
	return out, nil
}

func (c AutoResolveCriterion) check() error {
	switch {
	case (c.ReleaseRequest == "") == (c.Toggle == ""):
		return domain.BadRequest("name either a release request or a toggle")
	case c.ReleaseRequest != "" && c.Value != nil:
		return domain.BadRequest("only a toggle has a value")
	case c.ReleaseRequest != "" && !reReleaseRequest.MatchString(c.ReleaseRequest):
		return domain.BadRequest("Invalid release request id: name it like qits-ci-rr-12")
	case c.Toggle != "" && !reToggle.MatchString(c.Toggle):
		return domain.BadRequest("Invalid toggle slug")
	case c.Toggle != "" && c.Value == nil:
		return domain.BadRequest("a toggle needs the value to wait for, true or false")
	}
	return nil
}

func (a *AutoResolver) store(ctx context.Context, row store.SetAutoResolveParams) error {
	return a.whileHeld(ctx, row.RequestID, func(q *store.Queries) error { return q.SetAutoResolve(ctx, row) })
}

// whileHeld writes in a transaction that has the request locked and found it still held. A start takes
// the same lock, so it sees the criterion either before or after the write.
func (a *AutoResolver) whileHeld(ctx context.Context, id string, write func(*store.Queries) error) error {
	return domain.InTx(ctx, a.Engine.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		r, err := q.GetDeploymentRequestByIDForUpdate(ctx, id)
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.NotFound("No deployment request " + id)
		}
		if err != nil {
			return err
		}
		if err := requireHeld(r, "start by itself"); err != nil {
			return err
		}
		return write(q)
	})
}

// --- what the owner says -------------------------------------------------------------------

// sight is what was seen of a criterion.
type sight struct {
	met        bool
	impossible string // why it can never be met
	unknown    bool   // qits-release does not know the request
	// request is its qualified id as qits-release spells it, and follows the one that took its place.
	request string
	follows *string
	// project is the slug of their project, or nil: a request is replaced by one of the same repository.
	project *string
}

// learnProject keeps the project that t names, if it names one.
func (s *sight) learnProject(t peers.ReleaseTarget) {
	if t.ProjectSlug != "" {
		s.project = &t.ProjectSlug
	}
}

// target is the request that counts.
func (s sight) target() string {
	if s.follows != nil {
		return *s.follows
	}
	return s.request
}

// toggle reads a toggle. Without a reader it cannot be read.
func (a *AutoResolver) toggle(ctx context.Context, slug string) (bool, error) {
	if a.Engine.Toggles == nil {
		return false, errors.New("this deployer does not know where qits-toggles is")
	}
	return a.Engine.Toggles.Value(ctx, slug)
}

// fact reads a release request and keeps what a circle can go through.
func (a *AutoResolver) fact(ctx context.Context, ref string, facts map[string]requestFacts) (peers.ReleaseTarget, bool, error) {
	if a.Engine.Release == nil {
		return peers.ReleaseTarget{}, false, errors.New("this deployer does not know where qits-release is")
	}
	t, known, err := a.Engine.Release.Target(ctx, ref)
	if err != nil {
		return t, known, err
	}
	f := requestFacts{known: known, state: t.State, project: t.ProjectSlug, repository: t.RepoName, supersededBy: t.SupersededBy}
	facts[ref] = f
	if known {
		facts[t.QualifiedID] = f
	}
	return t, known, nil
}

// readRelease reads whether the release request ref is FINALIZED, following those that took its place.
func (a *AutoResolver) readRelease(ctx context.Context, ref string, facts map[string]requestFacts) (sight, error) {
	first, known, err := a.fact(ctx, ref, facts)
	if err != nil {
		return sight{}, err
	}
	if !known {
		return sight{request: ref, unknown: true, impossible: "qits-release knows no release request " + ref + " any more"}, nil
	}
	out := sight{request: first.QualifiedID}
	out.learnProject(first)
	at, name := first, "release request "+first.QualifiedID
	for followed := 0; at.State == releaseObsolete && at.SupersededBy != ""; followed++ {
		if followed == maxFollowed {
			out.impossible = fmt.Sprintf("release request %s was replaced more than %d times", first.QualifiedID, maxFollowed)
			return out, nil
		}
		next, known, err := a.fact(ctx, at.SupersededBy, facts)
		if err != nil {
			return sight{}, err
		}
		if !known {
			break // it stays OBSOLETE, with nothing to follow
		}
		at = next
		out.follows = &next.QualifiedID
		out.learnProject(next)
		name = "release request " + first.QualifiedID + " was replaced by " + at.QualifiedID + ", which"
	}
	switch at.State {
	case releaseFinalized:
		if out.follows != nil {
			for _, b := range first.Branches {
				if b != "main" && !slices.Contains(at.Branches, b) {
					out.impossible = name + " was released without its branch " + b
					return out, nil
				}
			}
		}
		out.met = true
	case releaseWithdrawn:
		out.impossible = name + " was withdrawn"
	case releaseObsolete:
		out.impossible = name + " is obsolete, and no other one took its place"
	}
	return out, nil
}

// --- circles -------------------------------------------------------------------------------

// unreadFacts is that a release request, which others wait for, could not be read.
type unreadFacts struct{ error }

// withoutCircle runs write unless own, the release request of the deployment that is to wait, would then
// wait for itself through target; it answers that circle in words. Between the check and the end of the
// write nothing else adds an edge.
func (a *AutoResolver) withoutCircle(ctx context.Context, own, target string, facts map[string]requestFacts, write func() error) (string, error) {
	for {
		text, missing, err := a.tryWithoutCircle(ctx, own, target, facts, write)
		if missing == "" {
			return text, err
		}
		if _, _, err := a.fact(ctx, missing, facts); err != nil {
			return "", unreadFacts{err}
		}
	}
}

func (a *AutoResolver) tryWithoutCircle(ctx context.Context, own, target string, facts map[string]requestFacts, write func() error) (text, missing string, _ error) {
	a.edges.Lock()
	defer a.edges.Unlock()
	if own != "" { // else no release request can wait for it
		held, err := a.heldRequests(ctx)
		if err != nil {
			return "", "", err
		}
		found, path, missing := circle(held, facts, own, target)
		if missing != "" {
			return "", missing, nil
		}
		if found {
			return circleText(own, target, path), "", nil
		}
	}
	return "", "", write()
}

// heldRequests are the held deployments that a circle can go through: those of a release request that
// can still start.
func (a *AutoResolver) heldRequests(ctx context.Context) ([]heldRequest, error) {
	q := store.New(a.Engine.Pool)
	rows, err := q.ListHeldReleaseRequests(ctx)
	if err != nil {
		return nil, err
	}
	slugs, err := q.ProjectSlugs(ctx)
	if err != nil {
		return nil, err
	}
	repositoryIDs := make([]*string, len(rows))
	for i, r := range rows {
		repositoryIDs[i] = r.RepoID
	}
	repositories, err := q.Repositories(ctx, repositoryIDs...)
	if err != nil {
		return nil, err
	}
	var out []heldRequest
	for _, r := range rows {
		if isTip, err := a.Engine.Tips.IsTip(ctx, r.ApplicationName, r.Version); err != nil {
			return nil, err
		} else if !isTip {
			continue
		}
		project := repositories.ProjectOf(r.RepoID, r.ProjectID)
		slug := slugs[project]
		if slug == "" && !store.IsUUID(project) {
			slug = project
		}
		out = append(out, heldRequest{
			releaseRequest: r.ReleaseRequest, project: slug,
			repository: deref(repositories.NameOf(r.RepoID, r.RepoName)), waitsFor: r.WaitsFor,
		})
	}
	return out, nil
}

// --- looking -------------------------------------------------------------------------------

// look reads the criterion of a request and acts on it. When something could not be read, it is looked
// at again after a pause.
func (a *AutoResolver) look(ctx context.Context, id string) {
	if err := a.evaluate(ctx, id); err != nil {
		if !stopping(ctx) {
			a.Engine.log().Warn("what a held deployment waits for could not be read or acted on; it is looked at again", "request", id, "error", err)
		}
		a.again(id)
		return
	}
	a.forgetFailures(id)
}

func (a *AutoResolver) evaluate(ctx context.Context, id string) error {
	q := store.New(a.Engine.Pool)
	row, err := q.GetWaitingAutoResolve(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil // it was removed, or its deployment is not held any more
	}
	if err != nil {
		return err
	}
	c, r := row.PdAutoResolve, row.PdDeploymentRequest
	if isTip, err := a.Engine.Tips.IsTip(ctx, r.ApplicationName, r.Version); err != nil || !isTip {
		return err // a newer release has taken its place, and it never starts
	}
	facts := map[string]requestFacts{}
	var seen sight
	// explain says on the criterion why this look failed.
	explain := func(err error) error {
		if !stopping(ctx) {
			detail := err.Error()
			_ = q.ExplainAutoResolve(ctx, store.ExplainAutoResolveParams{RequestID: id, Revision: c.Revision, Detail: &detail, ReleaseRequestProjectSlug: seen.project})
		}
		return err
	}

	if c.Toggle != nil {
		value, err := a.toggle(ctx, *c.Toggle)
		switch {
		case errors.Is(err, peers.ErrUndeclaredToggle):
			seen.impossible = "toggle " + *c.Toggle + " is not declared any more"
		case err != nil:
			return explain(fmt.Errorf("toggle %s could not be read: %w", *c.Toggle, err))
		default:
			seen.met = value == *c.ToggleValue
		}
	} else if seen, err = a.readRelease(ctx, *c.ReleaseRequest, facts); err != nil {
		return explain(fmt.Errorf("release request %s could not be read: %w", *c.ReleaseRequest, err))
	}

	switch {
	case seen.impossible != "":
		return a.end(ctx, c, seen, seen.impossible)
	case seen.met:
		return a.startMet(ctx, c, seen, explain)
	}
	// An event of the request that is followed from now on found nothing until this write. So it is
	// looked at once more, and then nothing is left to write.
	note := func() error {
		err := q.NoteAutoResolve(ctx, store.NoteAutoResolveParams{RequestID: id, Revision: c.Revision, Follows: seen.follows, ReleaseRequestProjectSlug: seen.project})
		if err == nil {
			a.plan(id, a.now())
		}
		return err
	}
	if deref(seen.follows) == deref(c.Follows) {
		// A criterion from before the project was stored gets it with its first look.
		if c.Detail == nil && (seen.project == nil || deref(seen.project) == deref(c.ReleaseRequestProjectSlug)) {
			return nil
		}
		return note()
	}
	// It waits for another request now, and that can close a circle. This criterion ends then. It is no
	// edge any more, so the others of the circle go on waiting, and one issue is filed.
	circle, err := a.withoutCircle(ctx, deref(r.ReleaseRequestQualifiedID), seen.target(), facts, note)
	if circle != "" {
		return a.end(ctx, c, seen, fmt.Sprintf("release request %s was replaced by %s, and they would wait for each other. %s", seen.request, seen.target(), circle))
	}
	var missing unreadFacts
	if errors.As(err, &missing) {
		return explain(fmt.Errorf("what release request %s waits for could not be read: %w", seen.target(), missing.error))
	}
	return err
}

// end settles a criterion that can never be met. Only a person changes that.
func (a *AutoResolver) end(ctx context.Context, c store.PdAutoResolve, seen sight, why string) error {
	now := a.now().UTC()
	ended, err := store.New(a.Engine.Pool).EndAutoResolve(ctx, store.EndAutoResolveParams{
		RequestID: c.RequestID, Revision: c.Revision, Follows: seen.follows, Detail: &why, EndedAt: &now, ReleaseRequestProjectSlug: seen.project,
	})
	if err == nil && ended > 0 {
		a.Engine.HoldIssues.Nudge()
	}
	return err
}

// startMet starts the deployment, unless somebody else did or the criterion changed since it was read.
func (a *AutoResolver) startMet(ctx context.Context, c store.PdAutoResolve, seen sight, explain func(error) error) error {
	if stopping(ctx) {
		return ctx.Err()
	}
	met := metText(c, seen.follows)
	ctx, done := outlivingStop(ctx)
	defer done()
	now := a.now().UTC()
	run, why, err := a.Engine.start(ctx, c.RequestID, starter{
		by: "auto-resolve (" + strings.TrimSuffix(criterionText(c), " is FINALIZED") + ")", detail: "started by itself: " + met,
		criterion: func(ctx context.Context, tx *store.Queries) error {
			n, err := tx.MeetAutoResolve(ctx, store.MeetAutoResolveParams{RequestID: c.RequestID, Revision: c.Revision, Follows: seen.follows, EndedAt: &now, ReleaseRequestProjectSlug: seen.project})
			if err == nil && n == 0 {
				err = errCriterionChanged
			}
			return err
		},
	})
	if err == nil {
		run()
		return nil
	}
	switch why {
	case refusedSettled, refusedSuperseded:
		return nil
	case refusedForGood:
		return a.end(ctx, c, seen, "it "+strings.TrimPrefix(err.Error(), "The deployment request "+c.RequestID+" "))
	}
	return explain(fmt.Errorf("%s, but it could not be started: %w", met, err))
}

// criterionText is what the criterion waits for: "release request qits-rr-1 is FINALIZED", "toggle
// new-ui is true".
func criterionText(c store.PdAutoResolve) string {
	if c.Toggle != nil {
		return fmt.Sprintf("toggle %s is %t", *c.Toggle, *c.ToggleValue)
	}
	return "release request " + deref(c.ReleaseRequest) + " is FINALIZED"
}

// metText is criterionText of a criterion that is met.
func metText(c store.PdAutoResolve, follows *string) string {
	if follows == nil {
		return criterionText(c)
	}
	return "release request " + deref(c.ReleaseRequest) + " was replaced by " + *follows + ", which is FINALIZED"
}

// --- when to look --------------------------------------------------------------------------

// ReleaseRequestChanged says that a release request may be in another state (bus.CriteriaReceiver). It
// only plans a look at what waits for it. The error is the database's.
func (a *AutoResolver) ReleaseRequestChanged(ctx context.Context, qualifiedID string) error {
	return a.lookAtThose(ctx, store.ListWaitingAutoResolvesParams{ReleaseRequest: &qualifiedID})
}

// ToggleChanged says the same of a toggle.
func (a *AutoResolver) ToggleChanged(ctx context.Context, slug string) error {
	return a.lookAtThose(ctx, store.ListWaitingAutoResolvesParams{Toggle: &slug})
}

func (a *AutoResolver) lookAtThose(ctx context.Context, which store.ListWaitingAutoResolvesParams) error {
	waiting, err := store.New(a.Engine.Pool).ListWaitingAutoResolves(ctx, which)
	if err != nil {
		return err
	}
	for _, id := range waiting {
		a.plan(id, a.now())
	}
	return nil
}

func (a *AutoResolver) now() time.Time {
	if a.Now != nil {
		return a.Now()
	}
	return time.Now()
}

// holdBack keeps every deployment from being started by its criterion until begin.
func (a *AutoResolver) holdBack() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.back = true
}

// begin starts the keeper, which first looks at every criterion: one can have been met while no
// deployer ran.
func (a *AutoResolver) begin(ctx context.Context) {
	done := make(chan struct{})
	a.mu.Lock()
	a.back, a.done = false, done
	a.mu.Unlock()
	a.plan(everything, a.now())
	go func() {
		defer close(done)
		a.run(ctx)
	}()
}

// stopped is closed once the keeper has ended, or when it never began.
func (a *AutoResolver) stopped() <-chan struct{} {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.done == nil {
		never := make(chan struct{})
		close(never)
		return never
	}
	return a.done
}

// mayStart reports whether criteria may start deployments already. If not, a look at id is planned for
// when they may.
func (a *AutoResolver) mayStart(id string) bool {
	a.mu.Lock()
	back := a.back
	a.mu.Unlock()
	if back {
		a.plan(id, a.now())
	}
	return !back
}

// plan sets when to look at a request, and wakes the keeper.
func (a *AutoResolver) plan(id string, at time.Time) {
	a.mu.Lock()
	if a.due == nil {
		a.due = map[string]time.Time{}
	}
	a.due[id] = at
	a.mu.Unlock()
	select {
	case a.wake() <- struct{}{}:
	default:
	}
}

func (a *AutoResolver) wake() chan struct{} {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.wakeUp == nil {
		a.wakeUp = make(chan struct{}, 1)
	}
	return a.wakeUp
}

// again plans the next look after one that failed, unless an event has planned an earlier one.
func (a *AutoResolver) again(id string) {
	a.mu.Lock()
	if a.failures == nil {
		a.failures = map[string]int{}
	}
	pause := longestPause
	if n := a.failures[id]; n < 6 {
		pause = firstPause << n
	}
	a.failures[id]++
	_, planned := a.due[id]
	a.mu.Unlock()
	if !planned {
		a.plan(id, a.now().Add(pause))
	}
}

func (a *AutoResolver) forgetFailures(id string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.failures, id)
}

// next takes the request to look at now, or says when the next one is due: never for the zero time.
func (a *AutoResolver) next() (id string, now bool, at time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for due, when := range a.due {
		if at.IsZero() || when.Before(at) {
			id, at = due, when
		}
	}
	if at.IsZero() || at.After(a.now()) {
		return "", false, at
	}
	delete(a.due, id)
	return id, true, at
}

// lookAtDue looks at every request that is due, and answers when the next one is.
func (a *AutoResolver) lookAtDue(ctx context.Context) time.Time {
	for {
		if stopping(ctx) {
			return time.Time{}
		}
		id, now, at := a.next()
		if !now {
			return at
		}
		if id != everything {
			a.look(ctx, id)
			continue
		}
		if err := a.lookAtThose(ctx, store.ListWaitingAutoResolvesParams{}); err != nil {
			a.Engine.log().Warn("what the held deployments wait for could not be read; it is read again", "error", err)
			a.again(everything)
			continue
		}
		a.forgetFailures(everything)
	}
}

// run is the keeper. Without anything due it sleeps until it is woken.
func (a *AutoResolver) run(ctx context.Context) {
	after := a.After
	if after == nil {
		after = time.After
	}
	for {
		var timer <-chan time.Time
		if at := a.lookAtDue(ctx); !at.IsZero() {
			timer = after(at.Sub(a.now()))
		}
		select {
		case <-ctx.Done():
			return
		case <-a.wake():
		case <-timer:
		}
	}
}

// --- what is shown -------------------------------------------------------------------------

// criteriaOf reads the criteria of these requests, by request, in one query.
func criteriaOf(ctx context.Context, q *store.Queries, requests ...store.PdDeploymentRequest) (map[string]store.PdAutoResolve, error) {
	var held []string
	for _, r := range requests {
		if r.DeployHold { // no other one has a criterion
			held = append(held, r.ID)
		}
	}
	if len(held) == 0 {
		return nil, nil
	}
	rows, err := q.ListAutoResolves(ctx, held)
	if err != nil {
		return nil, err
	}
	out := make(map[string]store.PdAutoResolve, len(rows))
	for _, c := range rows {
		out[c.RequestID] = c
	}
	return out, nil
}

// autoResolveOf is what r waits for, or nil.
func autoResolveOf(r store.PdDeploymentRequest, criteria map[string]store.PdAutoResolve) *AutoResolveDTO {
	c, ok := criteria[r.ID]
	if !ok {
		return nil
	}
	state := c.State
	if state != AutoResolveMet && (r.GateSettledAt != nil || r.QualityGate == "MET") {
		state = AutoResolveNotUsed
	}
	project := c.ReleaseRequestProjectSlug
	if c.ReleaseRequest == nil {
		project = nil // an older deployer that put a toggle in place of a release request left it there
	}
	return &AutoResolveDTO{
		ReleaseRequest: c.ReleaseRequest, ProjectSlug: project, Follows: c.Follows, Toggle: c.Toggle, Value: c.ToggleValue,
		State: state, Detail: c.Detail, SetBy: c.SetBy, SetAt: c.SetAt.UTC(), EndedAt: c.EndedAt,
	}
}
