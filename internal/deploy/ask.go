package deploy

// A release that somebody asks for by hand (qits-5297): qits-release that deploys a version again,
// qits-bootstrap, or the start of an application. It is stored before it is answered, as an owed release
// (owed.go), so a restart does not lose it.

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

const (
	// askPrefix is what the event_id of an ask begins with, before its idempotency key or an id.
	askPrefix         = "ask:"
	maxIdempotencyKey = 200
)

// askID is the owed_id of the rows of an ask, and nil for a release of the bus.
func (in ReleaseInput) askID() *string {
	if in.Door != DoorManual || in.OwedID == "" {
		return nil
	}
	return &in.OwedID
}

// Ask records a release that somebody asks for by hand, then queues it onto the worker. Without an
// EventID it is a new ask. One whose EventID is on record already starts nothing; if an earlier process
// left it, the sweep takes it up.
func (e *Engine) Ask(ctx context.Context, in ReleaseInput) error {
	in.Door = DoorManual
	if in.EventID == "" {
		in.EventID = askPrefix + ids.New().String()
	}
	// A caller that goes away does not leave it open whether the ask is stored.
	ctx, done := outlivingStop(ctx)
	defer done()
	q := store.New(e.Pool)
	id, err := q.InsertAsk(ctx, store.InsertAskParams{
		ID:                        ids.New().String(),
		CausationID:               in.CausationID,
		EventID:                   in.EventID,
		ApplicationName:           in.ApplicationName,
		Version:                   in.Version,
		RepoID:                    strPtrOrNil(in.Repo.RepoID),
		ProjectID:                 strPtrOrNil(in.Repo.ProjectID),
		RepoName:                  strPtrOrNil(in.Repo.RepoName),
		RunID:                     in.RunID,
		AcceptedBy:                &e.instanceID,
		AcceptedAt:                time.Now().UTC(),
		Priority:                  in.Priority,
		DeployHold:                in.DeployHold,
		ReleaseRequestQualifiedID: in.ReleaseRequestQualifiedID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		known, err := q.GetOwedReleaseByEvent(ctx, in.EventID)
		if err != nil {
			return e.unstoredAsk(in, err)
		}
		if deref(known.RepoID) != in.Repo.RepoID || known.ApplicationName != in.ApplicationName || known.Version != in.Version {
			return domain.BadRequest("The idempotency key is on record for another release: " + known.ApplicationName + "@" + known.Version + " of the repository " + deref(known.RepoID))
		}
		if _, lost := e.unanswered.LoadAndDelete(in.EventID); !lost {
			return nil
		}
		id = known.ID // this process stored it, was not told so, and has not queued it
	} else if err != nil {
		if permanent(err) {
			return domain.BadRequest("The release cannot be stored: " + err.Error())
		}
		e.unanswered.Store(in.EventID, true)
		return e.unstoredAsk(in, err)
	}
	e.unanswered.Delete(in.EventID) // of an earlier try
	in.OwedID = id
	e.queueRelease(in)
	return nil
}

func (e *Engine) unstoredAsk(in ReleaseInput, err error) error {
	e.log().Error("a release that was asked for could not be stored", "application", in.ApplicationName, "version", in.Version, "error", err)
	return domain.ServiceUnavailable("The release could not be stored, so nothing was started. Ask again")
}

// isOutdated reports whether an owed release is not deployed any more, since a newer version of app took
// its place. For a release of the bus that is any newer one that is known. Somebody who asks for an older
// version means it, so for an ask it is only one that was accepted or requested after it
// (ListVersionsSinceAsk).
func (e *Engine) isOutdated(ctx context.Context, in ReleaseInput, app string) (bool, error) {
	if in.askID() == nil {
		tip, err := e.Tips.IsTip(ctx, app, in.Version)
		return !tip, err
	}
	since, err := store.New(e.Pool).ListVersionsSinceAsk(ctx, store.ListVersionsSinceAskParams{ID: in.OwedID, ApplicationName: app})
	return slices.ContainsFunc(since, func(v string) bool { return IsNewerVersion(v, in.Version) }), err
}
