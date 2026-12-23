package api

import (
	"context"
	"errors"
	"io"
	"net/url"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"qits.wohlben.eu/qits-integrations-golib/apicall"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

// The read seam (qits-4310 item 7, Java PdReadPatience). Writes retry through domain.InTx, and the
// pool waits patiently for a connection, but a read whose connection died after it was handed out
// (a database restart or cutover terminating its backends: 57P01) answered 500 at once. Every GET
// operation reads through patiently, here at the handler, rather than inside the services: a read is
// safe to run twice, and an answer is written after it.

// RetryableRead reports whether a read failed because the database connection was lost or is not
// there yet: db.Retryable's classes (08xxx, 57P03, a connection that could not be made or was
// dropped) and the shutdown codes a terminated backend answers with (57P01 admin shutdown, 57P02
// crash shutdown), plus a connection that ended mid-answer. An HTTP peer's failure is not a
// database's and is never retried here.
func RetryableRead(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return false
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return strings.HasPrefix(pgErr.Code, "08") || pgErr.Code == "57P01" || pgErr.Code == "57P02" || pgErr.Code == "57P03"
	}
	if db.Retryable(err) {
		return true
	}
	return errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF)
}

// ReadPatience bounds how long a GET route repeats a read that lost its database connection.
type ReadPatience struct {
	// Deadline is how long a read is repeated; db.RetryDeadline (15s) when zero.
	Deadline time.Duration
	// Pause is the wait between attempts; db.Pause (250ms) when zero.
	Pause time.Duration
}

func (p ReadPatience) bounds() (time.Duration, time.Duration) {
	d, s := p.Deadline, p.Pause
	if d <= 0 {
		d = db.RetryDeadline
	}
	if s <= 0 {
		s = db.Pause
	}
	return d, s
}

// patiently runs read again while it fails with a RetryableRead error, until the deadline. A database
// that stays gone is still the error it was.
func patiently[A any](ctx context.Context, h *Handlers, op apicall.Operation, read func() (A, error)) (A, error) {
	deadline, pause := h.ReadPatience.bounds()
	until := time.Now().Add(deadline)
	for attempt := 1; ; attempt++ {
		answer, err := read()
		if err == nil || !RetryableRead(err) || time.Now().Add(pause).After(until) {
			return answer, err
		}
		if h.Log != nil {
			h.Log.Warn("a read lost its database connection, trying again",
				"route", op.Pattern, "attempt", attempt, "error", err)
		}
		select {
		case <-ctx.Done():
			return answer, err
		case <-time.After(pause):
		}
	}
}
