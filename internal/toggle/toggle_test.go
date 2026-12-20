package toggle

import (
	"context"
	"errors"
	"testing"
	"time"
)

type fakeEval struct {
	val   bool
	err   error
	calls int
}

func (f *fakeEval) Bool(_ context.Context, slug string) (bool, error) {
	f.calls++
	if slug != Slug {
		return false, errors.New("unexpected slug: " + slug)
	}
	return f.val, f.err
}

func TestFailSteadyHoldsLastKnownAcrossErrors(t *testing.T) {
	eval := &fakeEval{val: false}
	now := time.Date(2026, 12, 20, 16, 0, 0, 0, time.UTC)
	fs := New(eval, 5*time.Second, nil)
	fs.now = func() time.Time { return now }

	if fs.GoActive(context.Background()) {
		t.Fatal("expected initial false")
	}
	// Cached within poll interval
	eval.val = true
	if fs.GoActive(context.Background()) {
		t.Fatal("expected cached false within poll interval")
	}
	if eval.calls != 1 {
		t.Fatalf("expected 1 eval call, got %d", eval.calls)
	}

	// After poll interval, picks up true
	now = now.Add(6 * time.Second)
	if !fs.GoActive(context.Background()) {
		t.Fatal("expected true after poll interval")
	}

	// Transient outage while true must hold true (fail-steady)
	now = now.Add(6 * time.Second)
	eval.err = errors.New("connection refused")
	eval.val = false
	if !fs.GoActive(context.Background()) {
		t.Fatal("expected fail-steady true on error")
	}

	// Recovery to false succeeds
	now = now.Add(6 * time.Second)
	eval.err = nil
	eval.val = false
	if fs.GoActive(context.Background()) {
		t.Fatal("expected false after recovery")
	}
}
