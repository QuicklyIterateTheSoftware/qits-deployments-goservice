// Package toggle wraps qits-integrations-golib/toggles with fail-steady caching for the
// deployments-go-active master cutover switch (qits-4273).
//
// Because qits-deployments deploys qits-toggles itself, transient errors reaching qits-toggles must
// hold the last-known boolean value rather than flipping deployer ownership.
package toggle

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"qits.wohlben.eu/qits-integrations-golib/toggles"
)

// Slug is the toggle declared in qits-toggles-service for the Java -> Go migration.
const Slug = "deployments-go-active"

// Evaluator reads a single boolean toggle.
type Evaluator interface {
	Bool(ctx context.Context, slug string) (bool, error)
}

// Reader reports whether qits-deployments-goservice is currently active.
type Reader interface {
	GoActive(ctx context.Context) bool
}

// FailSteady evaluates deployments-go-active with a poll interval and holds the last-known boolean
// across any error so restarting qits-toggles never flips ownership.
type FailSteady struct {
	eval         Evaluator
	pollInterval time.Duration
	log          *slog.Logger
	now          func() time.Time

	mu          sync.Mutex
	lastKnown   atomic.Bool
	initialized bool
	lastChecked time.Time
	lastFailed  bool
}

// New creates a fail-steady reader backed by eval (typically *toggles.Client).
// If eval is nil, GoActive always returns false.
func New(eval Evaluator, pollInterval time.Duration, log *slog.Logger) *FailSteady {
	if pollInterval == 0 {
		pollInterval = 5 * time.Second
	}
	if log == nil {
		log = slog.Default()
	}
	return &FailSteady{
		eval:         eval,
		pollInterval: pollInterval,
		log:          log,
		now:          time.Now,
	}
}

// NewFromClient wraps a qits-integrations-golib toggles.Client.
func NewFromClient(c *toggles.Client, pollInterval time.Duration, log *slog.Logger) *FailSteady {
	if c == nil {
		return New(nil, pollInterval, log)
	}
	return New(c, pollInterval, log)
}

// GoActive returns the current toggle value, refreshing from qits-toggles at most every pollInterval.
// Any error keeps the last-known value (default false before first successful read).
func (f *FailSteady) GoActive(ctx context.Context) bool {
	if f == nil || f.eval == nil {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	now := f.now()
	if f.initialized && f.pollInterval > 0 && now.Sub(f.lastChecked) < f.pollInterval {
		return f.lastKnown.Load()
	}

	val, err := f.eval.Bool(ctx, Slug)
	f.lastChecked = f.now()
	f.initialized = true
	if err != nil {
		if !f.lastFailed {
			f.lastFailed = true
			f.log.Warn("could not read toggle; holding last-known value",
				"slug", Slug, "holding", f.lastKnown.Load(), "error", err)
		}
		return f.lastKnown.Load()
	}

	prev := f.lastKnown.Swap(val)
	recovered := f.lastFailed
	f.lastFailed = false
	if prev != val {
		f.log.Info("cutover toggle changed", "slug", Slug, "from", prev, "to", val)
	} else if recovered {
		f.log.Info("cutover toggle reachable again", "slug", Slug, "value", val)
	}
	return val
}

// Static is a fixed Reader for tests.
type Static struct {
	Active atomic.Bool
}

func (s *Static) GoActive(context.Context) bool { return s.Active.Load() }
