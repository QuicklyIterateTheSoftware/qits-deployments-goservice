// Package lock implements the shared PostgreSQL advisory lock (key 8172191253650796652, "qitsdepl")
// used to serialize deployment execution, observation, and sweeps between qits-deployments-service
// (Java) and qits-deployments-goservice (Go) during the toggle-gated cutover (qits-4273).
package lock

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"qits.wohlben.eu/qits-integrations-golib/db"
)

// Key is ASCII "qitsdepl" in big-endian 64-bit integer form, shared verbatim with Java's
// DeployExecutionLock.LOCK_KEY.
const Key int64 = 8172191253650796652

const retryInterval = 200 * time.Millisecond

// ExecutionLock acquires a session-level PostgreSQL advisory lock on the shared qits_deployments
// database around a unit of work.
type ExecutionLock struct {
	Pool *db.Pool
	Log  *slog.Logger
}

// Run executes fn while holding PostgreSQL advisory lock Key on a dedicated pooled connection.
// Uses polling pg_try_advisory_lock so waiting never blocks indefinitely on an idle socket read.
func (l *ExecutionLock) Run(ctx context.Context, fn func(context.Context) error) error {
	if l == nil || l.Pool == nil {
		return fn(ctx)
	}
	conn, err := l.Pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("execution lock: acquire connection: %w", err)
	}
	defer conn.Release()

	for {
		var acquired bool
		if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", Key).Scan(&acquired); err != nil {
			return fmt.Errorf("execution lock: try lock %d: %w", Key, err)
		}
		if acquired {
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("execution lock: waiting for lock %d: %w", Key, ctx.Err())
		case <-time.After(retryInterval):
		}
	}

	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if _, err := conn.Exec(unlockCtx, "SELECT pg_advisory_unlock($1)", Key); err != nil && l.Log != nil {
			l.Log.Debug("could not explicitly unlock deploy execution lock (connection may have reset)", "key", Key, "error", err)
		}
	}()

	return fn(ctx)
}
