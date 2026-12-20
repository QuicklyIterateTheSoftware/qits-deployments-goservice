package domain

import (
	"context"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-integrations-golib/db"
)

// InTx executes fn inside a PostgreSQL transaction, retrying on connection-class errors via
// db.Retry (matching Java's DbRetry.inNewTx semantics).
func InTx(ctx context.Context, pool *db.Pool, fn func(pgx.Tx) error) error {
	return db.Retry(ctx, func(ctx context.Context) error {
		tx, err := pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if err := fn(tx); err != nil {
			return err
		}
		return tx.Commit(ctx)
	})
}
