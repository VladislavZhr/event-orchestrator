package db

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type TxRunner struct {
	pool *pgxpool.Pool
}

func NewTxRunner(pool *pgxpool.Pool) *TxRunner {
	return &TxRunner{pool: pool}
}

func (r *TxRunner) WithTx(ctx context.Context, fn func(tx pgx.Tx) error) (err error) {
	if r.pool == nil {
		return fmt.Errorf("pool is nil")
	}

	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{
		IsoLevel: pgx.ReadCommitted,
	})
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}

	// safety: якщо commit не відбувся — rollback при виході
	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback(ctx)
			panic(p)
		}
		_ = tx.Rollback(ctx) // якщо вже committed — поверне ErrTxClosed, це ок
	}()

	if err = fn(tx); err != nil {
		return err // rollback зробиться defer'ом
	}

	if err = tx.Commit(ctx); err != nil {
		return fmt.Errorf("db: tx commit: %w", err)
	}

	return nil
}
