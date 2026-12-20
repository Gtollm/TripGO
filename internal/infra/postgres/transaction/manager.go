package transaction

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Manager struct {
	pool         *pgxpool.Pool
	queryTimeout time.Duration
}

func New(pool *pgxpool.Pool, queryTimeout time.Duration) *Manager {
	return &Manager{pool: pool, queryTimeout: queryTimeout}
}

type txKey struct{}

type txState struct {
	pgx.Tx
	afterCommit []func()
}

func (Manager) AfterCommit(ctx context.Context, fn func()) {
	if state, ok := ctx.Value(txKey{}).(*txState); ok {
		state.afterCommit = append(state.afterCommit, fn)
		return
	}
	fn()
}

func (p Manager) Do(ctx context.Context, fn func(ctx context.Context) error) error {
	if _, ok := ctx.Value(txKey{}).(pgx.Tx); ok {
		return fn(ctx)
	}

	beginCtx, cancelBegin := context.WithTimeout(ctx, p.queryTimeout)
	tx, err := p.pool.BeginTx(beginCtx, pgx.TxOptions{
		IsoLevel: pgx.ReadCommitted,
	})
	cancelBegin()
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}

	state := &txState{Tx: tx}
	ctx = context.WithValue(ctx, txKey{}, state)

	defer func() {
		rec := recover()
		rollbackCtx, cancelRollback := context.WithTimeout(context.WithoutCancel(ctx), p.queryTimeout)
		defer cancelRollback()
		_ = tx.Rollback(rollbackCtx)
		if rec != nil {
			panic(rec)
		}
	}()

	if err := fn(ctx); err != nil {
		return err
	}

	commitCtx, cancelCommit := context.WithTimeout(ctx, p.queryTimeout)
	defer cancelCommit()
	if err := tx.Commit(commitCtx); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}
	for _, fn := range state.afterCommit {
		fn()
	}

	return nil
}
