package command

import (
	"context"
	"errors"
	"fmt"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Gtollm/TripGO/internal/infra/postgres/transaction"
)

var statement = sq.StatementBuilder.PlaceholderFormat(sq.Dollar)

type Repository struct {
	pool         *pgxpool.Pool
	queryTimeout time.Duration
}

func New(pool *pgxpool.Pool, queryTimeout time.Duration) *Repository {
	return &Repository{
		pool:         pool,
		queryTimeout: queryTimeout,
	}
}

func (r *Repository) Exists(ctx context.Context, commandID uuid.UUID) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()

	query, args, err := statement.Select("1").
		From("processed_commands").
		Where(sq.Eq{"command_id": commandID}).
		ToSql()
	if err != nil {
		return false, fmt.Errorf("build exists processed command query: %w", err)
	}

	var found int
	err = transaction.FromContext(ctx, r.pool).QueryRow(ctx, query, args...).Scan(&found)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("check processed command: %w", err)
	}

	return true, nil
}

func (r *Repository) MarkProcessed(ctx context.Context, commandID, tripID uuid.UUID, at time.Time) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()

	query, args, err := statement.Insert("processed_commands").
		Columns("command_id", "trip_id", "processed_at").
		Values(commandID, tripID, at).
		Suffix("ON CONFLICT (command_id) DO NOTHING").
		ToSql()
	if err != nil {
		return false, fmt.Errorf("build insert processed command query: %w", err)
	}

	tag, err := transaction.FromContext(ctx, r.pool).Exec(ctx, query, args...)
	if err != nil {
		return false, fmt.Errorf("insert processed command: %w", err)
	}

	return tag.RowsAffected() == 1, nil
}
