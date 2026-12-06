// Package command stores the identifiers of the commands that were already
// handled (the inbox table processed_commands).
package command

import (
	"context"
	"fmt"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"

	"github.com/Zuneve/template/internal/infra/postgres/transaction"
)

var psql = sq.StatementBuilder.PlaceholderFormat(sq.Dollar)

type Repository struct {
	db executor
}

func New(db executor) *Repository {
	return &Repository{db: db}
}

// conn returns the transaction from ctx if there is one, otherwise the pool.
func (r *Repository) conn(ctx context.Context) executor {
	if tx, ok := transaction.TxFromContext(ctx); ok {
		return tx
	}
	return r.db
}

// MarkProcessed records that commandID is being handled for tripID. The result
// tells whether the row was inserted: false means the command was recorded
// before, so this delivery is a repeat. ON CONFLICT DO NOTHING makes the
// repeat an ordinary result instead of a unique-violation error. Two
// concurrent calls with one id are ordered by the primary key: the second
// waits for the first transaction and then sees the conflict.
func (r *Repository) MarkProcessed(ctx context.Context, commandID, tripID uuid.UUID) (bool, error) {
	query, args, err := psql.Insert("processed_commands").
		Columns("command_id", "trip_id").
		Values(commandID, tripID).
		Suffix("ON CONFLICT (command_id) DO NOTHING").
		ToSql()
	if err != nil {
		return false, fmt.Errorf("build insert processed command query: %w", err)
	}

	tag, err := r.conn(ctx).Exec(ctx, query, args...)
	if err != nil {
		return false, fmt.Errorf("insert processed command: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}
