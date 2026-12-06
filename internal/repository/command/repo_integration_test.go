//go:build integration

package command_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	domain "github.com/Zuneve/template/internal/domain/trip"
	"github.com/Zuneve/template/internal/infra/postgres/transaction"
	"github.com/Zuneve/template/internal/repository/command"
	tripRepo "github.com/Zuneve/template/internal/repository/trip"
	"github.com/Zuneve/template/internal/testutil"
)

func newTrip(t *testing.T) domain.Trip {
	t.Helper()

	tr, err := domain.New(domain.NewParams{
		ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(),
		StartPoint: domain.Point{Latitude: 1, Longitude: 2},
		EndPoint:   domain.Point{Latitude: 3, Longitude: 4},
		StartedAt:  time.Now().UTC(),
	})
	require.NoError(t, err)
	return tr
}

func TestMarkProcessed_SecondInsertIsNotAnError(t *testing.T) {
	pool := testutil.Pool(t)
	ctx := context.Background()
	trips, commands, tx := tripRepo.New(pool), command.New(pool), transaction.NewManager(pool)
	tr := newTrip(t)
	testutil.CleanupTrips(t, pool, tr.ID)
	commandID := uuid.New()

	err := tx.Do(ctx, func(ctx context.Context) error {
		inserted, err := commands.MarkProcessed(ctx, commandID, tr.ID)
		require.NoError(t, err)
		require.True(t, inserted, "first delivery inserts the row")
		return trips.Create(ctx, tr) // after the command row: the FK is deferred
	})
	require.NoError(t, err)

	inserted, err := commands.MarkProcessed(ctx, commandID, uuid.New())
	require.NoError(t, err, "a repeat is not an error")
	require.False(t, inserted, "and it inserts nothing")
}

func TestMarkProcessed_RolledBackWithTheTrip(t *testing.T) {
	pool := testutil.Pool(t)
	ctx := context.Background()
	trips, commands, tx := tripRepo.New(pool), command.New(pool), transaction.NewManager(pool)
	first := newTrip(t)
	testutil.CleanupTrips(t, pool, first.ID)
	require.NoError(t, trips.Create(ctx, first))

	busy := newTrip(t)
	busy.DriverID = first.DriverID // the driver already has an active trip
	commandID := uuid.New()

	err := tx.Do(ctx, func(ctx context.Context) error {
		if _, err := commands.MarkProcessed(ctx, commandID, busy.ID); err != nil {
			return err
		}
		return trips.Create(ctx, busy)
	})
	require.ErrorIs(t, err, domain.ErrDriverBusy)

	inserted, err := commands.MarkProcessed(ctx, commandID, first.ID)
	require.NoError(t, err)
	require.True(t, inserted, "the failed attempt left no command row behind: it is a conflict, not a repeat")
	_, err = pool.Exec(ctx, `DELETE FROM processed_commands WHERE command_id = $1`, commandID)
	require.NoError(t, err)
}

func TestMarkProcessed_TripMustExistAtCommit(t *testing.T) {
	pool := testutil.Pool(t)
	ctx := context.Background()
	commands, tx := command.New(pool), transaction.NewManager(pool)

	err := tx.Do(ctx, func(ctx context.Context) error {
		_, err := commands.MarkProcessed(ctx, uuid.New(), uuid.New())
		return err
	})

	require.Error(t, err, "the deferred foreign key is still checked, at commit")
}
