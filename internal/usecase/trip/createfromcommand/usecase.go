// Package createfromcommand creates a trip from a CreateTripCommand that came
// through the broker. The broker delivers at least once, so the usecase is
// idempotent by command id.
package createfromcommand

import (
	"context"
	"log/slog"
	"time"

	"github.com/google/uuid"

	domain "github.com/Zuneve/template/internal/domain/trip"
	"github.com/Zuneve/template/internal/model"
)

type Input struct {
	CommandID  uuid.UUID
	UserID     uuid.UUID
	DriverID   uuid.UUID
	StartPoint domain.Point
	EndPoint   domain.Point
	Price      int64
}

type Output struct {
	Trip domain.Trip
	// Duplicate is true when the command was handled before: nothing was
	// created and Trip is empty.
	Duplicate bool
}

type Usecase struct {
	trips    tripRepository
	history  historyRepository
	commands commandRepository
	tx       txManager
	metrics  tripMetrics
	cache    tripCache
	logger   *slog.Logger
}

func New(
	trips tripRepository,
	history historyRepository,
	commands commandRepository,
	tx txManager,
	metrics tripMetrics,
	cache tripCache,
	logger *slog.Logger,
) *Usecase {
	return &Usecase{
		trips:    trips,
		history:  history,
		commands: commands,
		tx:       tx,
		metrics:  metrics,
		cache:    cache,
		logger:   logger,
	}
}

// Execute validates the command and, in one transaction, records its id and
// creates the trip with its first status history row. The id goes first: if
// the insert adds no row, the command was handled before and the transaction
// ends without touching trips. That is why a repeat is a result and not an
// ErrDriverBusy from the active-trip index. A new command for a busy driver
// does fail with ErrDriverBusy, and the transaction rolls the id back.
func (u *Usecase) Execute(ctx context.Context, in Input) (Output, error) {
	trip, err := domain.New(domain.NewParams{
		ID:         uuid.New(),
		UserID:     in.UserID,
		DriverID:   in.DriverID,
		StartPoint: in.StartPoint,
		EndPoint:   in.EndPoint,
		Price:      in.Price,
		StartedAt:  time.Now().UTC(),
	})
	if err != nil {
		return Output{}, err
	}

	duplicate := false
	err = u.tx.Do(ctx, func(ctx context.Context) error {
		inserted, err := u.commands.MarkProcessed(ctx, in.CommandID, trip.ID)
		if err != nil {
			return err
		}
		if !inserted {
			duplicate = true
			return nil
		}

		if err := u.trips.Create(ctx, trip); err != nil {
			return err
		}
		return u.history.AddStatusHistory(ctx, model.StatusHistoryEntry{
			TripID:   trip.ID,
			ToStatus: domain.StatusActive,
		})
	})
	if err != nil {
		return Output{}, err
	}
	if duplicate {
		return Output{Duplicate: true}, nil
	}

	u.cache.Invalidate(ctx, trip.ID)
	u.metrics.TripCreated(ctx)
	u.logger.InfoContext(ctx, "trip created from command",
		slog.String("trip_id", trip.ID.String()),
		slog.String("command_id", in.CommandID.String()),
	)
	return Output{Trip: trip}, nil
}
