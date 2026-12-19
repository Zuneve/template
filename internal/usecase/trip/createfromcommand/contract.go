//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package createfromcommand

import (
	"context"

	"github.com/google/uuid"

	domain "github.com/Zuneve/template/internal/domain/trip"
	"github.com/Zuneve/template/internal/model"
)

type (
	tripRepository interface {
		Create(ctx context.Context, trip domain.Trip) error
	}

	historyRepository interface {
		AddStatusHistory(ctx context.Context, entry model.StatusHistoryEntry) error
	}

	commandRepository interface {
		MarkProcessed(ctx context.Context, commandID, tripID uuid.UUID) (bool, error)
	}

	txManager interface {
		Do(ctx context.Context, fn func(ctx context.Context) error) error
	}

	// tripCache drops the trip from the read cache after the commit.
	tripCache interface {
		Invalidate(ctx context.Context, id uuid.UUID)
	}

	tripMetrics interface {
		TripCreated(ctx context.Context)
	}
)
