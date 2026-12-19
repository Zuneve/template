package pushresilient

import (
	"context"

	"github.com/google/uuid"
)

type (
	pusher interface {
		RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) error
		Close()
	}

	metrics interface {
		PushRetry(ctx context.Context)
		RateLimitDecision(ctx context.Context, result string)
		BreakerTransition(ctx context.Context, from, to string)
	}
)
