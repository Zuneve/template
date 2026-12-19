// Package resilience holds the building blocks that keep the service alive
// when a neighbour is slow or down: retry with exponential backoff, a token
// bucket rate limiter and a circuit breaker. All of them take a Clock, so
// tests drive time by hand and never wait for real delays.
package resilience

import (
	"context"
	"time"
)

// Clock is the time source of this package.
type Clock interface {
	Now() time.Time
	// Sleep blocks for d or until ctx is done, whichever comes first, and
	// returns ctx's error in the second case. It never uses time.Sleep: a
	// cancelled context must free the caller at once.
	Sleep(ctx context.Context, d time.Duration) error
}

// RealClock is the wall clock.
type RealClock struct{}

func (RealClock) Now() time.Time { return time.Now() }

func (RealClock) Sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
