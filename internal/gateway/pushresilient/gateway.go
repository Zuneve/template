// Package pushresilient wraps a Push Service client with the protection a
// slow or failing neighbour needs: a circuit breaker, a rate limiter and
// retries with exponential backoff. The worker pool talks to the wrapper and
// does not know that any of it exists.
package pushresilient

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/Zuneve/template/internal/infra/resilience"
)

// Params are the dependencies of a Gateway.
type Params struct {
	// Next is the client that does the real call. It must give up on its own
	// after one attempt's timeout.
	Next pusher
	// Retryable tells which errors of Next are worth repeating, and an
	// optional pause the neighbour asked for.
	Retryable func(err error) (retry bool, after time.Duration)
	Backoff   resilience.BackoffConfig
	RPS       float64
	Burst     int
	// Breaker is optional: nil means no circuit breaker.
	Breaker *resilience.BreakerConfig
	Metrics metrics
	// Clock is for tests; nil means the wall clock.
	Clock resilience.Clock
}

// Gateway is a pusher with retries, a rate limit and a circuit breaker.
type Gateway struct {
	next      pusher
	retryable func(error) (bool, time.Duration)
	retrier   *resilience.Retrier
	limiter   *resilience.Limiter
	breaker   *resilience.Breaker
}

// New builds the wrapper.
func New(p Params) (*Gateway, error) {
	g := &Gateway{next: p.Next, retryable: p.Retryable}

	clock := p.Clock
	if clock == nil {
		clock = resilience.RealClock{}
	}

	var err error
	g.retrier, err = resilience.NewRetrier(p.Backoff, g.classify,
		resilience.WithClock(clock),
		resilience.WithOnRetry(func(ctx context.Context, _ int, _ time.Duration, _ error) {
			p.Metrics.PushRetry(ctx)
		}),
	)
	if err != nil {
		return nil, err
	}

	g.limiter, err = resilience.NewLimiter(p.RPS, p.Burst,
		resilience.WithLimiterClock(clock),
		resilience.WithDecisionObserver(p.Metrics.RateLimitDecision),
	)
	if err != nil {
		return nil, err
	}

	if p.Breaker != nil {
		g.breaker, err = resilience.NewBreaker(*p.Breaker, g.countsAgainstTheNeighbour,
			resilience.WithBreakerClock(clock),
			resilience.WithStateObserver(func(ctx context.Context, from, to resilience.BreakerState) {
				p.Metrics.BreakerTransition(ctx, from.String(), to.String())
			}),
		)
		if err != nil {
			return nil, err
		}
	}
	return g, nil
}

// RequestPosition makes the call within the budget of ctx: all attempts and
// all pauses between them share its deadline. Every attempt, a retry too,
// goes through the circuit breaker and takes a token from the limiter, because
// a retry is one more call to the neighbour.
func (g *Gateway) RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) error {
	err := g.retrier.Do(ctx, func(ctx context.Context) error {
		return g.attempt(ctx, driverID, tripID)
	})
	if err != nil {
		return fmt.Errorf("request position: %w", err)
	}
	return nil
}

func (g *Gateway) attempt(ctx context.Context, driverID, tripID uuid.UUID) error {
	call := func(ctx context.Context) error {
		if err := g.limiter.Wait(ctx); err != nil {
			return err
		}
		return g.next.RequestPosition(ctx, driverID, tripID)
	}
	if g.breaker == nil {
		return call(ctx)
	}
	return g.breaker.Do(ctx, call)
}

// classify is the retry policy. Our own refusals are final: a token that does
// not fit into the deadline will not fit after a pause either, and an open
// breaker exists to stop calls, not to be waited out by a worker.
func (g *Gateway) classify(err error) resilience.Decision {
	if errors.Is(err, resilience.ErrRateLimited) || errors.Is(err, resilience.ErrBreakerOpen) {
		return resilience.Decision{}
	}
	retry, after := g.retryable(err)
	return resilience.Decision{Retry: retry, After: after}
}

// countsAgainstTheNeighbour: only failures that say the Push Service is
// unwell open the breaker. A rejected request or our own limiter does not.
func (g *Gateway) countsAgainstTheNeighbour(err error) bool {
	return g.classify(err).Retry
}

// Close closes the wrapped client.
func (g *Gateway) Close() { g.next.Close() }
