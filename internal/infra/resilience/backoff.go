package resilience

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"time"
)

// BackoffConfig describes the retry policy. The delay before retry number n
// (counting from 0) is Initial * Multiplier^n, capped at Max, and then spread
// by Jitter: a Jitter of 0.2 gives a random delay within ±20% of the
// calculated one. The result is never above Max.
type BackoffConfig struct {
	// MaxAttempts is the number of calls including the first one, so 3 means
	// the first call and at most two retries.
	MaxAttempts int
	Initial     time.Duration
	Max         time.Duration
	Multiplier  float64
	Jitter      float64
}

// Validate reports a policy that cannot work.
func (c BackoffConfig) Validate() error {
	switch {
	case c.MaxAttempts < 1:
		return errors.New("max attempts must be at least 1")
	case c.Initial <= 0:
		return errors.New("initial backoff must be positive")
	case c.Max < c.Initial:
		return errors.New("max backoff must not be below the initial one")
	case c.Multiplier < 1:
		return errors.New("backoff multiplier must be at least 1")
	case c.Jitter < 0 || c.Jitter > 1:
		return errors.New("backoff jitter must be between 0 and 1")
	}
	return nil
}

// Delay is the pause before retry number attempt (0 is the pause after the
// first failure). random is a number in [0, 1) that picks the place inside the
// jitter corridor: 0.5 is the calculated delay itself.
func (c BackoffConfig) Delay(attempt int, random float64) time.Duration {
	base := float64(c.Initial) * math.Pow(c.Multiplier, float64(attempt))
	if base > float64(c.Max) || math.IsInf(base, 0) {
		base = float64(c.Max)
	}
	delay := base * (1 + c.Jitter*(2*random-1))
	delay = math.Min(delay, float64(c.Max))
	return time.Duration(math.Max(delay, 0))
}

// Decision tells the retrier what to do with an error.
type Decision struct {
	// Retry is true for errors that may go away on their own: timeouts, 5xx,
	// UNAVAILABLE, 429. A rejected request (4xx, INVALID_ARGUMENT) will be
	// rejected again, so repeating it only adds load.
	Retry bool
	// After, when positive, replaces the calculated backoff: the neighbour
	// said how long to wait (Retry-After).
	After time.Duration
}

// Classifier decides about one error.
type Classifier func(err error) Decision

// Retrier runs a call again after a retryable failure. It is safe for
// concurrent use.
type Retrier struct {
	cfg      BackoffConfig
	clock    Clock
	random   func() float64
	onRetry  func(ctx context.Context, attempt int, delay time.Duration, err error)
	classify Classifier
}

// RetrierOption customizes a Retrier.
type RetrierOption func(*Retrier)

// WithClock replaces the wall clock.
func WithClock(c Clock) RetrierOption { return func(r *Retrier) { r.clock = c } }

// WithRandom replaces the jitter source; f must return values in [0, 1).
func WithRandom(f func() float64) RetrierOption { return func(r *Retrier) { r.random = f } }

// WithOnRetry sets a hook that is called before every pause: attempt is the
// number of the call that just failed (from 1).
func WithOnRetry(f func(ctx context.Context, attempt int, delay time.Duration, err error)) RetrierOption {
	return func(r *Retrier) { r.onRetry = f }
}

// NewRetrier builds a Retrier. classify decides which errors are retried.
func NewRetrier(cfg BackoffConfig, classify Classifier, opts ...RetrierOption) (*Retrier, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("backoff config: %w", err)
	}
	r := &Retrier{cfg: cfg, clock: RealClock{}, random: rand.Float64, classify: classify}
	for _, opt := range opts {
		opt(r)
	}
	return r, nil
}

// Do calls fn until it succeeds, fails with an error that must not be retried,
// uses up MaxAttempts, or ctx ends. The pause between calls is a wait on
// ctx.Done(), so a cancelled context or an expired deadline stops the retries
// at once. If the next pause would end after the deadline of ctx, Do gives up
// right away instead of holding the caller for a call that cannot happen.
//
// The returned error is the last error of fn. When the retries stopped because
// of ctx, ctx's error is joined to it.
func (r *Retrier) Do(ctx context.Context, fn func(ctx context.Context) error) error {
	var err error
	for attempt := 0; ; attempt++ {
		if err = fn(ctx); err == nil {
			return nil
		}
		decision := r.classify(err)
		if !decision.Retry || attempt+1 >= r.cfg.MaxAttempts {
			return err
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return errors.Join(err, ctxErr)
		}

		delay := decision.After
		if delay <= 0 {
			delay = r.cfg.Delay(attempt, r.random())
		}
		if deadline, ok := ctx.Deadline(); ok && r.clock.Now().Add(delay).After(deadline) {
			return errors.Join(err, context.DeadlineExceeded)
		}
		if r.onRetry != nil {
			r.onRetry(ctx, attempt+1, delay, err)
		}
		if sleepErr := r.clock.Sleep(ctx, delay); sleepErr != nil {
			return errors.Join(err, sleepErr)
		}
	}
}
