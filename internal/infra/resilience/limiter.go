package resilience

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"
)

// Results of a rate limiter decision, the label of tripgo.ratelimit.decisions.
const (
	// DecisionAllowed: a token was there, the call went at once.
	DecisionAllowed = "allowed"
	// DecisionDelayed: the call waited for a token and then went.
	DecisionDelayed = "delayed"
	// DecisionRejected: the call was turned down, because the token would
	// come after the deadline of the task, or the context ended while waiting.
	DecisionRejected = "rejected"
)

// ErrRateLimited is returned when waiting for a token cannot fit into the
// deadline of the caller. It is not retried: the budget of the task is gone.
var ErrRateLimited = errors.New("rate limit exceeded")

// Limiter is a token bucket. The bucket holds at most burst tokens and gets
// rps new ones every second, a call takes one. A full bucket lets a burst of
// calls through at once, then the pace falls to rps.
//
// Nothing runs in the background: the tokens are not added by a timer, they
// are calculated from the time passed since the last call (elapsed * rps,
// capped by burst). A call that finds no token reserves the next one in
// advance: the balance goes below zero, and the call sleeps for the time the
// balance needs to come back to zero. Reserved tokens make waiting calls form
// a queue without any queue: the next caller sees a deeper debt and waits
// longer.
type Limiter struct {
	rps   float64
	burst float64
	clock Clock

	mu     sync.Mutex
	tokens float64
	last   time.Time

	observe func(ctx context.Context, result string)
}

// LimiterOption customizes a Limiter.
type LimiterOption func(*Limiter)

// WithLimiterClock replaces the wall clock.
func WithLimiterClock(c Clock) LimiterOption { return func(l *Limiter) { l.clock = c } }

// WithDecisionObserver sets a hook that gets the result of every Wait.
func WithDecisionObserver(f func(ctx context.Context, result string)) LimiterOption {
	return func(l *Limiter) { l.observe = f }
}

// NewLimiter makes a limiter with a full bucket.
func NewLimiter(rps float64, burst int, opts ...LimiterOption) (*Limiter, error) {
	if rps <= 0 || math.IsInf(rps, 0) || math.IsNaN(rps) {
		return nil, fmt.Errorf("rate limit rps must be positive, got %v", rps)
	}
	if burst < 1 {
		return nil, fmt.Errorf("rate limit burst must be at least 1, got %d", burst)
	}
	l := &Limiter{rps: rps, burst: float64(burst), clock: RealClock{}, tokens: float64(burst)}
	for _, opt := range opts {
		opt(l)
	}
	l.last = l.clock.Now()
	return l, nil
}

// refill adds the tokens earned since the last call. The caller holds mu.
func (l *Limiter) refill(now time.Time) {
	if elapsed := now.Sub(l.last); elapsed > 0 {
		// Whole seconds and the remainder are multiplied separately: one
		// multiplication of the total in float64 loses the last bit, and a
		// token that is due exactly now would come out as 0.9999999.
		earned := float64(elapsed/time.Second)*l.rps + float64(elapsed%time.Second)*l.rps/float64(time.Second)
		l.tokens = math.Min(l.burst, l.tokens+earned)
		l.last = now
	}
}

// Allow takes a token if there is one and never waits.
func (l *Limiter) Allow() bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.refill(l.clock.Now())
	if l.waitForToken() > 0 {
		return false
	}
	l.tokens--
	return true
}

// Wait takes a token, waiting for it if needed. It waits only as long as the
// deadline of ctx allows: when the token would come later, Wait returns
// ErrRateLimited at once and takes nothing, so the caller frees its worker
// instead of sleeping to no purpose. Cancelling ctx during the wait returns
// the reserved token to the bucket.
func (l *Limiter) Wait(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		l.report(ctx, DecisionRejected)
		return err
	}

	l.mu.Lock()
	now := l.clock.Now()
	l.refill(now)

	wait := l.waitForToken()
	if wait > 0 {
		if deadline, ok := ctx.Deadline(); ok && now.Add(wait).After(deadline) {
			l.mu.Unlock()
			l.report(ctx, DecisionRejected)
			return fmt.Errorf("%w: a token is %s away, the deadline is sooner", ErrRateLimited, wait.Round(time.Millisecond))
		}
	}
	l.tokens--
	l.mu.Unlock()

	if wait <= 0 {
		l.report(ctx, DecisionAllowed)
		return nil
	}
	if err := l.clock.Sleep(ctx, wait); err != nil {
		l.mu.Lock()
		l.tokens = math.Min(l.burst, l.tokens+1)
		l.mu.Unlock()
		l.report(ctx, DecisionRejected)
		return err
	}
	l.report(ctx, DecisionDelayed)
	return nil
}

// waitForToken is the time until one whole token is in the bucket, 0 if it is
// there now. It is counted in whole nanoseconds, the precision of time: a
// shortage of less than a nanosecond is float rounding, not a reason to wait.
// The caller holds mu.
func (l *Limiter) waitForToken() time.Duration {
	if l.tokens >= 1 {
		return 0
	}
	return time.Duration((1 - l.tokens) / l.rps * float64(time.Second))
}

func (l *Limiter) report(ctx context.Context, result string) {
	if l.observe != nil {
		l.observe(ctx, result)
	}
}
