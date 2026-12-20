package resilience

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrBreakerOpen is returned without touching the network while the breaker
// is open (or while half-open probes are all taken).
var ErrBreakerOpen = errors.New("circuit breaker is open")

// BreakerState is one of the three states of a circuit breaker.
type BreakerState int

const (
	// StateClosed: calls go through, failures are counted.
	StateClosed BreakerState = iota
	// StateOpen: calls are rejected at once, the network is not touched.
	StateOpen
	// StateHalfOpen: a few probe calls go through to see if the neighbour is back.
	StateHalfOpen
)

func (s BreakerState) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateOpen:
		return "open"
	case StateHalfOpen:
		return "half_open"
	}
	return "unknown"
}

// BreakerConfig holds the thresholds.
type BreakerConfig struct {
	// FailureThreshold is the number of failures in a row that opens a closed breaker.
	FailureThreshold int
	// OpenTimeout is how long the breaker stays open before it lets probes in.
	OpenTimeout time.Duration
	// HalfOpenSuccesses is both the number of probes allowed in half-open and
	// the number of successes that close the breaker again.
	HalfOpenSuccesses int
}

// Validate reports thresholds that cannot work.
func (c BreakerConfig) Validate() error {
	switch {
	case c.FailureThreshold < 1:
		return errors.New("breaker failure threshold must be at least 1")
	case c.OpenTimeout <= 0:
		return errors.New("breaker open timeout must be positive")
	case c.HalfOpenSuccesses < 1:
		return errors.New("breaker half-open successes must be at least 1")
	}
	return nil
}

// Breaker is a circuit breaker shared by all callers; one mutex guards its
// state, and the protected call runs outside the lock.
type Breaker struct {
	cfg   BreakerConfig
	clock Clock
	// isFailure says whether an error counts against the neighbour. A request
	// rejected as invalid says nothing about its health.
	isFailure func(error) bool
	onChange  func(ctx context.Context, from, to BreakerState)

	mu         sync.Mutex
	state      BreakerState
	generation uint64 // grows on every transition; results of older calls are ignored
	failures   int    // consecutive failures while closed
	openedAt   time.Time
	probes     int // probes started in half-open
	successes  int // probes succeeded in half-open
}

// BreakerOption customizes a Breaker.
type BreakerOption func(*Breaker)

// WithBreakerClock replaces the wall clock.
func WithBreakerClock(c Clock) BreakerOption { return func(b *Breaker) { b.clock = c } }

// WithStateObserver sets a hook called on every transition.
func WithStateObserver(f func(ctx context.Context, from, to BreakerState)) BreakerOption {
	return func(b *Breaker) { b.onChange = f }
}

// NewBreaker builds a closed breaker.
func NewBreaker(cfg BreakerConfig, isFailure func(error) bool, opts ...BreakerOption) (*Breaker, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("breaker config: %w", err)
	}
	b := &Breaker{cfg: cfg, clock: RealClock{}, isFailure: isFailure}
	for _, opt := range opts {
		opt(b)
	}
	return b, nil
}

// State is the current state; an open breaker whose pause is over reads as open
// until the next call moves it to half-open.
func (b *Breaker) State() BreakerState {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// Do runs fn if the breaker lets it through and counts its result.
func (b *Breaker) Do(ctx context.Context, fn func(ctx context.Context) error) error {
	generation, err := b.before(ctx)
	if err != nil {
		return err
	}
	err = fn(ctx)
	b.after(ctx, generation, err)
	return err
}

func (b *Breaker) before(ctx context.Context) (uint64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case StateOpen:
		if b.clock.Now().Sub(b.openedAt) < b.cfg.OpenTimeout {
			return 0, ErrBreakerOpen
		}
		b.transition(ctx, StateHalfOpen)
		fallthrough
	case StateHalfOpen:
		if b.probes >= b.cfg.HalfOpenSuccesses {
			return 0, ErrBreakerOpen
		}
		b.probes++
	case StateClosed:
	}
	return b.generation, nil
}

func (b *Breaker) after(ctx context.Context, generation uint64, err error) {
	failure := err != nil && b.isFailure(err)

	b.mu.Lock()
	defer b.mu.Unlock()

	if generation != b.generation {
		return // the breaker changed state while the call was in flight
	}
	switch b.state {
	case StateClosed:
		switch {
		case failure:
			b.failures++
			if b.failures >= b.cfg.FailureThreshold {
				b.transition(ctx, StateOpen)
			}
		case err == nil:
			b.failures = 0
		}
	case StateHalfOpen:
		switch {
		case failure:
			b.transition(ctx, StateOpen)
		case err == nil:
			b.successes++
			if b.successes >= b.cfg.HalfOpenSuccesses {
				b.transition(ctx, StateClosed)
			}
		default:
			// A probe that failed for its own reasons (a rejected request)
			// proved nothing: give its slot back.
			b.probes--
		}
	case StateOpen:
	}
}

// transition changes the state. The caller holds mu.
func (b *Breaker) transition(ctx context.Context, to BreakerState) {
	from := b.state
	b.state = to
	b.generation++
	b.failures, b.probes, b.successes = 0, 0, 0
	if to == StateOpen {
		b.openedAt = b.clock.Now()
	}
	if b.onChange != nil {
		b.onChange(ctx, from, to)
	}
}
