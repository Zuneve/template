package resilience_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Zuneve/template/internal/infra/resilience"
	"github.com/Zuneve/template/internal/infra/resilience/clocktest"
)

var (
	errTemporary = errors.New("temporary")
	errFatal     = errors.New("fatal")
)

func classify(err error) resilience.Decision {
	return resilience.Decision{Retry: errors.Is(err, errTemporary)}
}

func policy() resilience.BackoffConfig {
	return resilience.BackoffConfig{
		MaxAttempts: 5,
		Initial:     100 * time.Millisecond,
		Max:         2 * time.Second,
		Multiplier:  2,
		Jitter:      0.2,
	}
}

func newRetrier(t *testing.T, cfg resilience.BackoffConfig, clock *clocktest.Clock, opts ...resilience.RetrierOption) *resilience.Retrier {
	t.Helper()

	opts = append([]resilience.RetrierOption{
		resilience.WithClock(clock),
		resilience.WithRandom(func() float64 { return 0.5 }), // the middle of the corridor: no jitter
	}, opts...)
	r, err := resilience.NewRetrier(cfg, classify, opts...)
	require.NoError(t, err)
	return r
}

func TestBackoffConfig_DelayFollowsTheFormula(t *testing.T) {
	cfg := policy()
	cfg.Max = time.Second

	// initial * multiplier^attempt, capped at max.
	want := []time.Duration{
		100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond,
		800 * time.Millisecond, time.Second, time.Second,
	}
	for attempt, w := range want {
		require.Equal(t, w, cfg.Delay(attempt, 0.5), "attempt %d", attempt)
	}
}

func TestBackoffConfig_JitterStaysInTheCorridor(t *testing.T) {
	cfg := policy()

	require.Equal(t, 80*time.Millisecond, cfg.Delay(0, 0), "the bottom of the corridor is -20%")
	require.Equal(t, 100*time.Millisecond, cfg.Delay(0, 0.5))
	require.InDelta(t, float64(120*time.Millisecond), float64(cfg.Delay(0, 0.999999)), float64(time.Millisecond), "the top is +20%")

	for attempt := range 10 {
		for _, random := range []float64{0, 0.1, 0.25, 0.5, 0.75, 0.9, 0.999999} {
			d := cfg.Delay(attempt, random)
			require.GreaterOrEqual(t, d, time.Duration(0), "never negative")
			require.LessOrEqual(t, d, cfg.Max, "never above max, jitter included")
		}
	}
}

func TestBackoffConfig_NoJitterIsExact(t *testing.T) {
	cfg := policy()
	cfg.Jitter = 0
	for _, random := range []float64{0, 0.3, 0.99} {
		require.Equal(t, 200*time.Millisecond, cfg.Delay(1, random))
	}
}

func TestBackoffConfig_HugeAttemptDoesNotOverflow(t *testing.T) {
	require.Equal(t, 2*time.Second, policy().Delay(10_000, 0.5))
}

func TestBackoffConfig_Validate(t *testing.T) {
	bad := map[string]func(*resilience.BackoffConfig){
		"no attempts":     func(c *resilience.BackoffConfig) { c.MaxAttempts = 0 },
		"zero initial":    func(c *resilience.BackoffConfig) { c.Initial = 0 },
		"max below start": func(c *resilience.BackoffConfig) { c.Max = time.Millisecond },
		"shrinking":       func(c *resilience.BackoffConfig) { c.Multiplier = 0.5 },
		"negative jitter": func(c *resilience.BackoffConfig) { c.Jitter = -0.1 },
		"huge jitter":     func(c *resilience.BackoffConfig) { c.Jitter = 1.5 },
	}
	for name, mutate := range bad {
		t.Run(name, func(t *testing.T) {
			cfg := policy()
			mutate(&cfg)
			require.Error(t, cfg.Validate())
			_, err := resilience.NewRetrier(cfg, classify)
			require.Error(t, err)
		})
	}
	require.NoError(t, policy().Validate())
}

func TestRetrier_WaitsTheCalculatedDelaysBetweenAttempts(t *testing.T) {
	clock := clocktest.New(time.Now())
	r := newRetrier(t, policy(), clock)

	calls := 0
	err := r.Do(t.Context(), func(context.Context) error {
		calls++
		if calls < 4 {
			return errTemporary
		}
		return nil
	})

	require.NoError(t, err)
	require.Equal(t, 4, calls)
	require.Equal(t, []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond}, clock.Sleeps())
}

func TestRetrier_StopsAtMaxAttemptsAndReturnsTheLastError(t *testing.T) {
	clock := clocktest.New(time.Now())
	cfg := policy()
	cfg.MaxAttempts = 3
	r := newRetrier(t, cfg, clock)

	calls := 0
	err := r.Do(t.Context(), func(context.Context) error {
		calls++
		return errTemporary
	})

	require.ErrorIs(t, err, errTemporary)
	require.Equal(t, 3, calls, "the first call and two retries")
	require.Len(t, clock.Sleeps(), 2, "no pause after the last attempt")
}

func TestRetrier_DoesNotRetryAnErrorThatCannotGetBetter(t *testing.T) {
	clock := clocktest.New(time.Now())
	r := newRetrier(t, policy(), clock)

	calls := 0
	err := r.Do(t.Context(), func(context.Context) error {
		calls++
		return errFatal
	})

	require.ErrorIs(t, err, errFatal)
	require.Equal(t, 1, calls)
	require.Empty(t, clock.Sleeps())
}

func TestRetrier_RetryAfterReplacesTheCalculatedDelay(t *testing.T) {
	clock := clocktest.New(time.Now())
	r, err := resilience.NewRetrier(policy(), func(error) resilience.Decision {
		return resilience.Decision{Retry: true, After: 750 * time.Millisecond}
	}, resilience.WithClock(clock))
	require.NoError(t, err)

	calls := 0
	require.NoError(t, r.Do(t.Context(), func(context.Context) error {
		calls++
		if calls == 1 {
			return errTemporary
		}
		return nil
	}))

	require.Equal(t, []time.Duration{750 * time.Millisecond}, clock.Sleeps(), "the neighbour's value, not ours")
}

func TestRetrier_CancelledContextStopsTheRetriesAtOnce(t *testing.T) {
	clock := clocktest.New(time.Now())
	r := newRetrier(t, policy(), clock)
	ctx, cancel := context.WithCancel(t.Context())

	calls := 0
	err := r.Do(ctx, func(context.Context) error {
		calls++
		cancel()
		return errTemporary
	})

	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, err, errTemporary, "the cause of the last failure is kept")
	require.Equal(t, 1, calls)
	require.Empty(t, clock.Sleeps())
}

func TestRetrier_RealWaitIsInterruptedByTheContext(t *testing.T) {
	cfg := policy()
	cfg.Initial, cfg.Max = time.Hour, time.Hour
	r, err := resilience.NewRetrier(cfg, classify)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- r.Do(ctx, func(context.Context) error { return errTemporary })
	}()
	time.AfterFunc(20*time.Millisecond, cancel)

	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("the retrier kept sleeping after the context was cancelled")
	}
}

func TestRetrier_GivesUpWhenThePauseWouldEndAfterTheDeadline(t *testing.T) {
	now := time.Now()
	clock := clocktest.New(now)
	r := newRetrier(t, policy(), clock)
	ctx, cancel := context.WithDeadline(t.Context(), now.Add(50*time.Millisecond))
	defer cancel()

	calls := 0
	err := r.Do(ctx, func(context.Context) error {
		calls++
		return errTemporary
	})

	require.ErrorIs(t, err, errTemporary)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, 1, calls, "a 100ms pause does not fit into 50ms")
	require.Empty(t, clock.Sleeps(), "and the worker is not held for it")
}

func TestRetrier_OnRetryHookSeesEveryPause(t *testing.T) {
	clock := clocktest.New(time.Now())
	var attempts []int
	r := newRetrier(t, policy(), clock, resilience.WithOnRetry(func(_ context.Context, attempt int, _ time.Duration, err error) {
		require.ErrorIs(t, err, errTemporary)
		attempts = append(attempts, attempt)
	}))

	calls := 0
	require.NoError(t, r.Do(t.Context(), func(context.Context) error {
		calls++
		if calls < 3 {
			return errTemporary
		}
		return nil
	}))
	require.Equal(t, []int{1, 2}, attempts)
}
