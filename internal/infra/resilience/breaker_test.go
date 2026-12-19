package resilience_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Zuneve/template/internal/infra/resilience"
	"github.com/Zuneve/template/internal/infra/resilience/clocktest"
)

func newBreaker(t *testing.T, clock *clocktest.Clock, seen *[]string) *resilience.Breaker {
	t.Helper()

	b, err := resilience.NewBreaker(
		resilience.BreakerConfig{FailureThreshold: 3, OpenTimeout: 10 * time.Second, HalfOpenSuccesses: 2},
		func(err error) bool { return errors.Is(err, errTemporary) },
		resilience.WithBreakerClock(clock),
		resilience.WithStateObserver(func(_ context.Context, from, to resilience.BreakerState) {
			*seen = append(*seen, from.String()+"->"+to.String())
		}),
	)
	require.NoError(t, err)
	return b
}

func fail(context.Context) error { return errTemporary }
func ok(context.Context) error   { return nil }

func TestBreaker_FullCycleClosedOpenHalfOpenClosed(t *testing.T) {
	clock := clocktest.New(time.Now())
	var seen []string
	b := newBreaker(t, clock, &seen)

	for range 3 {
		require.ErrorIs(t, b.Do(t.Context(), fail), errTemporary)
	}
	require.Equal(t, resilience.StateOpen, b.State())

	called := false
	err := b.Do(t.Context(), func(context.Context) error { called = true; return nil })
	require.ErrorIs(t, err, resilience.ErrBreakerOpen)
	require.False(t, called, "an open breaker does not touch the network")

	clock.Advance(10 * time.Second)
	require.NoError(t, b.Do(t.Context(), ok))
	require.Equal(t, resilience.StateHalfOpen, b.State(), "one success is not enough yet")
	require.NoError(t, b.Do(t.Context(), ok))
	require.Equal(t, resilience.StateClosed, b.State())

	require.Equal(t, []string{"closed->open", "open->half_open", "half_open->closed"}, seen)
}

func TestBreaker_FailedProbeSendsItBackToOpen(t *testing.T) {
	clock := clocktest.New(time.Now())
	var seen []string
	b := newBreaker(t, clock, &seen)
	for range 3 {
		_ = b.Do(t.Context(), fail)
	}

	clock.Advance(10 * time.Second)
	require.ErrorIs(t, b.Do(t.Context(), fail), errTemporary)
	require.Equal(t, resilience.StateOpen, b.State())

	require.ErrorIs(t, b.Do(t.Context(), ok), resilience.ErrBreakerOpen, "and the pause starts again")
	clock.Advance(9 * time.Second)
	require.ErrorIs(t, b.Do(t.Context(), ok), resilience.ErrBreakerOpen)
	clock.Advance(time.Second)
	require.NoError(t, b.Do(t.Context(), ok))
}

func TestBreaker_SuccessResetsTheFailureCount(t *testing.T) {
	clock := clocktest.New(time.Now())
	var seen []string
	b := newBreaker(t, clock, &seen)

	for range 10 {
		_ = b.Do(t.Context(), fail)
		_ = b.Do(t.Context(), fail)
		require.NoError(t, b.Do(t.Context(), ok))
	}
	require.Equal(t, resilience.StateClosed, b.State(), "only failures in a row open the breaker")
	require.Empty(t, seen)
}

func TestBreaker_ARejectedRequestIsNotAFailureOfTheNeighbour(t *testing.T) {
	clock := clocktest.New(time.Now())
	var seen []string
	b := newBreaker(t, clock, &seen)

	for range 10 {
		require.ErrorIs(t, b.Do(t.Context(), func(context.Context) error { return errFatal }), errFatal)
	}
	require.Equal(t, resilience.StateClosed, b.State())
}

func TestBreaker_HalfOpenLetsOnlyTheProbesIn(t *testing.T) {
	clock := clocktest.New(time.Now())
	var seen []string
	b := newBreaker(t, clock, &seen)
	for range 3 {
		_ = b.Do(t.Context(), fail)
	}
	clock.Advance(10 * time.Second)

	release := make(chan struct{})
	started := make(chan struct{}, 2)
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = b.Do(t.Context(), func(context.Context) error {
				started <- struct{}{}
				<-release
				return nil
			})
		}()
	}
	<-started
	<-started

	require.ErrorIs(t, b.Do(t.Context(), ok), resilience.ErrBreakerOpen, "both probe slots are taken")
	close(release)
	wg.Wait()
	require.Equal(t, resilience.StateClosed, b.State())
}

func TestBreaker_ConcurrentUseIsRaceFree(t *testing.T) {
	clock := clocktest.New(time.Now())
	var seen []resilience.BreakerState
	var mu sync.Mutex
	b, err := resilience.NewBreaker(
		resilience.BreakerConfig{FailureThreshold: 5, OpenTimeout: time.Second, HalfOpenSuccesses: 2},
		func(error) bool { return true },
		resilience.WithBreakerClock(clock),
		resilience.WithStateObserver(func(_ context.Context, _, to resilience.BreakerState) {
			mu.Lock()
			defer mu.Unlock()
			seen = append(seen, to)
		}),
	)
	require.NoError(t, err)

	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 200 {
				_ = b.Do(t.Context(), func(context.Context) error {
					if (i+j)%3 == 0 {
						return nil
					}
					return errTemporary
				})
				clock.Advance(10 * time.Millisecond)
			}
		}()
	}
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	require.NotEmpty(t, seen)
}

func TestBreakerConfig_Validate(t *testing.T) {
	bad := []resilience.BreakerConfig{
		{FailureThreshold: 0, OpenTimeout: time.Second, HalfOpenSuccesses: 1},
		{FailureThreshold: 1, OpenTimeout: 0, HalfOpenSuccesses: 1},
		{FailureThreshold: 1, OpenTimeout: time.Second, HalfOpenSuccesses: 0},
	}
	for _, cfg := range bad {
		_, err := resilience.NewBreaker(cfg, func(error) bool { return true })
		require.Error(t, err)
	}
}
