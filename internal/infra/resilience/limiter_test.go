package resilience_test

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"

	"github.com/Zuneve/template/internal/infra/resilience"
	"github.com/Zuneve/template/internal/infra/resilience/clocktest"
)

func newLimiter(t *testing.T, rps float64, burst int, clock *clocktest.Clock, opts ...resilience.LimiterOption) *resilience.Limiter {
	t.Helper()

	l, err := resilience.NewLimiter(rps, burst, append([]resilience.LimiterOption{resilience.WithLimiterClock(clock)}, opts...)...)
	require.NoError(t, err)
	return l
}

func TestLimiter_RejectsBadParameters(t *testing.T) {
	for _, rps := range []float64{0, -1} {
		_, err := resilience.NewLimiter(rps, 1)
		require.Error(t, err)
	}
	_, err := resilience.NewLimiter(10, 0)
	require.Error(t, err)
}

func TestLimiter_BurstGoesThroughAtOnceThenTheBucketIsEmpty(t *testing.T) {
	clock := clocktest.New(time.Now())
	l := newLimiter(t, 10, 5, clock)

	for i := range 5 {
		require.True(t, l.Allow(), "token %d of the burst", i)
	}
	require.False(t, l.Allow(), "the burst is spent")
}

func TestLimiter_PassesAboutRpsPerSecond(t *testing.T) {
	clock := clocktest.New(time.Now())
	l := newLimiter(t, 10, 1, clock)

	allowed := 0
	// A caller that keeps knocking every millisecond for ten seconds.
	for range 10_000 {
		if l.Allow() {
			allowed++
		}
		clock.Advance(time.Millisecond)
	}
	require.InDelta(t, 100, allowed, 2, "10 rps for 10s is 100 calls (plus the one token the bucket began with)")
}

func TestLimiter_TokensComeBackWithTimeButNeverAboveBurst(t *testing.T) {
	clock := clocktest.New(time.Now())
	l := newLimiter(t, 10, 3, clock)
	for range 3 {
		require.True(t, l.Allow())
	}

	clock.Advance(100 * time.Millisecond) // one token
	require.True(t, l.Allow())
	require.False(t, l.Allow())

	clock.Advance(time.Hour) // a long pause does not store up more than burst
	for range 3 {
		require.True(t, l.Allow())
	}
	require.False(t, l.Allow())
}

func TestLimiter_AgreesWithTheReferenceImplementation(t *testing.T) {
	start := time.Now()
	clock := clocktest.New(start)
	ours := newLimiter(t, 7, 4, clock)
	ref := rate.NewLimiter(rate.Limit(7), 4)

	// The same pattern of calls, at the same instants, must be decided the same way.
	for i := range 2000 {
		now := start.Add(time.Duration(i) * 13 * time.Millisecond)
		clock.Advance(now.Sub(clock.Now()))
		require.Equal(t, ref.AllowN(now, 1), ours.Allow(), "call %d at %s", i, now.Sub(start))
	}
}

func TestLimiter_WaitSleepsUntilTheTokenIsDue(t *testing.T) {
	clock := clocktest.New(time.Now())
	l := newLimiter(t, 10, 1, clock)

	require.NoError(t, l.Wait(t.Context()), "the bucket starts full")
	require.Empty(t, clock.Sleeps())

	require.NoError(t, l.Wait(t.Context()))
	require.NoError(t, l.Wait(t.Context()))
	require.Equal(t, []time.Duration{100 * time.Millisecond, 100 * time.Millisecond}, clock.Sleeps(),
		"one after another: every call waits one slot for its token")
}

func TestLimiter_WaitRejectsWhenTheTokenComesAfterTheDeadline(t *testing.T) {
	now := time.Now()
	clock := clocktest.New(now)
	var results []string
	l := newLimiter(t, 1, 1, clock, resilience.WithDecisionObserver(func(_ context.Context, r string) { results = append(results, r) }))
	require.NoError(t, l.Wait(t.Context()))

	ctx, cancel := context.WithDeadline(t.Context(), now.Add(300*time.Millisecond))
	defer cancel()
	err := l.Wait(ctx)

	require.ErrorIs(t, err, resilience.ErrRateLimited)
	require.Empty(t, clock.Sleeps(), "a call that cannot make it does not sleep")
	require.Equal(t, []string{resilience.DecisionAllowed, resilience.DecisionRejected}, results)

	// The rejected call took nothing from the bucket: after one second a token is there.
	clock.Advance(time.Second)
	require.True(t, l.Allow())
}

func TestLimiter_WaitObserverSeesAllThreeResults(t *testing.T) {
	clock := clocktest.New(time.Now())
	var results []string
	l := newLimiter(t, 10, 1, clock, resilience.WithDecisionObserver(func(_ context.Context, r string) { results = append(results, r) }))

	require.NoError(t, l.Wait(t.Context()))
	require.NoError(t, l.Wait(t.Context()))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, l.Wait(ctx), context.Canceled)

	require.Equal(t, []string{resilience.DecisionAllowed, resilience.DecisionDelayed, resilience.DecisionRejected}, results)
}

func TestLimiter_CancelledWaitReturnsItsToken(t *testing.T) {
	l, err := resilience.NewLimiter(1, 1)
	require.NoError(t, err)
	require.NoError(t, l.Wait(t.Context()))

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- l.Wait(ctx) }()
	time.AfterFunc(20*time.Millisecond, cancel)

	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled, "the wait for a token is not forever")
	case <-time.After(5 * time.Second):
		t.Fatal("Wait ignored the cancelled context")
	}
}

func TestLimiter_ConcurrentCallsDoNotBreakTheCount(t *testing.T) {
	clock := clocktest.New(time.Now())
	l := newLimiter(t, 10, 50, clock)

	var allowed atomic.Int64
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				if l.Allow() {
					allowed.Add(1)
				}
			}
		}()
	}
	wg.Wait()

	require.Equal(t, int64(50), allowed.Load(), "exactly the burst, not a token more, under -race")
}

func TestLimiter_ConcurrentWaitsAreSpacedByTheRate(t *testing.T) {
	clock := clocktest.New(time.Now())
	clock.Freeze() // all callers arrive at the same instant
	l := newLimiter(t, 100, 1, clock)

	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			require.NoError(t, l.Wait(t.Context()))
		}()
	}
	wg.Wait()

	// 20 calls at 100 rps with one token in the bucket: 19 of them waited,
	// and together they reserved 19 consecutive 10ms slots.
	sleeps := clock.Sleeps()
	slices.Sort(sleeps)
	var want []time.Duration
	for i := 1; i <= 19; i++ {
		want = append(want, time.Duration(i)*10*time.Millisecond)
	}
	require.Equal(t, want, sleeps, "10, 20, ... 190ms: no two calls got the same slot")
}
