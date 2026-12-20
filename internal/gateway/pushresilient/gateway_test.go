package pushresilient_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/Zuneve/template/internal/gateway/pushresilient"
	"github.com/Zuneve/template/internal/infra/resilience"
	"github.com/Zuneve/template/internal/infra/resilience/clocktest"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

var (
	errServer  = errors.New("503")
	errBad     = errors.New("400")
	errLimited = errors.New("429")

	driverID = uuid.MustParse("8860b315-ec86-42eb-a17c-7c163d721ff5")
	tripID   = uuid.MustParse("1f0a9c62-4a1c-4f2e-9d33-2a4bb0f0b111")
)

// retryable mimics a client's policy: 503 and 429 are repeated, 400 is not.
func retryable(err error) (bool, time.Duration) {
	switch {
	case errors.Is(err, errServer):
		return true, 0
	case errors.Is(err, errLimited):
		return true, 1500 * time.Millisecond
	}
	return false, 0
}

type fakePusher struct {
	mu     sync.Mutex
	script []error // result of call n; calls past the end succeed
	calls  int
	closed bool
}

func (f *fakePusher) RequestPosition(context.Context, uuid.UUID, uuid.UUID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.calls <= len(f.script) {
		return f.script[f.calls-1]
	}
	return nil
}

func (f *fakePusher) Close() { f.closed = true }

func (f *fakePusher) Calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

type fakeMetrics struct {
	retries     atomic.Int64
	mu          sync.Mutex
	decisions   map[string]int
	transitions []string
}

func (m *fakeMetrics) PushRetry(context.Context) { m.retries.Add(1) }

func (m *fakeMetrics) RateLimitDecision(_ context.Context, result string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.decisions == nil {
		m.decisions = map[string]int{}
	}
	m.decisions[result]++
}

func (m *fakeMetrics) BreakerTransition(_ context.Context, from, to string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.transitions = append(m.transitions, from+"->"+to)
}

type setup struct {
	gw      *pushresilient.Gateway
	pusher  *fakePusher
	metrics *fakeMetrics
	clock   *clocktest.Clock
}

func newSetup(t *testing.T, script []error, mutate ...func(*pushresilient.Params)) setup {
	t.Helper()

	s := setup{pusher: &fakePusher{script: script}, metrics: &fakeMetrics{}, clock: clocktest.New(time.Now())}
	p := pushresilient.Params{
		Next:      s.pusher,
		Retryable: retryable,
		Backoff: resilience.BackoffConfig{
			MaxAttempts: 3, Initial: 100 * time.Millisecond, Max: 2 * time.Second, Multiplier: 2, Jitter: 0,
		},
		RPS:     1000,
		Burst:   1000,
		Metrics: s.metrics,
		Clock:   s.clock,
	}
	for _, m := range mutate {
		m(&p)
	}
	gw, err := pushresilient.New(p)
	require.NoError(t, err)
	s.gw = gw
	return s
}

func TestGateway_SuccessIsOneCallAndNoWaiting(t *testing.T) {
	s := newSetup(t, nil)

	require.NoError(t, s.gw.RequestPosition(t.Context(), driverID, tripID))

	require.Equal(t, 1, s.pusher.Calls())
	require.Empty(t, s.clock.Sleeps())
	require.Zero(t, s.metrics.retries.Load())
}

func TestGateway_RetriesServerErrorsWithGrowingPauses(t *testing.T) {
	s := newSetup(t, []error{errServer, errServer, nil})

	require.NoError(t, s.gw.RequestPosition(t.Context(), driverID, tripID))

	require.Equal(t, 3, s.pusher.Calls())
	require.Equal(t, []time.Duration{100 * time.Millisecond, 200 * time.Millisecond}, s.clock.Sleeps())
	require.EqualValues(t, 2, s.metrics.retries.Load())
}

func TestGateway_GivesUpAfterMaxAttempts(t *testing.T) {
	s := newSetup(t, []error{errServer, errServer, errServer, errServer})

	err := s.gw.RequestPosition(t.Context(), driverID, tripID)

	require.ErrorIs(t, err, errServer)
	require.Equal(t, 3, s.pusher.Calls())
}

func TestGateway_NeverRetriesARejectedRequest(t *testing.T) {
	s := newSetup(t, []error{errBad})

	err := s.gw.RequestPosition(t.Context(), driverID, tripID)

	require.ErrorIs(t, err, errBad)
	require.Equal(t, 1, s.pusher.Calls(), "a 4xx will be a 4xx again")
	require.Empty(t, s.clock.Sleeps())
}

func TestGateway_RetryAfterOf429IsUsedInsteadOfBackoff(t *testing.T) {
	s := newSetup(t, []error{errLimited, nil})

	require.NoError(t, s.gw.RequestPosition(t.Context(), driverID, tripID))

	require.Equal(t, []time.Duration{1500 * time.Millisecond}, s.clock.Sleeps())
}

func TestGateway_RetryAfterBeyondTheBudgetFreesTheWorkerAtOnce(t *testing.T) {
	s := newSetup(t, []error{errLimited, nil})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	err := s.gw.RequestPosition(ctx, driverID, tripID)

	require.ErrorIs(t, err, errLimited)
	require.Equal(t, 1, s.pusher.Calls(), "the 1.5s pause does not fit into a 1s budget")
	require.Empty(t, s.clock.Sleeps())
}

func TestGateway_EveryRetryTakesAToken(t *testing.T) {
	s := newSetup(t, []error{errServer, errServer, nil}, func(p *pushresilient.Params) {
		p.RPS, p.Burst = 1, 10
	})

	require.NoError(t, s.gw.RequestPosition(t.Context(), driverID, tripID))

	require.Equal(t, 3, s.metrics.decisions[resilience.DecisionAllowed], "three calls to the neighbour, three tokens")
}

func TestGateway_RateLimitRejectsWhenTheTokenIsBeyondTheDeadline(t *testing.T) {
	s := newSetup(t, nil, func(p *pushresilient.Params) { p.RPS, p.Burst = 1, 1 })
	require.NoError(t, s.gw.RequestPosition(t.Context(), driverID, tripID))

	ctx, cancel := context.WithDeadline(t.Context(), s.clock.Now().Add(200*time.Millisecond))
	defer cancel()
	err := s.gw.RequestPosition(ctx, driverID, tripID)

	require.ErrorIs(t, err, resilience.ErrRateLimited)
	require.Equal(t, 1, s.pusher.Calls(), "the neighbour was not called")
	require.Equal(t, 1, s.metrics.decisions[resilience.DecisionRejected])
	require.Empty(t, s.clock.Sleeps(), "and not retried: the budget is gone")
}

func TestGateway_RateLimitWaitsWhenTheTokenFitsTheDeadline(t *testing.T) {
	s := newSetup(t, nil, func(p *pushresilient.Params) { p.RPS, p.Burst = 10, 1 })
	require.NoError(t, s.gw.RequestPosition(t.Context(), driverID, tripID))

	require.NoError(t, s.gw.RequestPosition(t.Context(), driverID, tripID))

	require.Equal(t, []time.Duration{100 * time.Millisecond}, s.clock.Sleeps())
	require.Equal(t, 1, s.metrics.decisions[resilience.DecisionDelayed])
}

func breakerConfig() *resilience.BreakerConfig {
	return &resilience.BreakerConfig{FailureThreshold: 3, OpenTimeout: 10 * time.Second, HalfOpenSuccesses: 1}
}

func TestGateway_BreakerStopsCallsToADeadNeighbourAndRecovers(t *testing.T) {
	s := newSetup(t, []error{errServer, errServer, errServer}, func(p *pushresilient.Params) {
		p.Breaker = breakerConfig()
	})

	// One task: three failed attempts open the breaker.
	require.ErrorIs(t, s.gw.RequestPosition(t.Context(), driverID, tripID), errServer)
	require.Equal(t, 3, s.pusher.Calls())

	// The next tasks are refused without a call and without a pause.
	sleeps := len(s.clock.Sleeps())
	err := s.gw.RequestPosition(t.Context(), driverID, tripID)
	require.ErrorIs(t, err, resilience.ErrBreakerOpen)
	require.Equal(t, 3, s.pusher.Calls(), "an open breaker does not reach the neighbour")
	require.Len(t, s.clock.Sleeps(), sleeps, "the worker is free at once")

	// After the pause a probe goes through, succeeds and closes the breaker.
	s.clock.Advance(10 * time.Second)
	require.NoError(t, s.gw.RequestPosition(t.Context(), driverID, tripID))
	require.Equal(t, 4, s.pusher.Calls())
	require.Equal(t, []string{"closed->open", "open->half_open", "half_open->closed"}, s.metrics.transitions)
}

func TestGateway_RejectedRequestsDoNotOpenTheBreaker(t *testing.T) {
	s := newSetup(t, []error{errBad, errBad, errBad, errBad}, func(p *pushresilient.Params) {
		p.Breaker = breakerConfig()
	})

	for range 4 {
		require.ErrorIs(t, s.gw.RequestPosition(t.Context(), driverID, tripID), errBad)
	}

	require.Equal(t, 4, s.pusher.Calls(), "the neighbour is fine, the requests are not")
	require.Empty(t, s.metrics.transitions)
}

func TestGateway_ConcurrentTasksAreRaceFree(t *testing.T) {
	s := newSetup(t, nil, func(p *pushresilient.Params) { p.Breaker = breakerConfig() })

	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				require.NoError(t, s.gw.RequestPosition(t.Context(), driverID, tripID))
			}
		}()
	}
	wg.Wait()

	require.Equal(t, 800, s.pusher.Calls())
}

func TestGateway_CloseClosesTheClient(t *testing.T) {
	s := newSetup(t, nil)
	s.gw.Close()
	require.True(t, s.pusher.closed)
}

func TestNew_RejectsBrokenSettings(t *testing.T) {
	good := pushresilient.Params{
		Next: &fakePusher{}, Retryable: retryable, Metrics: &fakeMetrics{}, RPS: 1, Burst: 1,
		Backoff: resilience.BackoffConfig{MaxAttempts: 1, Initial: time.Millisecond, Max: time.Millisecond, Multiplier: 1},
	}
	for name, mutate := range map[string]func(*pushresilient.Params){
		"backoff": func(p *pushresilient.Params) { p.Backoff.MaxAttempts = 0 },
		"limiter": func(p *pushresilient.Params) { p.RPS = 0 },
		"breaker": func(p *pushresilient.Params) { p.Breaker = &resilience.BreakerConfig{} },
	} {
		t.Run(name, func(t *testing.T) {
			p := good
			mutate(&p)
			_, err := pushresilient.New(p)
			require.Error(t, err)
		})
	}
	_, err := pushresilient.New(good)
	require.NoError(t, err)
}
