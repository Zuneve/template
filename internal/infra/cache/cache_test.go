package cache_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Zuneve/template/internal/infra/cache"
)

type observer struct {
	mu        sync.Mutex
	requests  map[string]int
	evictions map[string]int
}

func (o *observer) Request(_ context.Context, result string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.requests == nil {
		o.requests = map[string]int{}
	}
	o.requests[result]++
}

func (o *observer) Eviction(_ context.Context, reason string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.evictions == nil {
		o.evictions = map[string]int{}
	}
	o.evictions[reason]++
}

func (o *observer) requestsOf(result string) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.requests[result]
}

func (o *observer) evictionsOf(reason string) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.evictions[reason]
}

// manualTime is a clock that moves only when the test says so.
type manualTime struct {
	mu  sync.Mutex
	now time.Time
}

func (m *manualTime) Now() time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.now
}

func (m *manualTime) Advance(d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.now = m.now.Add(d)
}

type harness struct {
	cache *cache.Cache[string]
	obs   *observer
	time  *manualTime
}

func newHarness(t *testing.T, mutate ...func(*cache.Config)) harness {
	t.Helper()

	h := harness{obs: &observer{}, time: &manualTime{now: time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)}}
	cfg := cache.Config{
		Shards: 1, TTL: time.Minute, MaxEntries: 3, CleanupInterval: time.Hour,
		Observer: h.obs, Now: h.time.Now,
	}
	for _, m := range mutate {
		m(&cfg)
	}
	c, err := cache.New[string](cfg)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	h.cache = c
	return h
}

func loaderOf(value string, calls *atomic.Int64) func(context.Context) (string, error) {
	return func(context.Context) (string, error) {
		calls.Add(1)
		return value, nil
	}
}

func TestNew_RejectsBadConfig(t *testing.T) {
	good := cache.Config{Shards: 4, TTL: time.Second, MaxEntries: 8, CleanupInterval: time.Second}
	bad := map[string]func(*cache.Config){
		"no shards":          func(c *cache.Config) { c.Shards = 0 },
		"no ttl":             func(c *cache.Config) { c.TTL = 0 },
		"fewer than shards":  func(c *cache.Config) { c.MaxEntries = 3 },
		"no cleanup":         func(c *cache.Config) { c.CleanupInterval = 0 },
		"negative cleanup":   func(c *cache.Config) { c.CleanupInterval = -1 },
		"negative max items": func(c *cache.Config) { c.MaxEntries = -1 },
	}
	for name, mutate := range bad {
		t.Run(name, func(t *testing.T) {
			cfg := good
			mutate(&cfg)
			_, err := cache.New[string](cfg)
			require.Error(t, err)
		})
	}
}

func TestCache_HitAndMiss(t *testing.T) {
	h := newHarness(t)
	var calls atomic.Int64

	v, err := h.cache.GetOrLoad(t.Context(), "a", loaderOf("one", &calls))
	require.NoError(t, err)
	require.Equal(t, "one", v)

	v, err = h.cache.GetOrLoad(t.Context(), "a", loaderOf("two", &calls))
	require.NoError(t, err)
	require.Equal(t, "one", v, "the second call is served from the cache")

	require.EqualValues(t, 1, calls.Load())
	require.Equal(t, 1, h.obs.requestsOf(cache.ResultMiss))
	require.Equal(t, 1, h.obs.requestsOf(cache.ResultHit))
}

func TestCache_GetAndSet(t *testing.T) {
	h := newHarness(t)

	_, ok := h.cache.Get(t.Context(), "a")
	require.False(t, ok)

	h.cache.Set(t.Context(), "a", "one")
	v, ok := h.cache.Get(t.Context(), "a")
	require.True(t, ok)
	require.Equal(t, "one", v)
	require.Equal(t, 1, h.cache.Len())
}

func TestCache_ErrorIsNotCached(t *testing.T) {
	h := newHarness(t)
	errSource := errors.New("db down")
	var calls atomic.Int64

	_, err := h.cache.GetOrLoad(t.Context(), "a", func(context.Context) (string, error) {
		calls.Add(1)
		return "", errSource
	})
	require.ErrorIs(t, err, errSource)

	v, err := h.cache.GetOrLoad(t.Context(), "a", loaderOf("one", &calls))
	require.NoError(t, err)
	require.Equal(t, "one", v)
	require.EqualValues(t, 2, calls.Load(), "a failure is asked again, not remembered")
}

func TestCache_EntryExpiresAfterTTL(t *testing.T) {
	h := newHarness(t)
	var calls atomic.Int64
	_, _ = h.cache.GetOrLoad(t.Context(), "a", loaderOf("one", &calls))

	h.time.Advance(59 * time.Second)
	_, _ = h.cache.GetOrLoad(t.Context(), "a", loaderOf("two", &calls))
	require.EqualValues(t, 1, calls.Load(), "still fresh")

	h.time.Advance(time.Second)
	v, _ := h.cache.GetOrLoad(t.Context(), "a", loaderOf("two", &calls))
	require.Equal(t, "two", v, "the TTL is over: loaded again")
	require.EqualValues(t, 2, calls.Load())
	require.Equal(t, 1, h.obs.evictionsOf(cache.EvictExpired))
}

func TestCache_EvictsTheLeastRecentlyUsedWhenFull(t *testing.T) {
	h := newHarness(t) // one shard, three entries
	ctx := t.Context()
	h.cache.Set(ctx, "a", "A")
	h.cache.Set(ctx, "b", "B")
	h.cache.Set(ctx, "c", "C")

	_, ok := h.cache.Get(ctx, "a") // a is the freshest now, b the oldest
	require.True(t, ok)
	h.cache.Set(ctx, "d", "D")

	_, ok = h.cache.Get(ctx, "b")
	require.False(t, ok, "b was the least recently used")
	for _, key := range []string{"a", "c", "d"} {
		_, ok = h.cache.Get(ctx, key)
		require.True(t, ok, key)
	}
	require.Equal(t, 3, h.cache.Len())
	require.Equal(t, 1, h.obs.evictionsOf(cache.EvictCapacity))
}

func TestCache_SizeNeverExceedsCapacity(t *testing.T) {
	h := newHarness(t, func(c *cache.Config) { c.Shards, c.MaxEntries = 4, 20 })

	for i := range 1000 {
		h.cache.Set(t.Context(), fmt.Sprintf("key-%d", i), "v")
	}

	require.LessOrEqual(t, h.cache.Len(), 20)
	require.Greater(t, h.obs.evictionsOf(cache.EvictCapacity), 900)
}

func TestCache_InvalidateRemovesTheEntry(t *testing.T) {
	h := newHarness(t)
	var calls atomic.Int64
	_, _ = h.cache.GetOrLoad(t.Context(), "a", loaderOf("old", &calls))

	h.cache.Invalidate(t.Context(), "a")

	v, err := h.cache.GetOrLoad(t.Context(), "a", loaderOf("new", &calls))
	require.NoError(t, err)
	require.Equal(t, "new", v)
	require.Equal(t, 1, h.obs.evictionsOf(cache.EvictInvalidated))

	h.cache.Invalidate(t.Context(), "never-stored")
	require.Equal(t, 1, h.obs.evictionsOf(cache.EvictInvalidated), "a key that was not there is not counted")
}

func TestCache_SingleFlight_HundredMissesMakeOneLoad(t *testing.T) {
	h := newHarness(t)
	var calls atomic.Int64
	release := make(chan struct{})
	started := make(chan struct{})

	load := func(context.Context) (string, error) { //nolint:unparam // the signature is fixed by GetOrLoad
		if calls.Add(1) == 1 {
			close(started)
		}
		<-release
		return "value", nil
	}

	const callers = 100
	var wg sync.WaitGroup
	results := make([]string, callers)
	for i := range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, err := h.cache.GetOrLoad(t.Context(), "same", load)
			require.NoError(t, err)
			results[i] = v
		}()
	}
	<-started
	require.Eventually(t, func() bool { return h.obs.requestsOf(cache.ResultShared) == callers-1 },
		5*time.Second, time.Millisecond, "99 callers are parked behind the first one")
	close(release)
	wg.Wait()

	require.EqualValues(t, 1, calls.Load(), "the source is asked once")
	for _, v := range results {
		require.Equal(t, "value", v)
	}
	require.Equal(t, 1, h.obs.requestsOf(cache.ResultMiss))
}

func TestCache_SingleFlight_SharesTheError(t *testing.T) {
	h := newHarness(t)
	errSource := errors.New("db down")
	release := make(chan struct{})
	started := make(chan struct{})
	var calls atomic.Int64

	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := h.cache.GetOrLoad(t.Context(), "k", func(context.Context) (string, error) {
				if calls.Add(1) == 1 {
					close(started)
				}
				<-release
				return "", errSource
			})
			require.ErrorIs(t, err, errSource)
		}()
	}
	<-started
	require.Eventually(t, func() bool { return h.obs.requestsOf(cache.ResultShared) == 9 }, 5*time.Second, time.Millisecond)
	close(release)
	wg.Wait()

	require.EqualValues(t, 1, calls.Load())
}

func TestCache_SingleFlight_WaiterStopsWaitingWhenItsContextEnds(t *testing.T) {
	h := newHarness(t)
	release := make(chan struct{})
	started := make(chan struct{})
	leaderDone := make(chan struct{})
	go func() {
		defer close(leaderDone)
		_, _ = h.cache.GetOrLoad(t.Context(), "k", func(context.Context) (string, error) {
			close(started)
			<-release
			return "v", nil
		})
	}()
	<-started

	ctx, cancel := context.WithCancel(t.Context())
	errc := make(chan error, 1)
	go func() {
		_, err := h.cache.GetOrLoad(ctx, "k", nil)
		errc <- err
	}()
	require.Eventually(t, func() bool { return h.obs.requestsOf(cache.ResultShared) == 1 }, 5*time.Second, time.Millisecond)
	cancel()

	require.ErrorIs(t, <-errc, context.Canceled)
	close(release)
	<-leaderDone
}

func TestCache_SingleFlight_LeaderHangingUpDoesNotFailTheOthers(t *testing.T) {
	h := newHarness(t)
	release := make(chan struct{})
	started := make(chan struct{})
	leaderCtx, hangUp := context.WithCancel(t.Context())

	var loadErr atomic.Value
	go func() {
		_, _ = h.cache.GetOrLoad(leaderCtx, "k", func(ctx context.Context) (string, error) {
			close(started)
			<-release
			loadErr.Store(fmt.Sprint(ctx.Err()))
			return "v", nil
		})
	}()
	<-started

	got := make(chan string, 1)
	go func() {
		v, err := h.cache.GetOrLoad(t.Context(), "k", nil)
		require.NoError(t, err)
		got <- v
	}()
	require.Eventually(t, func() bool { return h.obs.requestsOf(cache.ResultShared) == 1 }, 5*time.Second, time.Millisecond)
	hangUp()
	close(release)

	require.Equal(t, "v", <-got)
	require.Eventually(t, func() bool { return loadErr.Load() == "<nil>" }, 5*time.Second, time.Millisecond,
		"the load itself did not see the cancellation")
}

func TestCache_InvalidateDuringLoadKeepsTheStaleResultOut(t *testing.T) {
	h := newHarness(t)
	release := make(chan struct{})
	started := make(chan struct{})
	done := make(chan string, 1)

	go func() {
		v, _ := h.cache.GetOrLoad(t.Context(), "k", func(context.Context) (string, error) {
			close(started)
			<-release
			return "read before the commit", nil
		})
		done <- v
	}()
	<-started

	h.cache.Invalidate(t.Context(), "k") // the commit happened, the writer says so
	var calls atomic.Int64
	fresh, err := h.cache.GetOrLoad(t.Context(), "k", loaderOf("read after the commit", &calls))
	require.NoError(t, err)
	require.Equal(t, "read after the commit", fresh, "a lookup after the invalidation does not join the old load")

	close(release)
	require.Equal(t, "read before the commit", <-done, "the old loader's caller gets what it read")

	v, ok := h.cache.Get(t.Context(), "k")
	require.True(t, ok)
	require.Equal(t, "read after the commit", v, "and its stale result did not overwrite the fresh entry")
}

func TestCache_InvalidateDuringLoadWithNoFollowerStoresNothing(t *testing.T) {
	h := newHarness(t)
	release := make(chan struct{})
	started := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = h.cache.GetOrLoad(t.Context(), "k", func(context.Context) (string, error) {
			close(started)
			<-release
			return "stale", nil
		})
	}()
	<-started

	h.cache.Invalidate(t.Context(), "k")
	close(release)
	<-done

	_, ok := h.cache.Get(t.Context(), "k")
	require.False(t, ok)
}

func TestCache_PanickingLoaderWakesTheWaiters(t *testing.T) {
	h := newHarness(t)
	release := make(chan struct{})
	started := make(chan struct{})

	go func() {
		defer func() { _ = recover() }()
		_, _ = h.cache.GetOrLoad(t.Context(), "k", func(context.Context) (string, error) {
			close(started)
			<-release
			panic("boom")
		})
	}()
	<-started

	errc := make(chan error, 1)
	go func() {
		_, err := h.cache.GetOrLoad(t.Context(), "k", nil)
		errc <- err
	}()
	require.Eventually(t, func() bool { return h.obs.requestsOf(cache.ResultShared) == 1 }, 5*time.Second, time.Millisecond)
	close(release)

	require.Error(t, <-errc, "the waiter is not left hanging")
	var calls atomic.Int64
	v, err := h.cache.GetOrLoad(t.Context(), "k", loaderOf("ok", &calls))
	require.NoError(t, err)
	require.Equal(t, "ok", v, "and the key is not stuck")
}

func TestCache_SweepRemovesExpiredEntriesNobodyAsksFor(t *testing.T) {
	h := newHarness(t, func(c *cache.Config) { c.MaxEntries = 100 })
	for i := range 50 {
		h.cache.Set(t.Context(), fmt.Sprintf("old-%d", i), "v")
	}
	h.time.Advance(30 * time.Second)
	h.cache.Set(t.Context(), "young", "v")
	h.time.Advance(31 * time.Second) // old ones are 61s old, young one 31s

	h.cache.Sweep(t.Context())

	require.Equal(t, 1, h.cache.Len())
	require.Equal(t, 50, h.obs.evictionsOf(cache.EvictExpired))
	_, ok := h.cache.Get(t.Context(), "young")
	require.True(t, ok)
}

func TestCache_BackgroundSweepRunsOnItsOwn(t *testing.T) {
	c, err := cache.New[string](cache.Config{
		Shards: 2, TTL: 20 * time.Millisecond, MaxEntries: 100, CleanupInterval: 10 * time.Millisecond,
	})
	require.NoError(t, err)
	defer c.Close()

	for i := range 20 {
		c.Set(t.Context(), fmt.Sprintf("k-%d", i), "v")
	}

	require.Eventually(t, func() bool { return c.Len() == 0 }, 5*time.Second, 5*time.Millisecond,
		"expired entries are removed without anyone reading them")
}

func TestCache_CloseIsIdempotent(t *testing.T) {
	c, err := cache.New[string](cache.Config{Shards: 1, TTL: time.Second, MaxEntries: 1, CleanupInterval: time.Second})
	require.NoError(t, err)

	c.Close()
	c.Close()
}

func TestCache_ConcurrentUseAcrossShardsIsRaceFree(t *testing.T) {
	c, err := cache.New[int](cache.Config{Shards: 8, TTL: time.Minute, MaxEntries: 64, CleanupInterval: time.Millisecond})
	require.NoError(t, err)
	defer c.Close()

	var wg sync.WaitGroup
	for g := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 500 {
				key := fmt.Sprintf("k-%d", (g+i)%100)
				switch i % 4 {
				case 0:
					c.Invalidate(t.Context(), key)
				case 1:
					c.Set(t.Context(), key, i)
				default:
					_, _ = c.GetOrLoad(t.Context(), key, func(context.Context) (int, error) { return i, nil })
				}
			}
		}()
	}
	wg.Wait()

	require.LessOrEqual(t, c.Len(), 64)
}
