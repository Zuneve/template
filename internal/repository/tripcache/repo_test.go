package tripcache_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	domain "github.com/Zuneve/template/internal/domain/trip"
	"github.com/Zuneve/template/internal/infra/cache"
	"github.com/Zuneve/template/internal/repository/tripcache"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

var tripID = uuid.MustParse("1f0a9c62-4a1c-4f2e-9d33-2a4bb0f0b111")

type fakeSource struct {
	calls   atomic.Int64
	status  atomic.Value // domain.Status
	errMu   sync.Mutex
	err     error
	started chan struct{}
	release chan struct{}
}

func newSource(status domain.Status) *fakeSource {
	s := &fakeSource{}
	s.status.Store(status)
	return s
}

func (s *fakeSource) GetByID(context.Context, uuid.UUID) (domain.Trip, error) {
	s.calls.Add(1)
	if s.started != nil {
		select {
		case s.started <- struct{}{}:
		default:
		}
		<-s.release
	}
	s.errMu.Lock()
	err := s.err
	s.errMu.Unlock()
	if err != nil {
		return domain.Trip{}, err
	}
	finished := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	return domain.Trip{ID: tripID, Status: s.status.Load().(domain.Status), FinishedAt: &finished}, nil
}

func (s *fakeSource) setErr(err error) {
	s.errMu.Lock()
	defer s.errMu.Unlock()
	s.err = err
}

func newRepo(t *testing.T, src *fakeSource) *tripcache.Repository {
	t.Helper()

	c, err := cache.New[domain.Trip](cache.Config{Shards: 4, TTL: time.Minute, MaxEntries: 100, CleanupInterval: time.Minute})
	require.NoError(t, err)
	t.Cleanup(c.Close)
	return tripcache.New(src, c)
}

func TestGetByID_SecondReadComesFromTheCache(t *testing.T) {
	src := newSource(domain.StatusActive)
	repo := newRepo(t, src)

	for range 5 {
		trip, err := repo.GetByID(t.Context(), tripID)
		require.NoError(t, err)
		require.Equal(t, domain.StatusActive, trip.Status)
	}

	require.EqualValues(t, 1, src.calls.Load())
}

func TestInvalidate_NextReadSeesTheChange(t *testing.T) {
	src := newSource(domain.StatusActive)
	repo := newRepo(t, src)
	_, err := repo.GetByID(t.Context(), tripID)
	require.NoError(t, err)

	src.status.Store(domain.StatusCompleted) // the trip was finished and committed
	stale, _ := repo.GetByID(t.Context(), tripID)
	require.Equal(t, domain.StatusActive, stale.Status, "until the writer invalidates, the cache serves what it has")

	repo.Invalidate(t.Context(), tripID)
	fresh, err := repo.GetByID(t.Context(), tripID)

	require.NoError(t, err)
	require.Equal(t, domain.StatusCompleted, fresh.Status)
}

func TestGetByID_ErrorIsNotCached(t *testing.T) {
	src := newSource(domain.StatusActive)
	src.setErr(domain.ErrTripNotFound)
	repo := newRepo(t, src)

	_, err := repo.GetByID(t.Context(), tripID)
	require.ErrorIs(t, err, domain.ErrTripNotFound)

	src.setErr(nil)
	trip, err := repo.GetByID(t.Context(), tripID)
	require.NoError(t, err, "a trip that appears later is found: not-found was not remembered")
	require.Equal(t, tripID, trip.ID)
}

func TestGetByID_CallersDoNotShareThePointersOfTheCachedTrip(t *testing.T) {
	repo := newRepo(t, newSource(domain.StatusCompleted))

	first, _ := repo.GetByID(t.Context(), tripID)
	*first.FinishedAt = time.Time{} // a careless caller
	second, _ := repo.GetByID(t.Context(), tripID)

	require.False(t, second.FinishedAt.IsZero())
}

func TestGetByID_ConcurrentMissesReachTheSourceOnce(t *testing.T) {
	src := newSource(domain.StatusActive)
	src.started, src.release = make(chan struct{}, 1), make(chan struct{})
	repo := newRepo(t, src)

	var wg sync.WaitGroup
	for range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			trip, err := repo.GetByID(t.Context(), tripID)
			require.NoError(t, err)
			require.Equal(t, tripID, trip.ID)
		}()
	}
	<-src.started
	time.Sleep(50 * time.Millisecond) // let the rest park behind the first load
	close(src.release)
	wg.Wait()

	require.EqualValues(t, 1, src.calls.Load())
}
