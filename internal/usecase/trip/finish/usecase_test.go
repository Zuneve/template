package finish_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	domain "github.com/Zuneve/template/internal/domain/trip"
	"github.com/Zuneve/template/internal/model"
	"github.com/Zuneve/template/internal/usecase/trip/finish"
)

var (
	tripID  = uuid.MustParse("44444444-4444-4444-4444-444444444444")
	errBoom = errors.New("boom")
)

type fixture struct {
	trips   *MocktripRepository
	history *MockhistoryRepository
	tx      *MocktxManager
	metrics *MocktripMetrics
	events  *MockeventPublisher
	logs    *bytes.Buffer
	cache   *MocktripCache
	usecase *finish.Usecase
}

func newFixture(t *testing.T) *fixture {
	t.Helper()

	ctrl := gomock.NewController(t)
	f := &fixture{
		trips:   NewMocktripRepository(ctrl),
		history: NewMockhistoryRepository(ctrl),
		tx:      NewMocktxManager(ctrl),
		cache:   NewMocktripCache(ctrl),
		metrics: NewMocktripMetrics(ctrl),
		events:  NewMockeventPublisher(ctrl),
		logs:    &bytes.Buffer{},
	}
	f.tx.EXPECT().Do(gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
			return fn(ctx)
		}).AnyTimes()
	f.usecase = finish.New(f.trips, f.history, f.tx, f.metrics, f.events, f.cache, slog.New(slog.NewJSONHandler(f.logs, nil)))
	return f
}

func tripWithStatus(status domain.Status) domain.Trip {
	return domain.Trip{ID: tripID, Status: status}
}

func TestExecute_FinishesActiveTrip(t *testing.T) {
	f := newFixture(t)

	f.trips.EXPECT().GetByIDForUpdate(gomock.Any(), tripID).Return(tripWithStatus(domain.StatusActive), nil)
	f.trips.EXPECT().Update(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, trip domain.Trip) error {
			require.Equal(t, domain.StatusCompleted, trip.Status)
			require.NotNil(t, trip.FinishedAt)
			return nil
		})
	f.history.EXPECT().AddStatusHistory(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, entry model.StatusHistoryEntry) error {
			require.Equal(t, tripID, entry.TripID)
			require.NotNil(t, entry.FromStatus)
			require.Equal(t, domain.StatusActive, *entry.FromStatus)
			require.Equal(t, domain.StatusCompleted, entry.ToStatus)
			return nil
		})
	f.metrics.EXPECT().TripCompleted(gomock.Any())
	f.cache.EXPECT().Invalidate(gomock.Any(), gomock.Any())
	f.events.EXPECT().TripCompleted(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, trip domain.Trip) error {
			require.Equal(t, tripID, trip.ID)
			require.Equal(t, domain.StatusCompleted, trip.Status, "the event is about the completed trip")
			return nil
		})

	trip, err := f.usecase.Execute(t.Context(), tripID)

	require.NoError(t, err)
	require.Equal(t, tripID, trip.ID)
	require.Equal(t, domain.StatusCompleted, trip.Status)
	require.NotNil(t, trip.FinishedAt)
}

func TestExecute_PublishFailureDoesNotFailTheFinish(t *testing.T) {
	f := newFixture(t)
	f.trips.EXPECT().GetByIDForUpdate(gomock.Any(), tripID).Return(tripWithStatus(domain.StatusActive), nil)
	f.trips.EXPECT().Update(gomock.Any(), gomock.Any()).Return(nil)
	f.history.EXPECT().AddStatusHistory(gomock.Any(), gomock.Any()).Return(nil)
	f.metrics.EXPECT().TripCompleted(gomock.Any())
	f.cache.EXPECT().Invalidate(gomock.Any(), gomock.Any())
	f.events.EXPECT().TripCompleted(gomock.Any(), gomock.Any()).Return(errBoom)

	trip, err := f.usecase.Execute(t.Context(), tripID)

	require.NoError(t, err, "the trip is completed, the client must get 200")
	require.Equal(t, domain.StatusCompleted, trip.Status)
	require.Contains(t, f.logs.String(), `"level":"ERROR"`, "the lost event is logged as an error")
	require.Contains(t, f.logs.String(), "the event is lost")
}

func TestExecute_Errors(t *testing.T) {
	tests := []struct {
		name  string
		setup func(f *fixture)
		want  error
	}{
		{
			name: "trip does not exist",
			setup: func(f *fixture) {
				f.trips.EXPECT().GetByIDForUpdate(gomock.Any(), tripID).Return(domain.Trip{}, domain.ErrTripNotFound)
			},
			want: domain.ErrTripNotFound,
		},
		{
			name: "trip is already completed",
			setup: func(f *fixture) {
				f.trips.EXPECT().GetByIDForUpdate(gomock.Any(), tripID).Return(tripWithStatus(domain.StatusCompleted), nil)
			},
			want: domain.ErrTripCompleted,
		},
		{
			name: "update fails",
			setup: func(f *fixture) {
				f.trips.EXPECT().GetByIDForUpdate(gomock.Any(), tripID).Return(tripWithStatus(domain.StatusActive), nil)
				f.trips.EXPECT().Update(gomock.Any(), gomock.Any()).Return(errBoom)
			},
			want: errBoom,
		},
		{
			name: "history insert fails",
			setup: func(f *fixture) {
				f.trips.EXPECT().GetByIDForUpdate(gomock.Any(), tripID).Return(tripWithStatus(domain.StatusActive), nil)
				f.trips.EXPECT().Update(gomock.Any(), gomock.Any()).Return(nil)
				f.history.EXPECT().AddStatusHistory(gomock.Any(), gomock.Any()).Return(errBoom)
			},
			want: errBoom,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t) // neither the metric nor the event is expected: a failed finish is not announced
			tt.setup(f)

			trip, err := f.usecase.Execute(t.Context(), tripID)

			require.ErrorIs(t, err, tt.want)
			require.Equal(t, domain.Trip{}, trip)
		})
	}
}
