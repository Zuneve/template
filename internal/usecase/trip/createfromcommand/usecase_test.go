package createfromcommand_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	domain "github.com/Zuneve/template/internal/domain/trip"
	"github.com/Zuneve/template/internal/model"
	"github.com/Zuneve/template/internal/usecase/trip/createfromcommand"
)

var (
	commandID = uuid.MustParse("33333333-3333-3333-3333-333333333333")
	userID    = uuid.MustParse("11111111-1111-1111-1111-111111111111")
	driverID  = uuid.MustParse("22222222-2222-2222-2222-222222222222")
	errBoom   = errors.New("boom")
)

type fixture struct {
	trips    *MocktripRepository
	history  *MockhistoryRepository
	commands *MockcommandRepository
	tx       *MocktxManager
	metrics  *MocktripMetrics
	cache    *MocktripCache
	usecase  *createfromcommand.Usecase
	rolled   bool
}

func newFixture(t *testing.T) *fixture {
	t.Helper()

	ctrl := gomock.NewController(t)
	f := &fixture{
		trips:    NewMocktripRepository(ctrl),
		history:  NewMockhistoryRepository(ctrl),
		commands: NewMockcommandRepository(ctrl),
		tx:       NewMocktxManager(ctrl),
		cache:    NewMocktripCache(ctrl),
		metrics:  NewMocktripMetrics(ctrl),
	}
	// Like the real manager: an error from fn means the transaction is rolled back.
	f.tx.EXPECT().Do(gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
			err := fn(ctx)
			f.rolled = err != nil
			return err
		}).AnyTimes()
	f.usecase = createfromcommand.New(f.trips, f.history, f.commands, f.tx, f.metrics, f.cache,
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	return f
}

func validInput() createfromcommand.Input {
	return createfromcommand.Input{
		CommandID:  commandID,
		UserID:     userID,
		DriverID:   driverID,
		StartPoint: domain.Point{Latitude: 59.9, Longitude: 30.3},
		EndPoint:   domain.Point{Latitude: 59.8, Longitude: 30.4},
		Price:      1450,
	}
}

func TestExecute_CreatesTripInOneTransaction(t *testing.T) {
	f := newFixture(t)
	var tripID uuid.UUID

	f.commands.EXPECT().MarkProcessed(gomock.Any(), commandID, gomock.Any()).
		DoAndReturn(func(_ context.Context, _, id uuid.UUID) (bool, error) {
			tripID = id
			return true, nil
		})
	f.trips.EXPECT().Create(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, trip domain.Trip) error {
			require.Equal(t, tripID, trip.ID, "the command row points at the trip that is created")
			require.Equal(t, domain.StatusActive, trip.Status)
			require.Equal(t, driverID, trip.DriverID)
			require.Equal(t, int64(1450), trip.Price)
			return nil
		})
	f.history.EXPECT().AddStatusHistory(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, e model.StatusHistoryEntry) error {
			require.Equal(t, tripID, e.TripID)
			require.Nil(t, e.FromStatus)
			require.Equal(t, domain.StatusActive, e.ToStatus)
			return nil
		})
	f.metrics.EXPECT().TripCreated(gomock.Any())
	f.cache.EXPECT().Invalidate(gomock.Any(), gomock.Any())

	out, err := f.usecase.Execute(context.Background(), validInput())

	require.NoError(t, err)
	require.False(t, out.Duplicate)
	require.Equal(t, tripID, out.Trip.ID)
}

func TestExecute_RepeatedCommandCreatesNothing(t *testing.T) {
	f := newFixture(t)
	f.commands.EXPECT().MarkProcessed(gomock.Any(), commandID, gomock.Any()).Return(false, nil)
	// no trips.Create, no history, no metric: gomock fails on any other call

	out, err := f.usecase.Execute(context.Background(), validInput())

	require.NoError(t, err, "a repeat is a normal result, not an error")
	require.True(t, out.Duplicate)
	require.Equal(t, domain.Trip{}, out.Trip)
}

func TestExecute_BusyDriverFailsAndRollsBack(t *testing.T) {
	f := newFixture(t)
	f.commands.EXPECT().MarkProcessed(gomock.Any(), commandID, gomock.Any()).Return(true, nil)
	f.trips.EXPECT().Create(gomock.Any(), gomock.Any()).Return(domain.ErrDriverBusy)

	_, err := f.usecase.Execute(context.Background(), validInput())

	require.ErrorIs(t, err, domain.ErrDriverBusy)
	require.True(t, f.rolled, "the command id is rolled back with the trip")
}

func TestExecute_InvalidCommandTouchesNothing(t *testing.T) {
	f := newFixture(t)
	in := validInput()
	in.Price = -1

	_, err := f.usecase.Execute(context.Background(), in)

	var ve *domain.ValidationError
	require.ErrorAs(t, err, &ve)
}

func TestExecute_RepositoryErrors(t *testing.T) {
	t.Run("mark processed", func(t *testing.T) {
		f := newFixture(t)
		f.commands.EXPECT().MarkProcessed(gomock.Any(), gomock.Any(), gomock.Any()).Return(false, errBoom)

		_, err := f.usecase.Execute(context.Background(), validInput())

		require.ErrorIs(t, err, errBoom)
	})

	t.Run("history", func(t *testing.T) {
		f := newFixture(t)
		f.commands.EXPECT().MarkProcessed(gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil)
		f.trips.EXPECT().Create(gomock.Any(), gomock.Any()).Return(nil)
		f.history.EXPECT().AddStatusHistory(gomock.Any(), gomock.Any()).Return(errBoom)

		_, err := f.usecase.Execute(context.Background(), validInput())

		require.ErrorIs(t, err, errBoom)
		require.True(t, f.rolled)
	})
}
