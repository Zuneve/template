package dto_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	domain "github.com/Zuneve/template/internal/domain/trip"
	tripv1 "github.com/Zuneve/template/internal/generated/trip/v1"
	"github.com/Zuneve/template/internal/grpc/trip/dto"
)

func TestTrip(t *testing.T) {
	moscow := time.FixedZone("MSK", 3*60*60)
	started := time.Date(2026, 10, 1, 12, 0, 0, 0, moscow)
	finished := started.Add(time.Hour)
	id, userID, driverID := uuid.New(), uuid.New(), uuid.New()

	t.Run("active trip has no finished_at, times are UTC", func(t *testing.T) {
		got := dto.Trip(domain.Trip{
			ID: id, UserID: userID, DriverID: driverID,
			StartPoint: domain.Point{Latitude: 1, Longitude: 2},
			EndPoint:   domain.Point{Latitude: 3, Longitude: 4},
			Price:      700, Status: domain.StatusActive, StartedAt: started,
		})

		require.Equal(t, id.String(), got.GetId())
		require.Equal(t, userID.String(), got.GetUserId())
		require.Equal(t, driverID.String(), got.GetDriverId())
		require.InDelta(t, 1, got.GetStartPoint().GetLatitude(), 0)
		require.InDelta(t, 4, got.GetEndPoint().GetLongitude(), 0)
		require.Equal(t, int64(700), got.GetPrice())
		require.Equal(t, tripv1.TripStatus_TRIP_STATUS_ACTIVE, got.GetStatus())
		require.True(t, got.GetStartedAt().AsTime().Equal(started))
		require.Equal(t, time.UTC, got.GetStartedAt().AsTime().Location())
		require.Nil(t, got.GetFinishedAt())
	})

	t.Run("completed trip", func(t *testing.T) {
		got := dto.Trip(domain.Trip{Status: domain.StatusCompleted, StartedAt: started, FinishedAt: &finished})

		require.Equal(t, tripv1.TripStatus_TRIP_STATUS_COMPLETED, got.GetStatus())
		require.True(t, got.GetFinishedAt().AsTime().Equal(finished))
	})

	t.Run("zero times are not set instead of year 1", func(t *testing.T) {
		zero := time.Time{}
		got := dto.Trip(domain.Trip{FinishedAt: &zero})

		require.Nil(t, got.GetStartedAt())
		require.Nil(t, got.GetFinishedAt())
	})

	t.Run("unknown status is unspecified", func(t *testing.T) {
		require.Equal(t, tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED, dto.Trip(domain.Trip{Status: "weird"}).GetStatus())
	})
}

func TestTrip_LastPositionAt(t *testing.T) {
	last := time.Date(2026, 10, 1, 12, 30, 0, 0, time.FixedZone("MSK", 3*60*60))
	started := last.Add(-time.Hour)

	t.Run("set", func(t *testing.T) {
		got := dto.Trip(domain.Trip{StartedAt: started, LastPositionAt: &last})

		require.NotNil(t, got.GetLastPositionAt())
		require.True(t, got.GetLastPositionAt().AsTime().Equal(last))
	})

	t.Run("no position yet: nil", func(t *testing.T) {
		require.Nil(t, dto.Trip(domain.Trip{StartedAt: started}).GetLastPositionAt())
	})
}

func TestPosition(t *testing.T) {
	recorded := time.Date(2026, 8, 24, 15, 0, 5, 0, time.FixedZone("MSK", 3*60*60))
	tripID := uuid.New()

	got := dto.Position(domain.Position{
		ID: 42, TripID: tripID,
		Point:      domain.Point{Latitude: 59.935, Longitude: 30.335},
		RecordedAt: recorded,
	})

	require.Equal(t, int64(42), got.GetId())
	require.Equal(t, tripID.String(), got.GetTripId())
	require.InDelta(t, 59.935, got.GetCoordinates().GetLatitude(), 0)
	require.InDelta(t, 30.335, got.GetCoordinates().GetLongitude(), 0)
	require.True(t, got.GetRecordedAt().AsTime().Equal(recorded))
}

func TestPositions(t *testing.T) {
	t.Run("keeps the order", func(t *testing.T) {
		got := dto.Positions([]domain.Position{{ID: 1}, {ID: 2}, {ID: 3}})

		require.Len(t, got.GetPositions(), 3)
		require.Equal(t, int64(1), got.GetPositions()[0].GetId())
		require.Equal(t, int64(3), got.GetPositions()[2].GetId())
	})

	t.Run("empty route is an empty list", func(t *testing.T) {
		require.NotNil(t, dto.Positions(nil).GetPositions())
		require.Empty(t, dto.Positions(nil).GetPositions())
	})
}

func TestParseUUID(t *testing.T) {
	id := uuid.New()

	got, err := dto.ParseUUID("trip_id", id.String())
	require.NoError(t, err)
	require.Equal(t, id, got)

	for _, bad := range []string{"", "not-a-uuid"} {
		_, err = dto.ParseUUID("trip_id", bad)
		var ve *domain.ValidationError
		require.ErrorAs(t, err, &ve)
		require.Equal(t, "trip_id", ve.Field)
	}
}

func TestParsePoint(t *testing.T) {
	t.Run("zero coordinates are legitimate", func(t *testing.T) {
		got, err := dto.ParsePoint("start_point", &tripv1.Coordinates{})

		require.NoError(t, err)
		require.Equal(t, domain.Point{}, got)
	})

	t.Run("values are copied", func(t *testing.T) {
		got, err := dto.ParsePoint("p", &tripv1.Coordinates{Latitude: 1.5, Longitude: -2.5})

		require.NoError(t, err)
		require.Equal(t, domain.Point{Latitude: 1.5, Longitude: -2.5}, got)
	})

	t.Run("nil is required", func(t *testing.T) {
		_, err := dto.ParsePoint("start_point", nil)

		var ve *domain.ValidationError
		require.ErrorAs(t, err, &ve)
		require.Equal(t, "start_point", ve.Field)
	})
}

func TestParseTime(t *testing.T) {
	at := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)

	got, err := dto.ParseTime("recorded_at", timestamppb.New(at))
	require.NoError(t, err)
	require.True(t, got.Equal(at))
	require.Equal(t, time.UTC, got.Location())

	t.Run("nil is required", func(t *testing.T) {
		_, err := dto.ParseTime("recorded_at", nil)

		var ve *domain.ValidationError
		require.ErrorAs(t, err, &ve)
	})

	t.Run("out of range is invalid", func(t *testing.T) {
		_, err := dto.ParseTime("recorded_at", &timestamppb.Timestamp{Seconds: 1 << 60})

		var ve *domain.ValidationError
		require.ErrorAs(t, err, &ve)
	})
}
