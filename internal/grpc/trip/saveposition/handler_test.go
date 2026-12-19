package saveposition_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	domain "github.com/Zuneve/template/internal/domain/trip"
	tripv1 "github.com/Zuneve/template/internal/generated/trip/v1"
	"github.com/Zuneve/template/internal/grpc/trip/saveposition"
	saveusecase "github.com/Zuneve/template/internal/usecase/trip/saveposition"
)

var (
	tripID     = uuid.MustParse("66666666-6666-6666-6666-666666666666")
	recordedAt = time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
)

var errorCases = []struct {
	name string
	err  error
	code codes.Code
}{
	{"validation", &domain.ValidationError{Field: "price", Reason: "must be >= 0"}, codes.InvalidArgument},
	{"not found", domain.ErrTripNotFound, codes.NotFound},
	{"completed", domain.ErrTripCompleted, codes.FailedPrecondition},
	{"driver busy", domain.ErrDriverBusy, codes.AlreadyExists},
	{"unknown", errors.New("boom"), codes.Internal},
}

func newHandler(t *testing.T, setup func(uc *Mockusecase)) *saveposition.Handler {
	t.Helper()

	uc := NewMockusecase(gomock.NewController(t))
	if setup != nil {
		setup(uc)
	}
	return saveposition.New(uc, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func validRequest() *tripv1.AddPositionRequest {
	return &tripv1.AddPositionRequest{
		TripId:      tripID.String(),
		Coordinates: &tripv1.Coordinates{Latitude: 59.9, Longitude: 30.3},
		RecordedAt:  timestamppb.New(recordedAt),
	}
}

func TestHandle_OK(t *testing.T) {
	h := newHandler(t, func(uc *Mockusecase) {
		uc.EXPECT().Execute(gomock.Any(), saveusecase.Input{
			TripID:     tripID,
			Point:      domain.Point{Latitude: 59.9, Longitude: 30.3},
			RecordedAt: recordedAt,
		}).Return(domain.Position{
			ID: 7, TripID: tripID, Point: domain.Point{Latitude: 59.9, Longitude: 30.3}, RecordedAt: recordedAt,
		}, nil)
	})

	got, err := h.Handle(context.Background(), validRequest())

	require.NoError(t, err)
	require.Equal(t, int64(7), got.GetId())
	require.Equal(t, tripID.String(), got.GetTripId())
	require.True(t, got.GetRecordedAt().AsTime().Equal(recordedAt))
}

func TestHandle_UsecaseErrors(t *testing.T) {
	for _, tt := range errorCases {
		t.Run(tt.name, func(t *testing.T) {
			h := newHandler(t, func(uc *Mockusecase) {
				uc.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(domain.Position{}, tt.err)
			})

			got, err := h.Handle(context.Background(), validRequest())

			require.Nil(t, got)
			require.Equal(t, tt.code, status.Code(err))
		})
	}
}

func TestHandle_InvalidRequest(t *testing.T) {
	tests := map[string]func(r *tripv1.AddPositionRequest){
		"bad trip id":    func(r *tripv1.AddPositionRequest) { r.TripId = "x" },
		"no coordinates": func(r *tripv1.AddPositionRequest) { r.Coordinates = nil },
		"no recorded_at": func(r *tripv1.AddPositionRequest) { r.RecordedAt = nil },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			h := newHandler(t, nil) // the usecase must not be called
			req := validRequest()
			mutate(req)

			got, err := h.Handle(context.Background(), req)

			require.Nil(t, got)
			require.Equal(t, codes.InvalidArgument, status.Code(err))
		})
	}
}
