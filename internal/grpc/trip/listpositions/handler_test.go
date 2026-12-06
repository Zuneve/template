package listpositions_test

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

	domain "github.com/Zuneve/template/internal/domain/trip"
	tripv1 "github.com/Zuneve/template/internal/generated/trip/v1"
	"github.com/Zuneve/template/internal/grpc/trip/listpositions"
)

var tripID = uuid.MustParse("66666666-6666-6666-6666-666666666666")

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

func newHandler(t *testing.T, setup func(uc *Mockusecase)) *listpositions.Handler {
	t.Helper()

	uc := NewMockusecase(gomock.NewController(t))
	if setup != nil {
		setup(uc)
	}
	return listpositions.New(uc, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func TestHandle_OK(t *testing.T) {
	recorded := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	h := newHandler(t, func(uc *Mockusecase) {
		uc.EXPECT().Execute(gomock.Any(), tripID).Return([]domain.Position{
			{ID: 1, TripID: tripID, Point: domain.Point{Latitude: 1, Longitude: 2}, RecordedAt: recorded},
			{ID: 2, TripID: tripID, RecordedAt: recorded},
		}, nil)
	})

	got, err := h.Handle(context.Background(), &tripv1.ListPositionsRequest{TripId: tripID.String()})

	require.NoError(t, err)
	require.Len(t, got.GetPositions(), 2)
	require.Equal(t, int64(1), got.GetPositions()[0].GetId())
	require.InDelta(t, 2, got.GetPositions()[0].GetCoordinates().GetLongitude(), 0)
}

func TestHandle_EmptyRoute(t *testing.T) {
	h := newHandler(t, func(uc *Mockusecase) {
		uc.EXPECT().Execute(gomock.Any(), tripID).Return(nil, nil)
	})

	got, err := h.Handle(context.Background(), &tripv1.ListPositionsRequest{TripId: tripID.String()})

	require.NoError(t, err)
	require.Empty(t, got.GetPositions())
}

func TestHandle_UsecaseErrors(t *testing.T) {
	for _, tt := range errorCases {
		t.Run(tt.name, func(t *testing.T) {
			h := newHandler(t, func(uc *Mockusecase) {
				uc.EXPECT().Execute(gomock.Any(), tripID).Return(nil, tt.err)
			})

			got, err := h.Handle(context.Background(), &tripv1.ListPositionsRequest{TripId: tripID.String()})

			require.Nil(t, got)
			require.Equal(t, tt.code, status.Code(err))
		})
	}
}

func TestHandle_InvalidTripID(t *testing.T) {
	h := newHandler(t, nil)

	_, err := h.Handle(context.Background(), &tripv1.ListPositionsRequest{TripId: "nope"})

	require.Equal(t, codes.InvalidArgument, status.Code(err))
}
