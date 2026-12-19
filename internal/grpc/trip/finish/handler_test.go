package finish_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domain "github.com/Zuneve/template/internal/domain/trip"
	tripv1 "github.com/Zuneve/template/internal/generated/trip/v1"
	"github.com/Zuneve/template/internal/grpc/trip/finish"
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

func newHandler(t *testing.T, setup func(uc *Mockusecase)) *finish.Handler {
	t.Helper()

	uc := NewMockusecase(gomock.NewController(t))
	if setup != nil {
		setup(uc)
	}
	return finish.New(uc, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func TestHandle_OK(t *testing.T) {
	h := newHandler(t, func(uc *Mockusecase) {
		uc.EXPECT().Execute(gomock.Any(), tripID).
			Return(domain.Trip{ID: tripID, Status: domain.StatusCompleted, Price: 700}, nil)
	})

	got, err := h.Handle(context.Background(), &tripv1.FinishTripRequest{TripId: tripID.String()})

	require.NoError(t, err)
	require.Equal(t, tripID.String(), got.GetId())
	require.Equal(t, tripv1.TripStatus_TRIP_STATUS_COMPLETED, got.GetStatus())
	require.Equal(t, int64(700), got.GetPrice())
}

func TestHandle_UsecaseErrors(t *testing.T) {
	for _, tt := range errorCases {
		t.Run(tt.name, func(t *testing.T) {
			h := newHandler(t, func(uc *Mockusecase) {
				uc.EXPECT().Execute(gomock.Any(), tripID).Return(domain.Trip{}, tt.err)
			})

			got, err := h.Handle(context.Background(), &tripv1.FinishTripRequest{TripId: tripID.String()})

			require.Nil(t, got)
			require.Equal(t, tt.code, status.Code(err))
		})
	}
}

func TestHandle_InvalidTripID(t *testing.T) {
	for _, bad := range []string{"", "not-a-uuid"} {
		h := newHandler(t, nil) // the usecase must not be called

		got, err := h.Handle(context.Background(), &tripv1.FinishTripRequest{TripId: bad})

		require.Nil(t, got)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	}
}
