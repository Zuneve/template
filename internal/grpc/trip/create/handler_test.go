package create_test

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
	"github.com/Zuneve/template/internal/grpc/trip/create"
	createusecase "github.com/Zuneve/template/internal/usecase/trip/create"
)

var (
	userID   = uuid.MustParse("11111111-1111-1111-1111-111111111111")
	driverID = uuid.MustParse("22222222-2222-2222-2222-222222222222")
	tripID   = uuid.MustParse("66666666-6666-6666-6666-666666666666")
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

func newHandler(t *testing.T, setup func(uc *Mockusecase)) *create.Handler {
	t.Helper()

	uc := NewMockusecase(gomock.NewController(t))
	if setup != nil {
		setup(uc)
	}
	return create.New(uc, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func validRequest() *tripv1.CreateTripRequest {
	return &tripv1.CreateTripRequest{
		UserId:     userID.String(),
		DriverId:   driverID.String(),
		StartPoint: &tripv1.Coordinates{Latitude: 1, Longitude: 2},
		EndPoint:   &tripv1.Coordinates{Latitude: 3, Longitude: 4},
		Price:      700,
	}
}

func TestHandle_OK(t *testing.T) {
	h := newHandler(t, func(uc *Mockusecase) {
		uc.EXPECT().Execute(gomock.Any(), createusecase.Input{
			UserID:     userID,
			DriverID:   driverID,
			StartPoint: domain.Point{Latitude: 1, Longitude: 2},
			EndPoint:   domain.Point{Latitude: 3, Longitude: 4},
			Price:      700,
		}).Return(createusecase.Output{
			Trip:    domain.Trip{ID: tripID, UserID: userID, DriverID: driverID, Price: 700, Status: domain.StatusActive},
			Created: true,
		}, nil)
	})

	got, err := h.Handle(context.Background(), validRequest())

	require.NoError(t, err)
	require.Equal(t, tripID.String(), got.GetId())
	require.Equal(t, tripv1.TripStatus_TRIP_STATUS_ACTIVE, got.GetStatus())
}

func TestHandle_UsecaseErrors(t *testing.T) {
	for _, tt := range errorCases {
		t.Run(tt.name, func(t *testing.T) {
			h := newHandler(t, func(uc *Mockusecase) {
				uc.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(createusecase.Output{}, tt.err)
			})

			got, err := h.Handle(context.Background(), validRequest())

			require.Nil(t, got)
			require.Equal(t, tt.code, status.Code(err))
		})
	}
}

func TestHandle_InvalidRequest(t *testing.T) {
	tests := map[string]func(r *tripv1.CreateTripRequest){
		"bad user id":     func(r *tripv1.CreateTripRequest) { r.UserId = "x" },
		"empty driver id": func(r *tripv1.CreateTripRequest) { r.DriverId = "" },
		"no start point":  func(r *tripv1.CreateTripRequest) { r.StartPoint = nil },
		"no end point":    func(r *tripv1.CreateTripRequest) { r.EndPoint = nil },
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
