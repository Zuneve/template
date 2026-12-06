package create

import (
	"context"
	"log/slog"

	tripv1 "github.com/Zuneve/template/internal/generated/trip/v1"
	"github.com/Zuneve/template/internal/grpc/grpcerror"
	"github.com/Zuneve/template/internal/grpc/trip/dto"
	createusecase "github.com/Zuneve/template/internal/usecase/trip/create"
)

type Handler struct {
	usecase usecase
	logger  *slog.Logger
}

func New(usecase usecase, logger *slog.Logger) *Handler {
	return &Handler{usecase: usecase, logger: logger}
}

// Handle creates a trip. There is no idempotency key in the gRPC contract, so
// every call creates a new trip.
func (h *Handler) Handle(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	in, err := toInput(req)
	if err != nil {
		return nil, grpcerror.Handle(ctx, h.logger, err)
	}

	out, err := h.usecase.Execute(ctx, in)
	if err != nil {
		return nil, grpcerror.Handle(ctx, h.logger, err)
	}
	return dto.Trip(out.Trip), nil
}

func toInput(req *tripv1.CreateTripRequest) (createusecase.Input, error) {
	userID, err := dto.ParseUUID("user_id", req.GetUserId())
	if err != nil {
		return createusecase.Input{}, err
	}
	driverID, err := dto.ParseUUID("driver_id", req.GetDriverId())
	if err != nil {
		return createusecase.Input{}, err
	}
	start, err := dto.ParsePoint("start_point", req.GetStartPoint())
	if err != nil {
		return createusecase.Input{}, err
	}
	end, err := dto.ParsePoint("end_point", req.GetEndPoint())
	if err != nil {
		return createusecase.Input{}, err
	}

	return createusecase.Input{
		UserID:     userID,
		DriverID:   driverID,
		StartPoint: start,
		EndPoint:   end,
		Price:      req.GetPrice(),
	}, nil
}
