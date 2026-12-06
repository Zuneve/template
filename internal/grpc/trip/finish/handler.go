package finish

import (
	"context"
	"log/slog"

	tripv1 "github.com/Zuneve/template/internal/generated/trip/v1"
	"github.com/Zuneve/template/internal/grpc/grpcerror"
	"github.com/Zuneve/template/internal/grpc/trip/dto"
)

type Handler struct {
	usecase usecase
	logger  *slog.Logger
}

func New(usecase usecase, logger *slog.Logger) *Handler {
	return &Handler{usecase: usecase, logger: logger}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	id, err := dto.ParseUUID("trip_id", req.GetTripId())
	if err != nil {
		return nil, grpcerror.Handle(ctx, h.logger, err)
	}

	trip, err := h.usecase.Execute(ctx, id)
	if err != nil {
		return nil, grpcerror.Handle(ctx, h.logger, err)
	}
	return dto.Trip(trip), nil
}
