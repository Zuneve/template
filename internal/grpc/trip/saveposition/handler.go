package saveposition

import (
	"context"
	"log/slog"

	tripv1 "github.com/Zuneve/template/internal/generated/trip/v1"
	"github.com/Zuneve/template/internal/grpc/grpcerror"
	"github.com/Zuneve/template/internal/grpc/trip/dto"
	saveusecase "github.com/Zuneve/template/internal/usecase/trip/saveposition"
)

type Handler struct {
	usecase usecase
	logger  *slog.Logger
}

func New(usecase usecase, logger *slog.Logger) *Handler {
	return &Handler{usecase: usecase, logger: logger}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	in, err := toInput(req)
	if err != nil {
		return nil, grpcerror.Handle(ctx, h.logger, err)
	}

	saved, err := h.usecase.Execute(ctx, in)
	if err != nil {
		return nil, grpcerror.Handle(ctx, h.logger, err)
	}
	return dto.Position(saved), nil
}

func toInput(req *tripv1.AddPositionRequest) (saveusecase.Input, error) {
	tripID, err := dto.ParseUUID("trip_id", req.GetTripId())
	if err != nil {
		return saveusecase.Input{}, err
	}
	point, err := dto.ParsePoint("coordinates", req.GetCoordinates())
	if err != nil {
		return saveusecase.Input{}, err
	}
	recordedAt, err := dto.ParseTime("recorded_at", req.GetRecordedAt())
	if err != nil {
		return saveusecase.Input{}, err
	}
	return saveusecase.Input{TripID: tripID, Point: point, RecordedAt: recordedAt}, nil
}
