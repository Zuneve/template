package listpositions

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

// Handle returns the whole route of the trip. The from, to and limit fields of
// the request are not applied yet: the usecase has no such filters and HTTP
// returns the whole route too.
func (h *Handler) Handle(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	id, err := dto.ParseUUID("trip_id", req.GetTripId())
	if err != nil {
		return nil, grpcerror.Handle(ctx, h.logger, err)
	}

	positions, err := h.usecase.Execute(ctx, id)
	if err != nil {
		return nil, grpcerror.Handle(ctx, h.logger, err)
	}
	return dto.Positions(positions), nil
}
