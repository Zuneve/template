// Package grpcerror is the single place that turns an error coming out of a
// usecase into a gRPC status. It is the gRPC twin of internal/http/domainerror.
package grpcerror

import (
	"context"
	"errors"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domain "github.com/Zuneve/template/internal/domain/trip"
)

// Status maps err to a status error. Errors it does not know are INTERNAL and
// their text never reaches the client.
func Status(err error) error {
	var validationErr *domain.ValidationError

	switch {
	case err == nil:
		return nil
	case errors.As(err, &validationErr):
		return status.Error(codes.InvalidArgument, validationErr.Error())
	case errors.Is(err, domain.ErrTripNotFound):
		return status.Error(codes.NotFound, "trip not found")
	case errors.Is(err, domain.ErrTripCompleted):
		return status.Error(codes.FailedPrecondition, "operation is not allowed for a completed trip")
	case errors.Is(err, domain.ErrDriverBusy):
		return status.Error(codes.AlreadyExists, "driver already has an active trip")
	default:
		return status.Error(codes.Internal, "internal error")
	}
}

// Handle is Status for a handler: it also logs the real text of an internal
// error, because the client only gets "internal error".
func Handle(ctx context.Context, logger *slog.Logger, err error) error {
	st := Status(err)
	if status.Code(st) == codes.Internal {
		logger.ErrorContext(ctx, "internal error", slog.Any("error", err))
	}
	return st
}
