package interceptor

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const healthServicePrefix = "/grpc.health.v1.Health/"

// Logging writes one record per call, after it is done. It logs neither
// messages (personal data) nor error texts. Only server-side failures are
// Errors: a client's mistake (INVALID_ARGUMENT, NOT_FOUND, ...) is Info.
// Health probes are not logged: they come every few seconds.
func Logging(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler,
	) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)

		if strings.HasPrefix(info.FullMethod, healthServicePrefix) {
			return resp, err
		}

		code := status.Code(err)
		level := slog.LevelInfo
		if isServerFailure(code) {
			level = slog.LevelError
		}
		logger.LogAttrs(ctx, level, "rpc handled",
			slog.String("method", info.FullMethod),
			slog.String("code", code.String()),
			slog.Int64("duration_ms", time.Since(start).Milliseconds()),
		)
		return resp, err
	}
}

// isServerFailure tells codes that point at this service rather than at the
// request.
func isServerFailure(code codes.Code) bool {
	switch code {
	case codes.Unknown, codes.DeadlineExceeded, codes.Unimplemented, codes.Internal,
		codes.Unavailable, codes.DataLoss:
		return true
	default:
		return false
	}
}
