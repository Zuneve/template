// Package interceptor holds the unary server interceptors of the gRPC
// transport: recover, logging, tracing and metrics. They are the gRPC twin of
// internal/http/middleware.
package interceptor

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Recover turns a panic in a handler into a logged INTERNAL error, so the
// process keeps serving. Put it innermost: logging, tracing and metrics then
// see the call as failed instead of never finishing.
func Recover(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler,
	) (resp any, err error) {
		defer func() {
			rec := recover()
			if rec == nil {
				return
			}
			logger.ErrorContext(ctx, "panic recovered",
				slog.String("method", info.FullMethod),
				slog.String("panic", fmt.Sprint(rec)),
				slog.String("stack", string(debug.Stack())),
			)
			resp, err = nil, status.Error(codes.Internal, "internal error")
		}()

		return handler(ctx, req)
	}
}
