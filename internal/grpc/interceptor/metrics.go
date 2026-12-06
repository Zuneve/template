package interceptor

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

// Metrics records rpc.server.duration for every call with the full method
// name and the numeric status code.
func Metrics(metrics rpcMetrics) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler,
	) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		metrics.RPCServerFinished(ctx, info.FullMethod, int(status.Code(err)), time.Since(start))
		return resp, err
	}
}
