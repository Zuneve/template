// Package server builds the gRPC server: the trip service, the interceptor
// chain, the health service and reflection.
package server

import (
	"context"
	"log/slog"
	"net"

	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	tripv1 "github.com/Zuneve/template/internal/generated/trip/v1"
	"github.com/Zuneve/template/internal/grpc/interceptor"
)

type Deps struct {
	Logger         *slog.Logger
	TracerProvider trace.TracerProvider
	Propagator     propagation.TextMapPropagator
	Metrics        rpcMetrics
}

type Server struct {
	grpc   *grpc.Server
	health *health.Server
}

// New wires the five trip handlers into a gRPC server. Interceptors run in
// this order: tracing (opens the span), metrics, logging, recover. Recover is
// the innermost, so a panic is already an INTERNAL error when the others look.
func New(
	deps Deps,
	create createTripHandler,
	get getTripHandler,
	finish finishTripHandler,
	addPosition addPositionHandler,
	listPositions listPositionsHandler,
) *Server {
	srv := grpc.NewServer(grpc.ChainUnaryInterceptor(
		interceptor.Tracing(deps.TracerProvider, deps.Propagator),
		interceptor.Metrics(deps.Metrics),
		interceptor.Logging(deps.Logger),
		interceptor.Recover(deps.Logger),
	))

	tripv1.RegisterTripServiceServer(srv, &tripService{
		create:        create,
		get:           get,
		finish:        finish,
		addPosition:   addPosition,
		listPositions: listPositions,
	})

	healthServer := health.NewServer()
	healthpb.RegisterHealthServer(srv, healthServer)
	healthServer.SetServingStatus(tripv1.TripService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)

	reflection.Register(srv)

	return &Server{grpc: srv, health: healthServer}
}

// Serve accepts connections on lis until Shutdown or Stop. Like
// http.Server.Serve, it returns nil after a graceful stop.
func (s *Server) Serve(lis net.Listener) error {
	return s.grpc.Serve(lis)
}

// Shutdown stops the server gracefully: health turns NOT_SERVING, new calls
// are refused and calls in flight finish. If ctx runs out first, the remaining
// connections are closed hard and ctx.Err() is returned.
func (s *Server) Shutdown(ctx context.Context) error {
	s.health.Shutdown()

	done := make(chan struct{})
	go func() {
		s.grpc.GracefulStop()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		s.grpc.Stop()
		<-done
		return ctx.Err()
	}
}
