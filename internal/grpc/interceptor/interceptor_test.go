package interceptor_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/Zuneve/template/internal/grpc/interceptor"
)

const method = "/tripgo.trip.v1.TripService/GetTrip"

var info = &grpc.UnaryServerInfo{FullMethod: method}

func ok(context.Context, any) (any, error) { return "resp", nil }

func failWith(err error) grpc.UnaryHandler {
	return func(context.Context, any) (any, error) { return nil, err }
}

func newLogger() (*slog.Logger, *bytes.Buffer) {
	buf := &bytes.Buffer{}
	return slog.New(slog.NewJSONHandler(buf, nil)), buf
}

func TestRecover(t *testing.T) {
	logger, buf := newLogger()
	call := interceptor.Recover(logger)

	resp, err := call(context.Background(), nil, info, func(context.Context, any) (any, error) {
		panic("boom")
	})

	require.Nil(t, resp)
	require.Equal(t, codes.Internal, status.Code(err))
	require.NotContains(t, status.Convert(err).Message(), "boom")
	require.Contains(t, buf.String(), "panic recovered")
	require.Contains(t, buf.String(), "boom")
}

func TestRecover_PassesResultThrough(t *testing.T) {
	logger, _ := newLogger()

	resp, err := interceptor.Recover(logger)(context.Background(), nil, info, ok)

	require.NoError(t, err)
	require.Equal(t, "resp", resp)
}

func TestLogging(t *testing.T) {
	tests := []struct {
		name  string
		err   error
		level string
	}{
		{"ok", nil, "INFO"},
		{"client mistake is info", status.Error(codes.NotFound, "x"), "INFO"},
		{"internal is error", status.Error(codes.Internal, "x"), "ERROR"},
		{"unavailable is error", status.Error(codes.Unavailable, "x"), "ERROR"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger, buf := newLogger()

			_, err := interceptor.Logging(logger)(context.Background(), nil, info, failWith(tt.err))

			require.Equal(t, tt.err, err)
			require.Contains(t, buf.String(), `"level":"`+tt.level+`"`)
			require.Contains(t, buf.String(), method)
		})
	}
}

func TestLogging_SkipsHealthProbes(t *testing.T) {
	logger, buf := newLogger()

	_, err := interceptor.Logging(logger)(context.Background(), nil,
		&grpc.UnaryServerInfo{FullMethod: "/grpc.health.v1.Health/Check"}, ok)

	require.NoError(t, err)
	require.Empty(t, buf.String())
}

func TestMetrics(t *testing.T) {
	ctrl := gomock.NewController(t)
	m := NewMockrpcMetrics(ctrl)
	m.EXPECT().RPCServerFinished(gomock.Any(), method, int(codes.NotFound), gomock.Any())

	_, err := interceptor.Metrics(m)(context.Background(), nil, info, failWith(status.Error(codes.NotFound, "x")))

	require.Equal(t, codes.NotFound, status.Code(err))
}

func TestMetrics_OK(t *testing.T) {
	ctrl := gomock.NewController(t)
	m := NewMockrpcMetrics(ctrl)
	m.EXPECT().RPCServerFinished(gomock.Any(), method, int(codes.OK), gomock.Any())

	_, err := interceptor.Metrics(m)(context.Background(), nil, info, ok)

	require.NoError(t, err)
}

func newTracer() (trace.TracerProvider, *tracetest.SpanRecorder) {
	rec := tracetest.NewSpanRecorder()
	return sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)), rec
}

func TestTracing_ContinuesCallerTrace(t *testing.T) {
	tp, rec := newTracer()
	prop := propagation.TraceContext{}
	const parent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("traceparent", parent))

	_, err := interceptor.Tracing(tp, prop)(ctx, nil, info, ok)

	require.NoError(t, err)
	spans := rec.Ended()
	require.Len(t, spans, 1)
	require.Equal(t, "tripgo.trip.v1.TripService/GetTrip", spans[0].Name())
	require.Equal(t, trace.SpanKindServer, spans[0].SpanKind())
	require.Equal(t, "0af7651916cd43dd8448eb211c80319c", spans[0].SpanContext().TraceID().String())
	require.Equal(t, "b7ad6b7169203331", spans[0].Parent().SpanID().String())
}

func TestTracing_StartsNewTraceWithoutMetadata(t *testing.T) {
	tp, rec := newTracer()

	_, err := interceptor.Tracing(tp, propagation.TraceContext{})(context.Background(), nil, info, ok)

	require.NoError(t, err)
	require.Len(t, rec.Ended(), 1)
	require.False(t, rec.Ended()[0].Parent().IsValid())
}

func TestTracing_StatusOnlyForServerFailures(t *testing.T) {
	tests := []struct {
		name   string
		err    error
		status otelcodes.Code
		code   int64
	}{
		{"ok", nil, otelcodes.Unset, int64(codes.OK)},
		{"client mistake", status.Error(codes.InvalidArgument, "x"), otelcodes.Unset, int64(codes.InvalidArgument)},
		{"internal", errors.New("boom"), otelcodes.Error, int64(codes.Unknown)},
		{"internal status", status.Error(codes.Internal, "x"), otelcodes.Error, int64(codes.Internal)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tp, rec := newTracer()

			_, _ = interceptor.Tracing(tp, propagation.TraceContext{})(context.Background(), nil, info, failWith(tt.err))

			span := rec.Ended()[0]
			require.Equal(t, tt.status, span.Status().Code)
			require.Contains(t, span.Attributes(), attribute.Int64("rpc.grpc.status_code", tt.code))
		})
	}
}
