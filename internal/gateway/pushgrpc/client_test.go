package pushgrpc_test

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	grpccodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Zuneve/template/internal/gateway/pushgrpc"
	pushv1 "github.com/Zuneve/template/internal/generated/push/v1"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

var (
	driverID = uuid.MustParse("8860b315-ec86-42eb-a17c-7c163d721ff5")
	tripID   = uuid.MustParse("1f0a9c62-4a1c-4f2e-9d33-2a4bb0f0b111")
)

// fakePush is a Push Service that records what it got and answers with reply.
type fakePush struct {
	pushv1.UnimplementedPushServiceServer

	mu    sync.Mutex
	reqs  []*pushv1.SendPushRequest
	mds   []metadata.MD
	reply func(ctx context.Context) error
}

func (f *fakePush) SendPush(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	f.mu.Lock()
	f.reqs = append(f.reqs, req)
	f.mds = append(f.mds, md)
	f.mu.Unlock()

	if f.reply != nil {
		if err := f.reply(ctx); err != nil {
			return nil, err
		}
	}
	return &pushv1.SendPushResponse{MessageId: "m1", AcceptedAt: timestamppb.Now()}, nil
}

// countingListener counts accepted connections.
type countingListener struct {
	net.Listener
	accepted atomic.Int32
}

func (l *countingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		l.accepted.Add(1)
	}
	return c, err
}

func startServer(t *testing.T, fake *fakePush) *countingListener {
	t.Helper()

	raw, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	lis := &countingListener{Listener: raw}
	srv := grpc.NewServer()
	pushv1.RegisterPushServiceServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis
}

func newClient(
	t *testing.T, addr string, timeout time.Duration, metrics *MockrpcMetrics,
) (*pushgrpc.Client, *tracetest.SpanRecorder) {
	t.Helper()

	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	c, err := pushgrpc.New(addr, timeout, metrics, tp, propagation.TraceContext{})
	require.NoError(t, err)
	t.Cleanup(c.Close)
	return c, rec
}

func metricsExpecting(t *testing.T, code grpccodes.Code) *MockrpcMetrics {
	t.Helper()

	m := NewMockrpcMetrics(gomock.NewController(t))
	m.EXPECT().RPCClientFinished(gomock.Any(), "/tripgo.push.v1.PushService/SendPush", int(code), gomock.Any())
	return m
}

func TestRequestPosition_SendsContractRequest(t *testing.T) {
	fake := &fakePush{}
	lis := startServer(t, fake)
	c, _ := newClient(t, lis.Addr().String(), time.Second, metricsExpecting(t, grpccodes.OK))

	err := c.RequestPosition(t.Context(), driverID, tripID)

	require.NoError(t, err)
	require.Len(t, fake.reqs, 1)
	req := fake.reqs[0]
	require.Equal(t, pushv1.PushKind_PUSH_KIND_REQUEST_POSITION, req.GetKind())
	require.Equal(t, driverID.String(), req.GetRecipientId())
	require.Equal(t, map[string]string{"trip_id": tripID.String()}, req.GetData())
	_, parseErr := uuid.Parse(req.GetRequestId())
	require.NoError(t, parseErr, "request_id must be a fresh UUID")
}

func TestRequestPosition_EveryCallGetsItsOwnRequestID(t *testing.T) {
	fake := &fakePush{}
	lis := startServer(t, fake)
	m := NewMockrpcMetrics(gomock.NewController(t))
	m.EXPECT().RPCClientFinished(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(2)
	c, _ := newClient(t, lis.Addr().String(), time.Second, m)

	require.NoError(t, c.RequestPosition(t.Context(), driverID, tripID))
	require.NoError(t, c.RequestPosition(t.Context(), driverID, tripID))

	require.NotEqual(t, fake.reqs[0].GetRequestId(), fake.reqs[1].GetRequestId())
}

func TestRequestPosition_ReusesOneConnection(t *testing.T) {
	lis := startServer(t, &fakePush{})
	m := NewMockrpcMetrics(gomock.NewController(t))
	m.EXPECT().RPCClientFinished(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(10)
	c, _ := newClient(t, lis.Addr().String(), time.Second, m)

	for range 10 {
		require.NoError(t, c.RequestPosition(t.Context(), driverID, tripID))
	}

	require.Equal(t, int32(1), lis.accepted.Load(), "ten calls over one connection")
}

func TestRequestPosition_PropagatesTraceContext(t *testing.T) {
	fake := &fakePush{}
	lis := startServer(t, fake)
	c, rec := newClient(t, lis.Addr().String(), time.Second, metricsExpecting(t, grpccodes.OK))

	require.NoError(t, c.RequestPosition(t.Context(), driverID, tripID))

	spans := rec.Ended()
	require.Len(t, spans, 1)
	require.Equal(t, "tripgo.push.v1.PushService/SendPush", spans[0].Name())
	traceparent := fake.mds[0].Get("traceparent")
	require.Len(t, traceparent, 1)
	require.Contains(t, traceparent[0], spans[0].SpanContext().TraceID().String())
	require.Contains(t, traceparent[0], spans[0].SpanContext().SpanID().String())
}

func TestRequestPosition_ErrorsKeepTheirCode(t *testing.T) {
	tests := []struct {
		name string
		code grpccodes.Code
	}{
		{"resource exhausted", grpccodes.ResourceExhausted},
		{"unavailable from server", grpccodes.Unavailable},
		{"invalid argument", grpccodes.InvalidArgument},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := &fakePush{reply: func(context.Context) error { return status.Error(tt.code, "no") }}
			lis := startServer(t, fake)
			c, rec := newClient(t, lis.Addr().String(), time.Second, metricsExpecting(t, tt.code))

			err := c.RequestPosition(t.Context(), driverID, tripID)

			var se *pushgrpc.StatusError
			require.ErrorAs(t, err, &se)
			require.Equal(t, tt.code, se.Code)
			require.Contains(t, err.Error(), tt.code.String(), "the code must be visible in the log text")
			require.Equal(t, codes.Error, rec.Ended()[0].Status().Code)
		})
	}
}

func TestRequestPosition_SlowServerIsDeadlineExceeded(t *testing.T) {
	fake := &fakePush{reply: func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}}
	lis := startServer(t, fake)
	c, _ := newClient(t, lis.Addr().String(), 50*time.Millisecond, metricsExpecting(t, grpccodes.DeadlineExceeded))

	start := time.Now()
	err := c.RequestPosition(t.Context(), driverID, tripID)

	var se *pushgrpc.StatusError
	require.ErrorAs(t, err, &se)
	require.Equal(t, grpccodes.DeadlineExceeded, se.Code)
	require.Less(t, time.Since(start), time.Second, "the call timeout must cut the wait")
}

func TestRequestPosition_ServerDownIsUnavailable(t *testing.T) {
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := raw.Addr().String()
	require.NoError(t, raw.Close()) // nobody listens there any more
	c, _ := newClient(t, addr, time.Second, metricsExpecting(t, grpccodes.Unavailable))

	err = c.RequestPosition(t.Context(), driverID, tripID)

	var se *pushgrpc.StatusError
	require.ErrorAs(t, err, &se)
	require.Equal(t, grpccodes.Unavailable, se.Code)
}

func TestRequestPosition_CancelledContext(t *testing.T) {
	fake := &fakePush{reply: func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}}
	lis := startServer(t, fake)
	c, _ := newClient(t, lis.Addr().String(), 5*time.Second, metricsExpecting(t, grpccodes.Canceled))
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(30*time.Millisecond, cancel)

	err := c.RequestPosition(ctx, driverID, tripID)

	var se *pushgrpc.StatusError
	require.ErrorAs(t, err, &se)
	require.Equal(t, grpccodes.Canceled, se.Code)
	require.False(t, errors.Is(err, context.DeadlineExceeded))
}

func TestNew_RejectsNonPositiveTimeout(t *testing.T) {
	_, err := pushgrpc.New("localhost:1", 0, NewMockrpcMetrics(gomock.NewController(t)),
		sdktrace.NewTracerProvider(), propagation.TraceContext{})

	require.Error(t, err)
}

func TestRetryable(t *testing.T) {
	tests := []struct {
		code      grpccodes.Code
		wantRetry bool
	}{
		{grpccodes.Unavailable, true},
		{grpccodes.DeadlineExceeded, true},
		{grpccodes.ResourceExhausted, true},
		{grpccodes.InvalidArgument, false},
		{grpccodes.NotFound, false},
		{grpccodes.PermissionDenied, false},
		{grpccodes.FailedPrecondition, false},
		{grpccodes.Internal, false},
	}
	for _, tc := range tests {
		t.Run(tc.code.String(), func(t *testing.T) {
			require.Equal(t, tc.wantRetry, pushgrpc.Retryable(&pushgrpc.StatusError{Code: tc.code, Err: status.Error(tc.code, "x")}))
		})
	}

	require.False(t, pushgrpc.Retryable(errors.New("not a status error")))
}
