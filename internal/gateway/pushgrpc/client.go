// Package pushgrpc is the gRPC client of the Push Service. It has the same
// RequestPosition method as the HTTP client in internal/gateway/push, so the
// worker pool does not know which of them it talks to.
package pushgrpc

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pushv1 "github.com/Zuneve/template/internal/generated/push/v1"
)

const (
	tracerName = "github.com/Zuneve/template/internal/gateway/pushgrpc"
	method     = pushv1.PushService_SendPush_FullMethodName
	spanName   = "tripgo.push.v1.PushService/SendPush"
)

// StatusError is a gRPC answer other than OK, or no answer at all (the
// transport codes UNAVAILABLE and DEADLINE_EXCEEDED). Code tells the causes
// apart: UNAVAILABLE is the Push Service being down, DEADLINE_EXCEEDED is it
// being too slow, RESOURCE_EXHAUSTED is it pushing back.
type StatusError struct {
	Code codes.Code
	Err  error
}

func (e *StatusError) Error() string {
	return "push service answered " + e.Code.String()
}

func (e *StatusError) Unwrap() error { return e.Err }

// Client talks to one Push Service over a single long-lived connection. The
// connection is made once, in New: gRPC multiplexes calls over it, so there
// is no pool to manage. It never retries.
type Client struct {
	conn       *grpc.ClientConn
	push       pushv1.PushServiceClient
	timeout    time.Duration
	metrics    rpcMetrics
	tracer     trace.Tracer
	propagator propagation.TextMapPropagator
}

// New prepares the connection to addr ("host:port"). It does not wait for the
// Push Service: grpc connects lazily and reconnects by itself, so the service
// starts while the neighbour is down. timeout caps one whole call.
func New(
	addr string,
	timeout time.Duration,
	metrics rpcMetrics,
	tracers trace.TracerProvider,
	propagator propagation.TextMapPropagator,
) (*Client, error) {
	if timeout <= 0 {
		return nil, errors.New("push timeout must be positive")
	}

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("create push grpc client for %q: %w", addr, err)
	}
	// Start dialing now instead of on the first call: the first call is the
	// one with a short timeout, and it should find a ready connection.
	conn.Connect()

	return &Client{
		conn:       conn,
		push:       pushv1.NewPushServiceClient(conn),
		timeout:    timeout,
		metrics:    metrics,
		tracer:     tracers.Tracer(tracerName),
		propagator: propagator,
	}, nil
}

// RequestPosition asks the device of driverID to send a fresh position of
// tripID. nil means the Push Service accepted the command, not that the device
// answered. A failure is a *StatusError. The caller logs it; the error text
// carries the status code, and rpc.client.duration is labelled with it.
func (c *Client) RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) (err error) {
	ctx, span := c.tracer.Start(ctx, spanName, trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(
		attribute.String("rpc.system", "grpc"),
		attribute.String("rpc.method", method),
		attribute.String("trip_id", tripID.String()),
	))
	defer span.End()

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	md := metadata.MD{}
	c.propagator.Inject(ctx, metadataCarrier(md))
	ctx = metadata.NewOutgoingContext(ctx, md)

	start := time.Now()
	_, callErr := c.push.SendPush(ctx, &pushv1.SendPushRequest{
		RequestId:   uuid.NewString(),
		RecipientId: driverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": tripID.String()},
	})
	elapsed := time.Since(start)

	code := status.Code(callErr)
	c.metrics.RPCClientFinished(ctx, method, int(code), elapsed)
	span.SetAttributes(attribute.Int("rpc.grpc.status_code", int(code)))

	if callErr == nil {
		return nil
	}

	err = &StatusError{Code: code, Err: callErr}
	span.RecordError(err)
	span.SetStatus(otelcodes.Error, code.String())
	return err
}

// Close closes the connection; call it after the workers have stopped.
func (c *Client) Close() {
	_ = c.conn.Close()
}

// metadataCarrier lets a propagator write the trace context into gRPC metadata.
type metadataCarrier metadata.MD

func (c metadataCarrier) Get(key string) string {
	if v := metadata.MD(c).Get(key); len(v) > 0 {
		return v[0]
	}
	return ""
}

func (c metadataCarrier) Set(key, value string) { metadata.MD(c).Set(key, value) }

func (c metadataCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for k := range c {
		keys = append(keys, k)
	}
	return keys
}

// Retryable says whether a failed call is worth repeating. UNAVAILABLE (the
// Push Service is down), DEADLINE_EXCEEDED (too slow) and RESOURCE_EXHAUSTED
// (pushing back) may pass on their own. INVALID_ARGUMENT and the other codes
// say the request is wrong: the answer would be the same, so it is not repeated.
// The Push Service does not send a retry delay over gRPC, so only a verdict is returned.
func Retryable(err error) bool {
	var statusErr *StatusError
	if !errors.As(err, &statusErr) {
		return false
	}
	switch statusErr.Code {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted:
		return !errors.Is(err, context.Canceled)
	}
	return false
}
