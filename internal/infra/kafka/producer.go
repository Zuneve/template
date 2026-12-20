package kafka

import (
	"context"
	"errors"
	"fmt"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const (
	producerTracerName = "github.com/Zuneve/template/internal/infra/kafka"

	// batchTimeout is how long the writer waits to fill a batch. The library
	// default is a full second, which would be added to every publish.
	batchTimeout = 5 * time.Millisecond
	writeTimeout = 10 * time.Second
	maxAttempts  = 1

	traceparentHeader = "traceparent"
)

// Producer publishes messages to any topic. The key decides the partition:
// the same key always goes to the same partition, so messages with one key
// keep their order.
type Producer struct {
	writer     *kafkago.Writer
	transport  *kafkago.Transport
	metrics    publishMetrics
	tracer     trace.Tracer
	propagator propagation.TextMapPropagator
}

// NewProducer connects lazily: it succeeds while the broker is down, and
// Publish reports the failure.
func NewProducer(
	brokers []string,
	metrics publishMetrics,
	tracers trace.TracerProvider,
	propagator propagation.TextMapPropagator,
) *Producer {
	// The producer owns its transport: the library default is shared by the
	// whole process and is never closed.
	transport := &kafkago.Transport{}
	return &Producer{
		transport: transport,
		writer: &kafkago.Writer{
			Addr:      kafkago.TCP(brokers...),
			Transport: transport,
			// The partition is chosen by a hash of the key. The library
			// default (least bytes) would ignore the key.
			Balancer:     &kafkago.Hash{},
			RequiredAcks: kafkago.RequireAll,
			BatchTimeout: batchTimeout,
			WriteTimeout: writeTimeout,
			MaxAttempts:  maxAttempts,
		},
		metrics:    metrics,
		tracer:     tracers.Tracer(producerTracerName),
		propagator: propagator,
	}
}

// Publish writes msg to msg.Topic and returns once the broker has confirmed it
// (acks from all in-sync replicas). The current trace context goes into the
// headers (unless the message already has one), so the consumer continues the
// same trace. The caller bounds the
// wait with ctx: with the broker down, the library retries until ctx ends.
func (p *Producer) Publish(ctx context.Context, msg Message) (err error) {
	if msg.Topic == "" {
		return errors.New("publish: topic is required")
	}

	ctx, span := p.tracer.Start(ctx, msg.Topic+" publish", trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", msg.Topic),
			attribute.String("messaging.operation.type", "publish"),
		))
	defer func() {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, "publish failed")
		}
		span.End()
	}()

	// The headers go out as they are, with their duplicates and their order.
	// The trace context is added only if the message has none yet: a message
	// that is passed on (to the DLQ) keeps the headers it came with.
	headers := append([]Header(nil), msg.Headers...)
	if _, has := headerValue(headers, traceparentHeader); !has {
		p.propagator.Inject(ctx, headerCarrier{headers: &headers})
	}

	start := time.Now()
	err = p.writer.WriteMessages(ctx, kafkago.Message{
		Topic:   msg.Topic,
		Key:     msg.Key,
		Value:   msg.Value,
		Headers: toKafkaHeaders(headers),
	})
	p.metrics.MessagingPublishFinished(ctx, msg.Topic, time.Since(start))
	if err != nil {
		return fmt.Errorf("publish to %s: %w", msg.Topic, err)
	}
	return nil
}

// Close flushes what is buffered and closes the connections.
func (p *Producer) Close() error {
	err := p.writer.Close()
	p.transport.CloseIdleConnections()
	return err
}

func toKafkaHeaders(h []Header) []kafkago.Header {
	out := make([]kafkago.Header, 0, len(h))
	for _, header := range h {
		out = append(out, kafkago.Header{Key: header.Key, Value: header.Value})
	}
	return out
}

func fromKafkaHeaders(h []kafkago.Header) []Header {
	out := make([]Header, 0, len(h))
	for _, header := range h {
		out = append(out, Header{Key: header.Key, Value: header.Value})
	}
	return out
}
