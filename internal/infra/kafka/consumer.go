package kafka

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const (
	// partitionBuffer is how many fetched messages may wait for a busy
	// partition worker before fetching pauses.
	partitionBuffer = 8
	fetchErrorPause = time.Second
	// failedHandlerPause is how long a message waits before the handler gets
	// it again after returning an error.
	failedHandlerPause = time.Second
	commitTimeout      = 5 * time.Second
	maxFetchBytes      = 1 << 20
	maxWait            = 500 * time.Millisecond
)

// Handler processes one message. nil means the message is dealt with and its
// offset may be committed, whatever the outcome was (created, duplicate or
// sent to the DLQ). An error means the handler could not even do that: the
// offset stays uncommitted, the message is given to the handler again after a
// pause, and the messages behind it in the partition wait.
type Handler func(ctx context.Context, msg Message) error

type ConsumerConfig struct {
	Brokers []string
	Topic   string
	GroupID string
	// Concurrency caps how many messages are handled at the same time across
	// all partitions.
	Concurrency int
}

// Consumer reads one topic as a member of a consumer group.
//
// Delivery is at-least-once: the offset of a message is committed by hand,
// after the handler is done with it. A crash between the two means the
// message is delivered again, so the handler must be idempotent.
//
// Partitions are handled independently of each other, and in order inside one
// partition: every partition has its own worker that takes its messages one at
// a time.
type Consumer struct {
	cfg        ConsumerConfig
	reader     *kafkago.Reader
	handler    Handler
	logger     *slog.Logger
	tracer     trace.Tracer
	propagator propagation.TextMapPropagator
}

func NewConsumer(
	cfg ConsumerConfig,
	handler Handler,
	logger *slog.Logger,
	tracers trace.TracerProvider,
	propagator propagation.TextMapPropagator,
) *Consumer {
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 1
	}
	return &Consumer{
		cfg: cfg,
		reader: kafkago.NewReader(kafkago.ReaderConfig{
			Brokers: cfg.Brokers,
			Topic:   cfg.Topic,
			GroupID: cfg.GroupID,
			// A new group starts from the beginning, so commands sent before
			// the service first started are not skipped.
			StartOffset: kafkago.FirstOffset,
			MinBytes:    1,
			MaxBytes:    maxFetchBytes,
			MaxWait:     maxWait,
			// No automatic commit: FetchMessage + CommitMessages by hand.
			CommitInterval: 0,
		}),
		handler:    handler,
		logger:     logger,
		tracer:     tracers.Tracer(producerTracerName),
		propagator: propagator,
	}
}

// Run reads and handles messages until ctx is cancelled. Cancelling stops the
// fetching, lets every worker finish the message it is handling, and returns.
// Messages that were fetched but not started stay uncommitted and are
// delivered again later. The handler gets a context that the cancellation does
// not reach, so the current message is finished properly.
func (c *Consumer) Run(ctx context.Context) error {
	handlerCtx := context.WithoutCancel(ctx)
	slots := make(chan struct{}, c.cfg.Concurrency)
	workers := map[int]chan kafkago.Message{}
	var wg sync.WaitGroup

	c.fetchLoop(ctx, func(m kafkago.Message) bool {
		ch, ok := workers[m.Partition]
		if !ok {
			ch = make(chan kafkago.Message, partitionBuffer)
			workers[m.Partition] = ch
			wg.Add(1)
			go func() {
				defer wg.Done()
				c.work(ctx, handlerCtx, ch, slots)
			}()
		}

		select {
		case ch <- m:
			return true
		case <-ctx.Done():
			return false
		}
	})

	// The workers finish the message in hand, and only then the reader is
	// closed: they still commit through it.
	for _, ch := range workers {
		close(ch)
	}
	wg.Wait()
	return c.reader.Close()
}

// fetchLoop gives every fetched message to dispatch until ctx ends or dispatch
// says stop.
func (c *Consumer) fetchLoop(ctx context.Context, dispatch func(kafkago.Message) bool) {
	for {
		m, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, io.EOF) {
				return
			}
			c.logger.ErrorContext(ctx, "fetch message failed", slog.Any("error", err))
			if !sleep(ctx, fetchErrorPause) {
				return
			}
			continue
		}
		if !dispatch(m) {
			return
		}
	}
}

// work handles the messages of one partition one after another.
func (c *Consumer) work(runCtx, handlerCtx context.Context, in <-chan kafkago.Message, slots chan struct{}) {
	for m := range in {
		if runCtx.Err() != nil {
			// Shutting down: leave the message uncommitted for the next start.
			continue
		}
		slots <- struct{}{}
		c.handle(runCtx, handlerCtx, m)
		<-slots
	}
}

func (c *Consumer) handle(runCtx, handlerCtx context.Context, m kafkago.Message) {
	msg := Message{
		Topic:     m.Topic,
		Partition: m.Partition,
		Offset:    m.Offset,
		Key:       m.Key,
		Value:     m.Value,
		Headers:   fromHeaders(m.Headers),
		Time:      m.Time,
	}

	// The producer's trace context rides in the headers: the consume span
	// continues that trace instead of starting a new one.
	ctx := c.propagator.Extract(handlerCtx, propagation.MapCarrier(msg.Headers))
	ctx, span := c.tracer.Start(ctx, msg.Topic+" consume", trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", msg.Topic),
			attribute.String("messaging.operation.type", "process"),
			attribute.String("messaging.consumer.group.name", c.cfg.GroupID),
			attribute.Int("messaging.destination.partition.id", msg.Partition),
			attribute.Int64("messaging.kafka.offset", msg.Offset),
		))
	defer span.End()

	for {
		err := c.handler(ctx, msg)
		if err == nil {
			break
		}
		span.RecordError(err)
		span.SetStatus(codes.Error, "handler failed")
		c.logger.ErrorContext(ctx, "handler failed, message will be handled again",
			slog.String("topic", msg.Topic),
			slog.Int("partition", msg.Partition),
			slog.Int64("offset", msg.Offset),
			slog.Any("error", err),
		)
		if !sleep(runCtx, failedHandlerPause) {
			// Shutting down: no commit, the message comes again after restart.
			return
		}
	}

	commitCtx, cancel := context.WithTimeout(ctx, commitTimeout)
	defer cancel()
	if err := c.reader.CommitMessages(commitCtx, m); err != nil {
		// Not fatal: after a rebalance the commit may be refused. The message
		// is delivered again and the idempotent handler absorbs it.
		c.logger.ErrorContext(ctx, "commit offset failed",
			slog.String("topic", msg.Topic),
			slog.Int("partition", msg.Partition),
			slog.Int64("offset", msg.Offset),
			slog.Any("error", err),
		)
	}
}

// sleep waits for d or until ctx ends; false means ctx ended.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
