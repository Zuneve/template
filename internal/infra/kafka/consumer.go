package kafka

import (
	"context"
	"errors"
	"fmt"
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
	groupErrorPause = time.Second
	fetchErrorPause = time.Second
	// deadLetterPause is how long to wait before the next attempt to deliver a
	// message to the dead letter topic.
	deadLetterPause = time.Second
	commitTimeout   = 5 * time.Second
	maxFetchBytes   = 1 << 20
	maxWait         = 500 * time.Millisecond
)

// Process handles one message once. nil means the message is dealt with. An
// error means it could not be handled: the consumer gives it to DeadLetter
// and does not call Process for it again.
type Process func(ctx context.Context, msg Message) error

// DeadLetter takes a message that Process failed on, together with the error.
// nil means the message is parked for good and its offset may be committed.
// The consumer calls it again, after a pause, until it returns nil: the only
// thing that can fail here is the broker, and without it nothing else works
// either. The command itself is never run twice because of this.
type DeadLetter func(ctx context.Context, msg Message, cause error) error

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
// after Process (or DeadLetter) is done with it. A crash between the two means
// the message is delivered again, so Process must be idempotent.
//
// Every assigned partition is read by its own goroutine with its own reader,
// so partitions do not wait for each other: a slow or stuck partition holds
// only itself. Inside one partition messages are handled one at a time, in
// order. When the group rebalances, the goroutines of the old assignment
// finish the message in hand and stop, and new ones start.
type Consumer struct {
	cfg        ConsumerConfig
	process    Process
	deadLetter DeadLetter
	logger     *slog.Logger
	tracer     trace.Tracer
	propagator propagation.TextMapPropagator

	commitMu sync.Mutex
}

func NewConsumer(
	cfg ConsumerConfig,
	process Process,
	deadLetter DeadLetter,
	logger *slog.Logger,
	tracers trace.TracerProvider,
	propagator propagation.TextMapPropagator,
) *Consumer {
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 1
	}
	return &Consumer{
		cfg:        cfg,
		process:    process,
		deadLetter: deadLetter,
		logger:     logger,
		tracer:     tracers.Tracer(producerTracerName),
		propagator: propagator,
	}
}

// Run reads and handles messages until ctx is cancelled. Cancelling stops the
// fetching, lets every partition finish the message it is handling, leaves the
// group and returns. Messages that were not started stay uncommitted and are
// delivered again later. The handlers get a context that the cancellation does
// not reach, so the message in hand is finished properly.
func (c *Consumer) Run(ctx context.Context) error {
	group, err := kafkago.NewConsumerGroup(kafkago.ConsumerGroupConfig{
		ID:      c.cfg.GroupID,
		Brokers: c.cfg.Brokers,
		Topics:  []string{c.cfg.Topic},
		// A new group starts from the beginning, so commands sent before the
		// service first started are not skipped.
		StartOffset: kafkago.FirstOffset,
		ErrorLogger: kafkago.LoggerFunc(func(format string, args ...any) {
			c.logger.WarnContext(ctx, "consumer group", slog.String("message", fmt.Sprintf(format, args...)))
		}),
	})
	if err != nil {
		return err
	}

	handlerCtx := context.WithoutCancel(ctx)
	slots := make(chan struct{}, c.cfg.Concurrency)

	for {
		gen, err := group.Next(ctx)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, kafkago.ErrGroupClosed) {
				break
			}
			c.logger.ErrorContext(ctx, "join consumer group failed", slog.Any("error", err))
			if !sleep(ctx, groupErrorPause) {
				break
			}
			continue
		}

		for _, a := range gen.Assignments[c.cfg.Topic] {
			gen.Start(func(genCtx context.Context) {
				c.consumePartition(ctx, handlerCtx, genCtx, gen, a, slots)
			})
		}
	}

	// Close waits for the partition goroutines of the last generation: they
	// finish the message in hand, and only then the group is left.
	return group.Close()
}

// consumePartition reads one partition until the generation ends or the
// consumer is stopped. It must not return earlier: the first goroutine that
// returns ends the whole generation and starts a rebalance.
func (c *Consumer) consumePartition(
	runCtx, handlerCtx, genCtx context.Context,
	gen *kafkago.Generation,
	a kafkago.PartitionAssignment,
	slots chan struct{},
) {
	fetchCtx, cancel := context.WithCancel(genCtx)
	defer cancel()
	stop := context.AfterFunc(runCtx, cancel)
	defer stop()

	reader := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:   c.cfg.Brokers,
		Topic:     c.cfg.Topic,
		Partition: a.ID,
		MinBytes:  1,
		MaxBytes:  maxFetchBytes,
		MaxWait:   maxWait,
	})
	defer func() { _ = reader.Close() }()
	if err := reader.SetOffset(a.Offset); err != nil {
		c.logger.ErrorContext(runCtx, "set partition offset failed",
			slog.Int("partition", a.ID), slog.Any("error", err))
		<-fetchCtx.Done() // idle until the generation ends: returning would start a rebalance loop
		return
	}

	for {
		m, err := reader.FetchMessage(fetchCtx)
		if err != nil {
			if fetchCtx.Err() != nil {
				return
			}
			c.logger.ErrorContext(runCtx, "fetch message failed",
				slog.Int("partition", a.ID), slog.Any("error", err))
			if !sleep(fetchCtx, fetchErrorPause) {
				return
			}
			continue
		}

		select {
		case slots <- struct{}{}:
		case <-fetchCtx.Done():
			return // not started: stays uncommitted
		}
		c.handle(runCtx, handlerCtx, gen, m)
		<-slots
	}
}

func (c *Consumer) handle(runCtx, handlerCtx context.Context, gen *kafkago.Generation, m kafkago.Message) {
	msg := Message{
		Topic:     m.Topic,
		Partition: m.Partition,
		Offset:    m.Offset,
		Key:       m.Key,
		Value:     m.Value,
		Headers:   fromKafkaHeaders(m.Headers),
		Time:      m.Time,
	}

	// The producer's trace context rides in the headers: the consume span
	// continues that trace instead of starting a new one.
	ctx := c.propagator.Extract(handlerCtx, headerCarrier{headers: &msg.Headers})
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

	if err := c.process(ctx, msg); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "process failed")
		if !c.deliverToDeadLetter(runCtx, ctx, msg, err) {
			return // shutting down: no commit, the message comes again after the restart
		}
	}

	c.commit(ctx, gen, msg)
}

// deliverToDeadLetter hands the failed message to DeadLetter until it takes
// it. false means the consumer was stopped before that.
func (c *Consumer) deliverToDeadLetter(runCtx, ctx context.Context, msg Message, cause error) bool {
	for {
		err := c.deadLetter(ctx, msg, cause)
		if err == nil {
			return true
		}
		c.logger.ErrorContext(ctx, "dead letter delivery failed, will try again",
			slog.String("topic", msg.Topic),
			slog.Int("partition", msg.Partition),
			slog.Int64("offset", msg.Offset),
			slog.Any("error", err),
		)
		if !sleep(runCtx, deadLetterPause) {
			return false
		}
	}
}

// commit stores the offset after msg. A failure is not fatal: after a
// rebalance the commit may be refused, the message is delivered again, and the
// idempotent Process absorbs it.
func (c *Consumer) commit(ctx context.Context, gen *kafkago.Generation, msg Message) {
	// One commit at a time: all partitions share the connection of the generation.
	c.commitMu.Lock()
	defer c.commitMu.Unlock()

	done := make(chan error, 1)
	go func() {
		done <- gen.CommitOffsets(map[string]map[int]int64{msg.Topic: {msg.Partition: msg.Offset + 1}})
	}()

	timer := time.NewTimer(commitTimeout)
	defer timer.Stop()
	var err error
	select {
	case err = <-done:
	case <-timer.C:
		err = context.DeadlineExceeded
	}
	if err != nil {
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
