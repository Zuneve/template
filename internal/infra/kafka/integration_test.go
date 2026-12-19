//go:build integration

package kafka_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	kafkago "github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	"github.com/Zuneve/template/internal/infra/kafka"
)

const partitions = 3

func TestMain(m *testing.M) {
	// kafka-go keeps a few background goroutines of its own; the goleak check
	// is about ours: a consumer or a producer that does not stop.
	goleak.VerifyTestMain(m, goleak.IgnoreCurrent())
}

func brokers(t *testing.T) []string {
	t.Helper()

	v := os.Getenv("BROKER_BROKERS")
	if v == "" {
		t.Fatal("BROKER_BROKERS is not set: start the environment with `tripgoctl environment start` and run `make test-integration`")
	}
	return strings.Split(v, ",")
}

// newTopic creates a topic with three partitions that lives for one test.
func newTopic(t *testing.T) string {
	t.Helper()

	name := "test." + uuid.NewString()
	transport := &kafkago.Transport{}
	client := &kafkago.Client{Addr: kafkago.TCP(brokers(t)...), Transport: transport}
	resp, err := client.CreateTopics(t.Context(), &kafkago.CreateTopicsRequest{
		Topics: []kafkago.TopicConfig{{Topic: name, NumPartitions: partitions, ReplicationFactor: 1}},
	})
	require.NoError(t, err)
	require.NoError(t, resp.Errors[name])

	t.Cleanup(func() {
		_, _ = client.DeleteTopics(context.Background(), &kafkago.DeleteTopicsRequest{Topics: []string{name}})
		transport.CloseIdleConnections()
	})
	return name
}

type tracing struct {
	provider *sdktrace.TracerProvider
	recorder *tracetest.SpanRecorder
}

func newTracing(t *testing.T) tracing {
	t.Helper()

	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	return tracing{provider: tp, recorder: rec}
}

func newProducer(t *testing.T, tr tracing) *kafka.Producer {
	t.Helper()

	m := NewMockpublishMetrics(gomock.NewController(t))
	m.EXPECT().MessagingPublishFinished(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes()
	p := kafka.NewProducer(brokers(t), m, tr.provider, propagation.TraceContext{})
	t.Cleanup(func() { require.NoError(t, p.Close()) })
	return p
}

type consumerOpts struct {
	topic       string
	group       string
	concurrency int
}

func startConsumer(t *testing.T, tr tracing, o consumerOpts, h kafka.Process) (stop func()) {
	t.Helper()

	return startConsumerWithDLQ(t, tr, o, h, func(context.Context, kafka.Message, error) error {
		t.Error("a message went to the dead letter handler")
		return nil
	})
}

func startConsumerWithDLQ(t *testing.T, tr tracing, o consumerOpts, h kafka.Process, dl kafka.DeadLetter) (stop func()) {
	t.Helper()

	if o.group == "" {
		o.group = "group-" + uuid.NewString()
	}
	c := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers: brokers(t), Topic: o.topic, GroupID: o.group, Concurrency: o.concurrency,
	}, h, dl, slog.New(slog.NewTextHandler(io.Discard, nil)), tr.provider, propagation.TraceContext{})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()

	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(30 * time.Second):
				t.Fatal("consumer did not stop")
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func publish(t *testing.T, p *kafka.Producer, topic, key, value string, headers ...kafka.Header) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	require.NoError(t, p.Publish(ctx, kafka.Message{
		Topic: topic, Key: []byte(key), Value: []byte(value), Headers: headers,
	}))
}

func lagOf(t *testing.T, topic, group string) int64 {
	t.Helper()

	reader := kafka.NewLagReader(brokers(t), topic, group)
	defer reader.Close()

	lag, err := reader.Lag(t.Context())
	require.NoError(t, err)
	return lag
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	require.Eventually(t, cond, 30*time.Second, 50*time.Millisecond, what)
}

func TestRoundTrip_KeyValueHeadersAndTrace(t *testing.T) {
	topic, tr := newTopic(t), newTracing(t)
	got := make(chan kafka.Message, 1)
	startConsumer(t, tr, consumerOpts{topic: topic}, func(_ context.Context, m kafka.Message) error {
		got <- m
		return nil
	})

	publish(t, newProducer(t, tr), topic, "driver-1", `{"a":1}`,
		kafka.NewHeader("event_type", "x"), kafka.NewHeader("dup", "first"), kafka.NewHeader("dup", "second"))

	select {
	case m := <-got:
		require.Equal(t, topic, m.Topic)
		require.Equal(t, "driver-1", string(m.Key))
		require.Equal(t, `{"a":1}`, string(m.Value))
		eventType, _ := m.Header("event_type")
		require.Equal(t, "x", eventType)
		traceparent, _ := m.Header("traceparent")
		require.NotEmpty(t, traceparent, "the trace context rides in a header")
		var dups []string
		for _, h := range m.Headers {
			if h.Key == "dup" {
				dups = append(dups, string(h.Value))
			}
		}
		require.Equal(t, []string{"first", "second"}, dups, "a repeated header key survives the round trip")
	case <-time.After(30 * time.Second):
		t.Fatal("message was not consumed")
	}

	waitFor(t, "publish and consume spans in one trace", func() bool { return len(tr.recorder.Ended()) >= 2 })
	var publishSpan, consumeSpan sdktrace.ReadOnlySpan
	for _, s := range tr.recorder.Ended() {
		switch s.Name() {
		case topic + " publish":
			publishSpan = s
		case topic + " consume":
			consumeSpan = s
		}
	}
	require.NotNil(t, publishSpan)
	require.NotNil(t, consumeSpan)
	require.Equal(t, publishSpan.SpanContext().TraceID(), consumeSpan.SpanContext().TraceID())
	require.Equal(t, publishSpan.SpanContext().SpanID(), consumeSpan.Parent().SpanID())
}

func TestPublish_SameKeySamePartition(t *testing.T) {
	topic, tr := newTopic(t), newTracing(t)
	var mu sync.Mutex
	partitionOf := map[string]map[int]bool{}
	var count atomic.Int32
	startConsumer(t, tr, consumerOpts{topic: topic, concurrency: 3}, func(_ context.Context, m kafka.Message) error {
		mu.Lock()
		defer mu.Unlock()
		if partitionOf[string(m.Key)] == nil {
			partitionOf[string(m.Key)] = map[int]bool{}
		}
		partitionOf[string(m.Key)][m.Partition] = true
		count.Add(1)
		return nil
	})

	p := newProducer(t, tr)
	keys := []string{"a", "b", "c", "d", "e", "f"}
	for i := range 4 {
		for _, k := range keys {
			publish(t, p, topic, k, string(rune('0'+i)))
		}
	}

	waitFor(t, "all messages consumed", func() bool { return int(count.Load()) == 4*len(keys) })
	used := map[int]bool{}
	for k, ps := range partitionOf {
		require.Len(t, ps, 1, "key %s must stay in one partition", k)
		for p := range ps {
			used[p] = true
		}
	}
	require.Greater(t, len(used), 1, "different keys spread over partitions")
}

func TestConsumer_OrderInsidePartitionAndBoundedConcurrency(t *testing.T) {
	topic, tr := newTopic(t), newTracing(t)
	const limit = 2
	var mu sync.Mutex
	var current, peak int
	seen := map[string][]string{}
	var count atomic.Int32
	startConsumer(t, tr, consumerOpts{topic: topic, concurrency: limit}, func(_ context.Context, m kafka.Message) error {
		mu.Lock()
		current++
		peak = max(peak, current)
		mu.Unlock()

		time.Sleep(30 * time.Millisecond)

		mu.Lock()
		current--
		seen[string(m.Key)] = append(seen[string(m.Key)], string(m.Value))
		mu.Unlock()
		count.Add(1)
		return nil
	})

	p := newProducer(t, tr)
	keys := []string{"a", "b", "c", "d", "e", "f"}
	for i := range 5 {
		for _, k := range keys {
			publish(t, p, topic, k, string(rune('0'+i)))
		}
	}

	waitFor(t, "all messages consumed", func() bool { return int(count.Load()) == 5*len(keys) })
	mu.Lock()
	defer mu.Unlock()
	for k, values := range seen {
		require.Equal(t, []string{"0", "1", "2", "3", "4"}, values, "key %s must be handled in order", k)
	}
	require.LessOrEqual(t, peak, limit, "no more than Concurrency messages at once")
	require.Equal(t, limit, peak, "and the limit is actually used")
}

func TestConsumer_CommitsAfterHandlerAndLagGoesToZero(t *testing.T) {
	topic, tr := newTopic(t), newTracing(t)
	const group = "lag-group"
	release := make(chan struct{})
	var started atomic.Int32
	startConsumer(t, tr, consumerOpts{topic: topic, group: group, concurrency: 1}, func(_ context.Context, _ kafka.Message) error {
		started.Add(1)
		<-release
		return nil
	})

	p := newProducer(t, tr)
	for range 3 {
		publish(t, p, topic, "same", "v")
	}
	waitFor(t, "the handler is holding the first message", func() bool { return started.Load() == 1 })
	require.Equal(t, int64(3), lagOf(t, topic, group), "nothing is committed while the handler is busy")

	close(release)
	waitFor(t, "lag goes to zero", func() bool { return lagOf(t, topic, group) == 0 })
}

func TestConsumer_FailedMessageGoesToDeadLetterAndIsNotProcessedAgain(t *testing.T) {
	topic, tr := newTopic(t), newTracing(t)
	const group = "dlq-group"
	var processed, attempts atomic.Int32
	var gotCause atomic.Value
	startConsumerWithDLQ(t, tr, consumerOpts{topic: topic, group: group},
		func(context.Context, kafka.Message) error {
			processed.Add(1)
			return errors.New("cannot create the trip")
		},
		func(_ context.Context, _ kafka.Message, cause error) error {
			gotCause.Store(cause.Error())
			if attempts.Add(1) == 1 {
				return errors.New("dlq is down")
			}
			return nil
		})

	publish(t, newProducer(t, tr), topic, "k", "v")

	waitFor(t, "second delivery attempt", func() bool { return attempts.Load() >= 2 })
	waitFor(t, "committed after the dead letter took it", func() bool { return lagOf(t, topic, group) == 0 })
	require.Equal(t, int32(2), attempts.Load(), "the dead letter is asked again until it accepts")
	require.Equal(t, int32(1), processed.Load(), "the command itself is processed once, never retried")
	require.Equal(t, "cannot create the trip", gotCause.Load())
}

func TestConsumer_BusyPartitionDoesNotHoldTheOthers(t *testing.T) {
	topic, tr := newTopic(t), newTracing(t)
	balancer := &kafkago.Hash{}
	partitionOf := func(key string) int {
		return balancer.Balance(kafkago.Message{Key: []byte(key)}, 0, 1, 2)
	}

	// Many more messages for one partition than any buffer would hold, and a
	// few for the others.
	const blockedPartition = 0
	var blockedKeys, otherKeys []string
	for i := 0; len(blockedKeys) < 40 || len(otherKeys) < 8; i++ {
		key := "key-" + string(rune('a'+i%26)) + "-" + uuid.NewString()[:8]
		switch {
		case partitionOf(key) == blockedPartition && len(blockedKeys) < 40:
			blockedKeys = append(blockedKeys, key)
		case partitionOf(key) != blockedPartition && len(otherKeys) < 8:
			otherKeys = append(otherKeys, key)
		}
	}

	release := make(chan struct{})
	var blockedStarted, otherDone, blockedDone atomic.Int32
	startConsumer(t, tr, consumerOpts{topic: topic, concurrency: 3}, func(_ context.Context, m kafka.Message) error {
		if m.Partition == blockedPartition {
			blockedStarted.Add(1)
			<-release
			blockedDone.Add(1)
			return nil
		}
		otherDone.Add(1)
		return nil
	})

	p := newProducer(t, tr)
	for _, k := range blockedKeys {
		publish(t, p, topic, k, "v")
	}
	waitFor(t, "the blocked partition is stuck on its first message", func() bool { return blockedStarted.Load() == 1 })
	for _, k := range otherKeys {
		publish(t, p, topic, k, "v")
	}

	waitFor(t, "the other partitions are handled while one is stuck", func() bool {
		return int(otherDone.Load()) == len(otherKeys)
	})
	require.Equal(t, int32(0), blockedDone.Load(), "the stuck partition really is stuck")
	require.Equal(t, int32(1), blockedStarted.Load(), "and it handles its messages one at a time")

	close(release)
	waitFor(t, "the stuck partition catches up", func() bool { return int(blockedDone.Load()) == len(blockedKeys) })
}

func TestConsumer_ShutdownFinishesCurrentMessage(t *testing.T) {
	topic, tr := newTopic(t), newTracing(t)
	const group = "shutdown-group"
	started := make(chan struct{})
	var finished atomic.Bool
	stop := startConsumer(t, tr, consumerOpts{topic: topic, group: group}, func(_ context.Context, _ kafka.Message) error {
		close(started)
		time.Sleep(500 * time.Millisecond)
		finished.Store(true)
		return nil
	})

	p := newProducer(t, tr)
	publish(t, p, topic, "k", "first")
	publish(t, p, topic, "k", "second")
	<-started

	stop()

	require.True(t, finished.Load(), "the message in hand is finished before Run returns")
	require.Equal(t, int64(1), lagOf(t, topic, group), "the first is committed, the second waits for the next start")
}

func TestPublish_RequiresTopic(t *testing.T) {
	p := newProducer(t, newTracing(t))

	require.Error(t, p.Publish(t.Context(), kafka.Message{Key: []byte("k")}))
}

func TestPublish_BrokerDownFailsWithinContext(t *testing.T) {
	m := NewMockpublishMetrics(gomock.NewController(t))
	m.EXPECT().MessagingPublishFinished(gomock.Any(), "t", gomock.Any())
	tr := newTracing(t)
	p := kafka.NewProducer([]string{"127.0.0.1:1"}, m, tr.provider, propagation.TraceContext{})
	defer func() { _ = p.Close() }()

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	start := time.Now()
	err := p.Publish(ctx, kafka.Message{Topic: "t", Key: []byte("k"), Value: []byte("v")})

	require.Error(t, err)
	require.Less(t, time.Since(start), 5*time.Second)
}
