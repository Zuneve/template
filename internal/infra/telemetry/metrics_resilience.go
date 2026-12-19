package telemetry

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// resilienceMetrics are the instruments of retries, the rate limiter, the
// circuit breaker and the trip cache.
type resilienceMetrics struct {
	retries           metric.Int64Counter
	ratelimitDecision metric.Int64Counter
	breakerTransition metric.Int64Counter
	cacheRequests     metric.Int64Counter
	cacheEvictions    metric.Int64Counter
}

func newResilienceMetrics(meter metric.Meter) (resilienceMetrics, error) {
	var m resilienceMetrics
	var err error

	if m.retries, err = meter.Int64Counter("tripgo.retries",
		metric.WithUnit("{retry}"),
		metric.WithDescription("Calls repeated after a retryable failure, by target: push or events."),
	); err != nil {
		return m, fmt.Errorf("create tripgo.retries: %w", err)
	}
	if m.ratelimitDecision, err = meter.Int64Counter("tripgo.ratelimit.decisions",
		metric.WithUnit("{decision}"),
		metric.WithDescription("Rate limiter decisions: allowed, delayed or rejected."),
	); err != nil {
		return m, fmt.Errorf("create tripgo.ratelimit.decisions: %w", err)
	}
	if m.breakerTransition, err = meter.Int64Counter("tripgo.breaker.transitions",
		metric.WithUnit("{transition}"),
		metric.WithDescription("Circuit breaker state changes of the Push Service client."),
	); err != nil {
		return m, fmt.Errorf("create tripgo.breaker.transitions: %w", err)
	}
	if m.cacheRequests, err = meter.Int64Counter("tripgo.cache.requests",
		metric.WithUnit("{request}"),
		metric.WithDescription("Trip cache lookups: hit, miss (went to the database) or shared (waited for another lookup of the same trip)."),
	); err != nil {
		return m, fmt.Errorf("create tripgo.cache.requests: %w", err)
	}
	if m.cacheEvictions, err = meter.Int64Counter("tripgo.cache.evictions",
		metric.WithUnit("{entry}"),
		metric.WithDescription("Entries removed from the trip cache: capacity, expired or invalidated."),
	); err != nil {
		return m, fmt.Errorf("create tripgo.cache.evictions: %w", err)
	}
	return m, nil
}

// PushRetry counts one repeated call to the Push Service.
func (m *Metrics) PushRetry(ctx context.Context) { m.retry(ctx, "push") }

// EventRetry counts one repeated publish to the broker.
func (m *Metrics) EventRetry(ctx context.Context) { m.retry(ctx, "events") }

func (m *Metrics) retry(ctx context.Context, target string) {
	m.retries.Add(ctx, 1, metric.WithAttributes(attribute.String("target", target)))
}

// RateLimitDecision counts what the limiter did with a call: result is
// "allowed", "delayed" or "rejected".
func (m *Metrics) RateLimitDecision(ctx context.Context, result string) {
	m.ratelimitDecision.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

// BreakerTransition counts a circuit breaker state change.
func (m *Metrics) BreakerTransition(ctx context.Context, from, to string) {
	m.breakerTransition.Add(ctx, 1, metric.WithAttributes(
		attribute.String("from", from),
		attribute.String("to", to),
	))
}

// CacheRequest counts a trip cache lookup: result is "hit", "miss" or "shared".
func (m *Metrics) CacheRequest(ctx context.Context, result string) {
	m.cacheRequests.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

// CacheEviction counts an entry removed from the cache: reason is "capacity",
// "expired" or "invalidated".
func (m *Metrics) CacheEviction(ctx context.Context, reason string) {
	m.cacheEvictions.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", reason)))
}

// ObserveCacheSize registers the tripgo.cache.size gauge.
func (m *Metrics) ObserveCacheSize(size func() int64) error {
	_, err := m.meter.Int64ObservableGauge("tripgo.cache.size",
		metric.WithUnit("{entry}"),
		metric.WithDescription("Entries in the trip cache."),
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			o.Observe(size())
			return nil
		}),
	)
	if err != nil {
		return fmt.Errorf("create tripgo.cache.size: %w", err)
	}
	return nil
}
