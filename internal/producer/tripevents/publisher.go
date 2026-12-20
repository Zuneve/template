// Package tripevents publishes the trip events to the events topic. The wire
// format is described in contracts/events/README.md.
package tripevents

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"

	domain "github.com/Zuneve/template/internal/domain/trip"
	"github.com/Zuneve/template/internal/infra/kafka"
)

const (
	// EventTripCompleted is the event_type of a completed trip.
	EventTripCompleted = "trip.completed"

	contentTypeJSON = "application/json"
)

// TripCompletedEvent is the body of trip.events.v1.
type TripCompletedEvent struct {
	EventID    uuid.UUID `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     uuid.UUID `json:"trip_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}

// Options are the retry settings of a Publisher.
type Options struct {
	// Retry repeats a publish after a retryable failure, with backoff.
	Retry retrier
	// Budget bounds the whole publish, all attempts and pauses included. A
	// finished trip answers its HTTP client only after this call, so with the
	// broker down the client waits at most this long.
	Budget time.Duration
	// AttemptTimeout bounds one attempt, so that a stuck attempt leaves room
	// for the next ones inside the budget.
	AttemptTimeout time.Duration
}

type Publisher struct {
	broker  broker
	topic   string
	metrics eventMetrics
	opts    Options
	now     func() time.Time
}

func New(broker broker, topic string, metrics eventMetrics, opts Options) *Publisher {
	return &Publisher{broker: broker, topic: topic, metrics: metrics, opts: opts, now: time.Now}
}

// TripCompleted publishes the completion of trip. The key is the trip id and
// the event id is a fresh UUID, the same in the header and in the body. The
// result is counted in tripgo.events.published; an error means the event is
// lost: it was not accepted by the broker within the budget.
//
// A failed attempt is repeated with exponential backoff, but only if it is
// worth it (the broker is unreachable, timeouts, temporary broker errors). The
// event, and its event_id, are made once and sent as they are on every
// attempt: if the broker did accept an attempt whose answer got lost, the
// repeat is a duplicate with the same event_id, which a consumer can drop.
//
// The publish does not follow the cancellation of ctx: the trip is already
// completed, and a client that hangs up must not lose its event. The values
// of ctx (the trace) are kept.
func (p *Publisher) TripCompleted(ctx context.Context, trip domain.Trip) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.opts.Budget)
	defer cancel()

	err := p.publish(ctx, trip)
	result := "ok"
	if err != nil {
		result = "error"
	}
	p.metrics.EventPublished(ctx, EventTripCompleted, result)
	return err
}

func (p *Publisher) publish(ctx context.Context, trip domain.Trip) error {
	if trip.FinishedAt == nil {
		return fmt.Errorf("trip %s has no finish time", trip.ID)
	}

	event := TripCompletedEvent{
		EventID:    uuid.New(),
		EventType:  EventTripCompleted,
		TripID:     trip.ID,
		UserID:     trip.UserID,
		DriverID:   trip.DriverID,
		Price:      trip.Price,
		StartedAt:  trip.StartedAt.UTC(),
		FinishedAt: trip.FinishedAt.UTC(),
		OccurredAt: p.now().UTC(),
	}
	body, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode trip completed event: %w", err)
	}

	msg := kafka.Message{
		Topic: p.topic,
		Key:   []byte(trip.ID.String()),
		Value: body,
		Headers: []kafka.Header{
			kafka.NewHeader("event_type", EventTripCompleted),
			kafka.NewHeader("event_id", event.EventID.String()),
			kafka.NewHeader("content-type", contentTypeJSON),
		},
	}
	return p.opts.Retry.Do(ctx, func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, p.opts.AttemptTimeout)
		defer cancel()
		return p.broker.Publish(ctx, msg)
	})
}
