package tripevents_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	domain "github.com/Zuneve/template/internal/domain/trip"
	"github.com/Zuneve/template/internal/infra/kafka"
	"github.com/Zuneve/template/internal/infra/resilience"
	"github.com/Zuneve/template/internal/infra/resilience/clocktest"
	"github.com/Zuneve/template/internal/producer/tripevents"
)

var (
	tripID   = uuid.MustParse("1f0a9c62-4a1c-4f2e-9d33-2a4bb0f0b111")
	userID   = uuid.MustParse("5cb72c04-7650-45c9-a79b-bcdba0631e0c")
	driverID = uuid.MustParse("8860b315-ec86-42eb-a17c-7c163d721ff5")
)

func completedTrip() domain.Trip {
	moscow := time.FixedZone("MSK", 3*60*60)
	started := time.Date(2026, 8, 24, 15, 0, 0, 0, moscow)
	finished := time.Date(2026, 8, 24, 15, 18, 0, 0, moscow)
	return domain.Trip{
		ID: tripID, UserID: userID, DriverID: driverID, Price: 1450,
		Status: domain.StatusCompleted, StartedAt: started, FinishedAt: &finished,
	}
}

var errDown = errors.New("broker down")

func newPublisher(t *testing.T) (*tripevents.Publisher, *Mockbroker, *MockeventMetrics) {
	t.Helper()

	p, b, m, _ := newPublisherWithClock(t)
	return p, b, m
}

func newPublisherWithClock(t *testing.T) (*tripevents.Publisher, *Mockbroker, *MockeventMetrics, *clocktest.Clock) {
	t.Helper()

	ctrl := gomock.NewController(t)
	b, m := NewMockbroker(ctrl), NewMockeventMetrics(ctrl)
	clock := clocktest.New(time.Now())
	retry, err := resilience.NewRetrier(
		resilience.BackoffConfig{MaxAttempts: 3, Initial: 50 * time.Millisecond, Max: time.Second, Multiplier: 2},
		func(err error) resilience.Decision { return resilience.Decision{Retry: errors.Is(err, errDown)} },
		resilience.WithClock(clock),
	)
	require.NoError(t, err)
	opts := tripevents.Options{Retry: retry, Budget: 2 * time.Second, AttemptTimeout: 600 * time.Millisecond}
	return tripevents.New(b, "trip.events.v1", m, opts), b, m, clock
}

func TestTripCompleted_FormsTheMessage(t *testing.T) {
	p, b, m := newPublisher(t)
	var got kafka.Message
	b.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, msg kafka.Message) error {
		got = msg
		return nil
	})
	m.EXPECT().EventPublished(gomock.Any(), "trip.completed", "ok")

	require.NoError(t, p.TripCompleted(context.Background(), completedTrip()))

	require.Equal(t, "trip.events.v1", got.Topic)
	require.Equal(t, tripID.String(), string(got.Key), "the key is the trip id")

	require.Equal(t, "trip.completed", header(t, got, "event_type"))
	require.Equal(t, "application/json", header(t, got, "content-type"))

	var body map[string]any
	require.NoError(t, json.Unmarshal(got.Value, &body))
	require.Equal(t, "trip.completed", body["event_type"])
	require.Equal(t, tripID.String(), body["trip_id"])
	require.Equal(t, userID.String(), body["user_id"])
	require.Equal(t, driverID.String(), body["driver_id"])
	require.InDelta(t, 1450, body["price"], 0)
	require.Equal(t, "2026-08-24T12:00:00Z", body["started_at"], "times are UTC")
	require.Equal(t, "2026-08-24T12:18:00Z", body["finished_at"])
	require.NotEmpty(t, body["occurred_at"])

	eventID, err := uuid.Parse(header(t, got, "event_id"))
	require.NoError(t, err, "event_id is a UUID")
	require.Equal(t, eventID.String(), body["event_id"], "the header and the body carry the same id")
}

func TestTripCompleted_EveryEventHasItsOwnID(t *testing.T) {
	p, b, m := newPublisher(t)
	var ids []string
	b.EXPECT().Publish(gomock.Any(), gomock.Any()).Times(2).DoAndReturn(func(_ context.Context, msg kafka.Message) error {
		ids = append(ids, header(t, msg, "event_id"))
		return nil
	})
	m.EXPECT().EventPublished(gomock.Any(), gomock.Any(), gomock.Any()).Times(2)

	require.NoError(t, p.TripCompleted(context.Background(), completedTrip()))
	require.NoError(t, p.TripCompleted(context.Background(), completedTrip()))

	require.NotEqual(t, ids[0], ids[1])
}

func TestTripCompleted_BrokerErrorIsReturnedAndCounted(t *testing.T) {
	p, b, m := newPublisher(t)
	b.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(errDown).Times(3)
	m.EXPECT().EventPublished(gomock.Any(), "trip.completed", "error")

	err := p.TripCompleted(context.Background(), completedTrip())

	require.ErrorIs(t, err, errDown)
}

func TestTripCompleted_RetriesWithBackoffAndSendsTheSameEvent(t *testing.T) {
	p, b, m, clock := newPublisherWithClock(t)
	var sent []kafka.Message
	b.EXPECT().Publish(gomock.Any(), gomock.Any()).Times(3).DoAndReturn(func(ctx context.Context, msg kafka.Message) error {
		_, hasDeadline := ctx.Deadline()
		require.True(t, hasDeadline, "every attempt has its own timeout")
		sent = append(sent, msg)
		if len(sent) < 3 {
			return errDown
		}
		return nil
	})
	m.EXPECT().EventPublished(gomock.Any(), "trip.completed", "ok").Times(1)

	require.NoError(t, p.TripCompleted(context.Background(), completedTrip()))

	require.Equal(t, []time.Duration{50 * time.Millisecond, 100 * time.Millisecond}, clock.Sleeps())
	require.Equal(t, sent[0].Value, sent[1].Value, "a repeat is the same event, not a new one")
	require.Equal(t, sent[0].Value, sent[2].Value)
	require.Equal(t, header(t, sent[0], "event_id"), header(t, sent[2], "event_id"))
}

func TestTripCompleted_DoesNotRetryAnErrorThatWillRepeat(t *testing.T) {
	p, b, m, clock := newPublisherWithClock(t)
	tooLarge := errors.New("message too large")
	b.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(tooLarge).Times(1)
	m.EXPECT().EventPublished(gomock.Any(), "trip.completed", "error")

	require.ErrorIs(t, p.TripCompleted(context.Background(), completedTrip()), tooLarge)
	require.Empty(t, clock.Sleeps())
}

func TestTripCompleted_SurvivesCancelledRequest(t *testing.T) {
	p, b, m := newPublisher(t)
	b.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ kafka.Message) error {
		require.NoError(t, ctx.Err(), "the client hung up, the event still goes out")
		_, hasDeadline := ctx.Deadline()
		require.True(t, hasDeadline, "but not forever")
		return nil
	})
	m.EXPECT().EventPublished(gomock.Any(), gomock.Any(), "ok")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	require.NoError(t, p.TripCompleted(ctx, completedTrip()))
}

func TestTripCompleted_TripWithoutFinishTime(t *testing.T) {
	p, _, m := newPublisher(t)
	m.EXPECT().EventPublished(gomock.Any(), "trip.completed", "error")
	trip := completedTrip()
	trip.FinishedAt = nil

	require.Error(t, p.TripCompleted(context.Background(), trip))
}

func header(t *testing.T, m kafka.Message, key string) string {
	t.Helper()

	v, ok := m.Header(key)
	require.True(t, ok, "header %s is missing", key)
	return v
}
