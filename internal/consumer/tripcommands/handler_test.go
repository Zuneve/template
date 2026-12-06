package tripcommands_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/Zuneve/template/internal/consumer/tripcommands"
	domain "github.com/Zuneve/template/internal/domain/trip"
	"github.com/Zuneve/template/internal/infra/kafka"
	createusecase "github.com/Zuneve/template/internal/usecase/trip/createfromcommand"
)

const (
	dlqTopic  = "trip.commands.v1.dlq"
	validBody = `{
		"command_id": "3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73",
		"user_id": "5cb72c04-7650-45c9-a79b-bcdba0631e0c",
		"driver_id": "8860b315-ec86-42eb-a17c-7c163d721ff5",
		"start_point": {"latitude": 59.9398, "longitude": 30.3146},
		"end_point": {"latitude": 59.9290, "longitude": 30.3626},
		"price": 1450,
		"issued_at": "2026-08-24T12:00:00Z"
	}`
)

type fixture struct {
	usecase *Mockusecase
	dlq     *Mockbroker
	metrics *MockcommandMetrics
	logs    *bytes.Buffer
	handler *tripcommands.Handler
}

func newFixture(t *testing.T) *fixture {
	t.Helper()

	ctrl := gomock.NewController(t)
	f := &fixture{
		usecase: NewMockusecase(ctrl),
		dlq:     NewMockbroker(ctrl),
		metrics: NewMockcommandMetrics(ctrl),
		logs:    &bytes.Buffer{},
	}
	f.handler = tripcommands.New(f.usecase, f.dlq, dlqTopic, f.metrics, slog.New(slog.NewJSONHandler(f.logs, nil)))
	return f
}

func message(body string) kafka.Message {
	return kafka.Message{
		Topic:     "trip.commands.v1",
		Partition: 2,
		Offset:    41,
		Key:       []byte("8860b315-ec86-42eb-a17c-7c163d721ff5"),
		Value:     []byte(body),
		Headers:   map[string]string{"content-type": "application/json"},
	}
}

func TestHandle_ValidCommandCreatesTrip(t *testing.T) {
	f := newFixture(t)
	f.usecase.EXPECT().Execute(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, in createusecase.Input) (createusecase.Output, error) {
			require.Equal(t, uuid.MustParse("3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73"), in.CommandID)
			require.Equal(t, uuid.MustParse("5cb72c04-7650-45c9-a79b-bcdba0631e0c"), in.UserID)
			require.Equal(t, uuid.MustParse("8860b315-ec86-42eb-a17c-7c163d721ff5"), in.DriverID)
			require.Equal(t, domain.Point{Latitude: 59.9398, Longitude: 30.3146}, in.StartPoint)
			require.Equal(t, domain.Point{Latitude: 59.9290, Longitude: 30.3626}, in.EndPoint)
			require.Equal(t, int64(1450), in.Price)
			return createusecase.Output{Trip: domain.Trip{ID: uuid.New()}}, nil
		})
	f.metrics.EXPECT().CommandConsumed(gomock.Any(), "ok")

	require.NoError(t, f.handler.Handle(context.Background(), message(validBody)))
}

func TestHandle_UnknownFieldsAreIgnored(t *testing.T) {
	f := newFixture(t)
	f.usecase.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(createusecase.Output{}, nil)
	f.metrics.EXPECT().CommandConsumed(gomock.Any(), "ok")
	body := `{"surprise": 1, ` + validBody[1:]

	require.NoError(t, f.handler.Handle(context.Background(), message(body)))
}

func TestHandle_RepeatedCommandIsDuplicateNotDLQ(t *testing.T) {
	f := newFixture(t)
	f.usecase.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(createusecase.Output{Duplicate: true}, nil)
	f.metrics.EXPECT().CommandConsumed(gomock.Any(), "duplicate")
	// no dlq.Publish: gomock fails on it

	require.NoError(t, f.handler.Handle(context.Background(), message(validBody)))
}

func TestHandle_BrokenMessagesGoToDLQWithoutTouchingTheUsecase(t *testing.T) {
	tests := map[string]string{
		"not json":             `{"command_id": `,
		"empty body":           ``,
		"json null":            `null`,
		"json array":           `[1,2]`,
		"missing command_id":   `{"user_id":"5cb72c04-7650-45c9-a79b-bcdba0631e0c"}`,
		"command_id not uuid":  `{"command_id":"abc"}`,
		"price is a string":    replaceInBody(`"price": 1450`, `"price": "1450"`),
		"price is fractional":  replaceInBody(`"price": 1450`, `"price": 14.5`),
		"price missing":        replaceInBody(`"price": 1450,`, ``),
		"start_point missing":  replaceInBody(`"start_point": {"latitude": 59.9398, "longitude": 30.3146},`, ``),
		"longitude missing":    replaceInBody(`, "longitude": 30.3146`, ``),
		"issued_at is garbage": replaceInBody(`"2026-08-24T12:00:00Z"`, `"yesterday"`),
		"user_id wrong type":   replaceInBody(`"user_id": "5cb72c04-7650-45c9-a79b-bcdba0631e0c"`, `"user_id": 7`),
	}
	for name, body := range tests {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			var sent kafka.Message
			f.dlq.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, m kafka.Message) error {
				sent = m
				return nil
			})
			f.metrics.EXPECT().CommandConsumed(gomock.Any(), "dlq")

			err := f.handler.Handle(context.Background(), message(body))

			require.NoError(t, err, "a message in the DLQ is settled: the offset may move on")
			require.Equal(t, "invalid_message", sent.Headers["dlq.reason"])
			require.Equal(t, body, string(sent.Value), "the message goes as it came")
		})
	}
}

func TestHandle_DLQMessageCarriesAllHeaders(t *testing.T) {
	f := newFixture(t)
	f.usecase.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(createusecase.Output{}, domain.ErrDriverBusy)
	var sent kafka.Message
	f.dlq.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, m kafka.Message) error {
		sent = m
		return nil
	})
	f.metrics.EXPECT().CommandConsumed(gomock.Any(), "dlq")
	in := message(validBody)

	require.NoError(t, f.handler.Handle(context.Background(), in))

	require.Equal(t, dlqTopic, sent.Topic)
	require.Equal(t, in.Key, sent.Key, "the key stays")
	require.Equal(t, in.Value, sent.Value, "the body stays")
	require.Equal(t, "application/json", sent.Headers["content-type"], "the original headers stay")
	require.Equal(t, "driver_busy", sent.Headers["dlq.reason"])
	require.Equal(t, domain.ErrDriverBusy.Error(), sent.Headers["dlq.error"])
	require.Equal(t, "trip.commands.v1", sent.Headers["dlq.original_topic"])
	require.Equal(t, "2", sent.Headers["dlq.original_partition"])
	require.Equal(t, "41", sent.Headers["dlq.original_offset"])
	require.Regexp(t, `^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$`, sent.Headers["dlq.occurred_at"])

	require.Contains(t, f.logs.String(), `"level":"ERROR"`, "a DLQ send is logged as an error")
	require.Contains(t, f.logs.String(), "sent to DLQ")
}

func TestHandle_ReasonByError(t *testing.T) {
	tests := []struct {
		name   string
		err    error
		reason string
	}{
		{"validation", &domain.ValidationError{Field: "price", Reason: "must be >= 0"}, "validation"},
		{"driver busy", domain.ErrDriverBusy, "driver_busy"},
		{"wrapped driver busy", errors.Join(errors.New("tx"), domain.ErrDriverBusy), "driver_busy"},
		{"anything else", errors.New("connection refused"), "internal"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			f.usecase.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(createusecase.Output{}, tt.err)
			f.dlq.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, m kafka.Message) error {
				require.Equal(t, tt.reason, m.Headers["dlq.reason"])
				return nil
			})
			f.metrics.EXPECT().CommandConsumed(gomock.Any(), "dlq")

			require.NoError(t, f.handler.Handle(context.Background(), message(validBody)))
		})
	}
}

func TestHandle_DLQFailureKeepsTheOffset(t *testing.T) {
	f := newFixture(t)
	errDown := errors.New("broker down")
	f.dlq.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(errDown)
	// the message is not counted as dlq: it is not there

	err := f.handler.Handle(context.Background(), message(`not json`))

	require.ErrorIs(t, err, errDown, "the consumer must not commit")
	require.Contains(t, f.logs.String(), `"level":"ERROR"`)
}

// replaceInBody breaks one piece of the valid command.
func replaceInBody(old, new string) string {
	out := bytes.Replace([]byte(validBody), []byte(old), []byte(new), 1)
	if bytes.Equal(out, []byte(validBody)) {
		panic("test body does not contain " + old)
	}
	return string(out)
}
