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
		Headers: []kafka.Header{
			kafka.NewHeader("content-type", "application/json"),
			kafka.NewHeader("source", "console"),
			kafka.NewHeader("source", "retry"), // the same key twice
		},
	}
}

func TestProcess_ValidCommandCreatesTrip(t *testing.T) {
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

	require.NoError(t, f.handler.Process(context.Background(), message(validBody)))
}

func TestProcess_UnknownFieldsAreIgnored(t *testing.T) {
	f := newFixture(t)
	f.usecase.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(createusecase.Output{}, nil)
	f.metrics.EXPECT().CommandConsumed(gomock.Any(), "ok")
	body := `{"surprise": 1, ` + validBody[1:]

	require.NoError(t, f.handler.Process(context.Background(), message(body)))
}

func TestProcess_RepeatedCommandIsDuplicateNotDLQ(t *testing.T) {
	f := newFixture(t)
	f.usecase.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(createusecase.Output{Duplicate: true}, nil)
	f.metrics.EXPECT().CommandConsumed(gomock.Any(), "duplicate")
	// no dlq.Publish: gomock fails on it

	require.NoError(t, f.handler.Process(context.Background(), message(validBody)))
}

// settle does what the consumer does with a message: Process, and DeadLetter
// if Process failed.
func settle(f *fixture, msg kafka.Message) (processErr, deadLetterErr error) {
	processErr = f.handler.Process(context.Background(), msg)
	if processErr != nil {
		deadLetterErr = f.handler.DeadLetter(context.Background(), msg, processErr)
	}
	return processErr, deadLetterErr
}

func TestBrokenMessagesGoToDLQWithoutTouchingTheUsecase(t *testing.T) {
	tests := map[string]string{
		"not json":            `{"command_id": `,
		"empty body":          ``,
		"json null":           `null`,
		"json array":          `[1,2]`,
		"missing command_id":  `{"user_id":"5cb72c04-7650-45c9-a79b-bcdba0631e0c"}`,
		"command_id not uuid": `{"command_id":"abc"}`,
		"price is a string":   replaceInBody(`"price": 1450`, `"price": "1450"`),
		"price is fractional": replaceInBody(`"price": 1450`, `"price": 14.5`),
		"price missing":       replaceInBody(`"price": 1450,`, ``),
		"start_point missing": replaceInBody(`"start_point": {"latitude": 59.9398, "longitude": 30.3146},`, ``),
		"longitude missing":   replaceInBody(`, "longitude": 30.3146`, ``),
		"issued_at missing": replaceInBody(`,
		"issued_at": "2026-08-24T12:00:00Z"`, ``),
		"issued_at is null":    replaceInBody(`"2026-08-24T12:00:00Z"`, `null`),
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

			processErr, deadLetterErr := settle(f, message(body))

			require.Error(t, processErr, "a message that is not a command is not processed")
			require.NoError(t, deadLetterErr, "a message in the DLQ is settled: the offset may move on")
			require.Equal(t, "invalid_message", header(t, sent, "dlq.reason"))
			require.Equal(t, body, string(sent.Value), "the message goes as it came")
		})
	}
}

func TestCommandWithoutIssuedAtIsNotProcessed(t *testing.T) {
	f := newFixture(t)
	// no usecase.Execute: gomock fails on it, no trip may be created
	body := replaceInBody(`,
		"issued_at": "2026-08-24T12:00:00Z"`, ``)

	err := f.handler.Process(context.Background(), message(body))

	require.ErrorContains(t, err, "issued_at is required")
}

func TestDeadLetter_MessageCarriesAllHeadersAndKeepsTheOriginals(t *testing.T) {
	f := newFixture(t)
	f.usecase.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(createusecase.Output{}, domain.ErrDriverBusy)
	var sent kafka.Message
	f.dlq.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, m kafka.Message) error {
		sent = m
		return nil
	})
	f.metrics.EXPECT().CommandConsumed(gomock.Any(), "dlq")
	in := message(validBody)

	_, deadLetterErr := settle(f, in)

	require.NoError(t, deadLetterErr)
	require.Equal(t, dlqTopic, sent.Topic)
	require.Equal(t, in.Key, sent.Key, "the key stays")
	require.Equal(t, in.Value, sent.Value, "the body stays")
	require.Equal(t, "driver_busy", header(t, sent, "dlq.reason"))
	require.Equal(t, domain.ErrDriverBusy.Error(), header(t, sent, "dlq.error"))
	require.Equal(t, "trip.commands.v1", header(t, sent, "dlq.original_topic"))
	require.Equal(t, "2", header(t, sent, "dlq.original_partition"))
	require.Equal(t, "41", header(t, sent, "dlq.original_offset"))
	require.Regexp(t, `^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$`, header(t, sent, "dlq.occurred_at"))

	// The original headers are all there, in their order, duplicates included:
	// the original message can be restored from the DLQ.
	require.Equal(t, in.Headers, sent.Headers[:len(in.Headers)])
	var sources []string
	for _, h := range sent.Headers {
		if h.Key == "source" {
			sources = append(sources, string(h.Value))
		}
	}
	require.Equal(t, []string{"console", "retry"}, sources, "a repeated header key is not collapsed")

	require.Contains(t, f.logs.String(), `"level":"ERROR"`, "a DLQ send is logged as an error")
	require.Contains(t, f.logs.String(), "sent to DLQ")
}

func TestDeadLetter_ReasonByError(t *testing.T) {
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
				require.Equal(t, tt.reason, header(t, m, "dlq.reason"))
				return nil
			})
			f.metrics.EXPECT().CommandConsumed(gomock.Any(), "dlq")

			_, deadLetterErr := settle(f, message(validBody))

			require.NoError(t, deadLetterErr)
		})
	}
}

func TestDeadLetter_FailureIsReturnedAndNotCounted(t *testing.T) {
	f := newFixture(t)
	errDown := errors.New("broker down")
	f.dlq.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(errDown)
	// not counted as dlq: the message is not there yet

	err := f.handler.DeadLetter(context.Background(), message(`not json`), errors.New("cause"))

	require.ErrorIs(t, err, errDown, "the consumer must try again and must not commit")
}

func TestDeadLetter_DoesNotRunTheCommandAgain(t *testing.T) {
	f := newFixture(t)
	// One Process: the usecase is called once and fails. Then the DLQ fails
	// twice before it takes the message. The usecase must not be called again.
	f.usecase.EXPECT().Execute(gomock.Any(), gomock.Any()).Times(1).Return(createusecase.Output{}, domain.ErrDriverBusy)
	f.dlq.EXPECT().Publish(gomock.Any(), gomock.Any()).Times(2).Return(errors.New("broker down"))
	f.dlq.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(nil)
	f.metrics.EXPECT().CommandConsumed(gomock.Any(), "dlq")
	msg := message(validBody)

	processErr := f.handler.Process(context.Background(), msg)
	require.Error(t, processErr)
	for range 2 {
		require.Error(t, f.handler.DeadLetter(context.Background(), msg, processErr))
	}
	require.NoError(t, f.handler.DeadLetter(context.Background(), msg, processErr))
}

func header(t *testing.T, m kafka.Message, key string) string {
	t.Helper()

	v, ok := m.Header(key)
	require.True(t, ok, "header %s is missing", key)
	return v
}

// replaceInBody breaks one piece of the valid command.
func replaceInBody(old, new string) string {
	out := bytes.Replace([]byte(validBody), []byte(old), []byte(new), 1)
	if bytes.Equal(out, []byte(validBody)) {
		panic("test body does not contain " + old)
	}
	return string(out)
}
