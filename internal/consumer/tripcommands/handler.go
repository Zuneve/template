// Package tripcommands handles the messages of trip.commands.v1: Process turns
// a CreateTripCommand into a trip, DeadLetter sends what could not be handled
// to the dead letter topic.
package tripcommands

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"time"

	domain "github.com/Zuneve/template/internal/domain/trip"
	"github.com/Zuneve/template/internal/infra/kafka"
)

// Results of handling, the values of tripgo.commands.consumed{result}.
const (
	resultOK        = "ok"
	resultDuplicate = "duplicate"
	resultDLQ       = "dlq"
)

// Why a message went to the DLQ, the value of the dlq.reason header.
const (
	reasonInvalidMessage = "invalid_message"
	reasonValidation     = "validation"
	reasonDriverBusy     = "driver_busy"
	reasonInternal       = "internal"
)

type Handler struct {
	usecase  usecase
	dlq      broker
	dlqTopic string
	metrics  commandMetrics
	logger   *slog.Logger
	now      func() time.Time
}

func New(usecase usecase, dlq broker, dlqTopic string, metrics commandMetrics, logger *slog.Logger) *Handler {
	return &Handler{
		usecase:  usecase,
		dlq:      dlq,
		dlqTopic: dlqTopic,
		metrics:  metrics,
		logger:   logger,
		now:      time.Now,
	}
}

// invalidMessageError is a message that is not a command at all: not JSON, a
// required field missing, an identifier that is not a UUID.
type invalidMessageError struct{ err error }

func (e *invalidMessageError) Error() string { return e.err.Error() }
func (e *invalidMessageError) Unwrap() error { return e.err }

// Process handles one command, once. nil means the command is settled: a trip
// was created, or it was a repeat. An error means it could not be handled; the
// consumer then passes the message to DeadLetter. Process is never repeated
// for a message because of a failure: there are no retries, a command that
// fails for any reason goes to the DLQ. See the README, "Simplifications".
func (h *Handler) Process(ctx context.Context, msg kafka.Message) error {
	in, err := decode(msg.Value)
	if err != nil {
		return &invalidMessageError{err: err}
	}

	out, err := h.usecase.Execute(ctx, in)
	if err != nil {
		return err
	}

	if out.Duplicate {
		h.metrics.CommandConsumed(ctx, resultDuplicate)
		h.logger.InfoContext(ctx, "command is a repeat, skipped",
			slog.String("command_id", in.CommandID.String()),
		)
		return nil
	}
	h.metrics.CommandConsumed(ctx, resultOK)
	return nil
}

// DeadLetter sends the message to the DLQ as it came: the same key, value and
// headers (with their duplicates and order), plus the dlq.* headers that tell
// where it came from and why it is there. Only after the DLQ has accepted it
// is the message counted. An error means the DLQ did not accept it, and the
// consumer asks again: the message must not be lost.
func (h *Handler) DeadLetter(ctx context.Context, msg kafka.Message, cause error) error {
	reason := reasonOf(cause)

	headers := make([]kafka.Header, 0, len(msg.Headers)+6)
	headers = append(headers, msg.Headers...)
	headers = append(headers,
		kafka.NewHeader("dlq.reason", reason),
		kafka.NewHeader("dlq.error", cause.Error()),
		kafka.NewHeader("dlq.original_topic", msg.Topic),
		kafka.NewHeader("dlq.original_partition", strconv.Itoa(msg.Partition)),
		kafka.NewHeader("dlq.original_offset", strconv.FormatInt(msg.Offset, 10)),
		kafka.NewHeader("dlq.occurred_at", h.now().UTC().Format(time.RFC3339)),
	)

	err := h.dlq.Publish(ctx, kafka.Message{
		Topic:   h.dlqTopic,
		Key:     msg.Key,
		Value:   msg.Value,
		Headers: headers,
	})
	if err != nil {
		return err
	}

	h.metrics.CommandConsumed(ctx, resultDLQ)
	h.logger.ErrorContext(ctx, "message sent to DLQ",
		slog.String("reason", reason),
		slog.String("dlq_topic", h.dlqTopic),
		slog.String("topic", msg.Topic),
		slog.Int("partition", msg.Partition),
		slog.Int64("offset", msg.Offset),
		slog.Any("cause", cause),
	)
	return nil
}

func reasonOf(err error) string {
	var (
		invalid       *invalidMessageError
		validationErr *domain.ValidationError
	)
	switch {
	case errors.As(err, &invalid):
		return reasonInvalidMessage
	case errors.As(err, &validationErr):
		return reasonValidation
	case errors.Is(err, domain.ErrDriverBusy):
		return reasonDriverBusy
	default:
		return reasonInternal
	}
}
