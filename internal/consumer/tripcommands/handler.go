// Package tripcommands handles the messages of trip.commands.v1: it turns a
// CreateTripCommand into a trip, and sends what it cannot handle to the dead
// letter topic.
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

// Handle deals with one message and returns nil whenever the message is
// settled: a trip was created, the command was a repeat, or the message went
// to the DLQ. The consumer commits the offset after nil. An error is returned
// only when the message could not be put into the DLQ either: then the offset
// must stay, or the message would be lost.
//
// There are no retries: a command that fails for any reason, a flickering
// database included, goes to the DLQ at once. See the README, "Simplifications".
func (h *Handler) Handle(ctx context.Context, msg kafka.Message) error {
	in, err := decode(msg.Value)
	if err != nil {
		return h.deadLetter(ctx, msg, reasonInvalidMessage, err)
	}

	out, err := h.usecase.Execute(ctx, in)
	if err != nil {
		return h.deadLetter(ctx, msg, reasonOf(err), err)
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

// deadLetter sends the message to the DLQ as it came, with the headers that
// tell where it came from and why it is there, and only then counts it.
func (h *Handler) deadLetter(ctx context.Context, msg kafka.Message, reason string, cause error) error {
	headers := make(map[string]string, len(msg.Headers)+6)
	for k, v := range msg.Headers {
		headers[k] = v
	}
	headers["dlq.reason"] = reason
	headers["dlq.error"] = cause.Error()
	headers["dlq.original_topic"] = msg.Topic
	headers["dlq.original_partition"] = strconv.Itoa(msg.Partition)
	headers["dlq.original_offset"] = strconv.FormatInt(msg.Offset, 10)
	headers["dlq.occurred_at"] = h.now().UTC().Format(time.RFC3339)

	err := h.dlq.Publish(ctx, kafka.Message{
		Topic:   h.dlqTopic,
		Key:     msg.Key,
		Value:   msg.Value,
		Headers: headers,
	})
	if err != nil {
		h.logger.ErrorContext(ctx, "send to DLQ failed, message stays uncommitted",
			slog.String("reason", reason),
			slog.String("topic", msg.Topic),
			slog.Int("partition", msg.Partition),
			slog.Int64("offset", msg.Offset),
			slog.Any("error", err),
		)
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
	var validationErr *domain.ValidationError
	switch {
	case errors.As(err, &validationErr):
		return reasonValidation
	case errors.Is(err, domain.ErrDriverBusy):
		return reasonDriverBusy
	default:
		return reasonInternal
	}
}
