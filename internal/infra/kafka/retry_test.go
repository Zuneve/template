package kafka_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"

	kafkago "github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"

	"github.com/Zuneve/template/internal/infra/kafka"
)

func TestRetryable(t *testing.T) {
	refused := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"broker unreachable", fmt.Errorf("publish to t: %w", refused), true},
		{"attempt timed out", fmt.Errorf("publish: %w", context.DeadlineExceeded), true},
		{"connection broke", io.ErrUnexpectedEOF, true},
		{"no leader yet", kafkago.LeaderNotAvailable, true},
		{"not enough replicas", kafkago.NotEnoughReplicas, true},
		{"message too large", kafkago.MessageSizeTooLarge, false},
		{"not authorized", kafkago.TopicAuthorizationFailed, false},
		{"caller left", context.Canceled, false},
		{"write errors with a temporary one", kafkago.WriteErrors{nil, kafkago.LeaderNotAvailable}, true},
		{"write errors all permanent", kafkago.WriteErrors{kafkago.MessageSizeTooLarge}, false},
		{"our own error", errors.New("publish: topic is required"), false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, kafka.Retryable(tc.err))
		})
	}
}
