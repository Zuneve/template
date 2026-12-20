package kafka

import (
	"context"
	"errors"
	"io"
	"net"

	kafkago "github.com/segmentio/kafka-go"
)

// Retryable says whether a failed Publish is worth repeating. Worth repeating:
// the broker is unreachable or the connection broke (net errors, EOF), an
// attempt ran out of time, or the broker answered with a temporary error (no
// leader yet, not enough replicas, request timed out). Not repeated: errors
// that the same message would meet again, like a message above the size limit,
// an unknown topic with auto-creation off, or an authorization error. A broker
// does not ask for a pause, so there is no Retry-After here.
func Retryable(err error) bool {
	if err == nil {
		return false
	}
	// The caller left; the broker did nothing wrong.
	if errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}

	var writeErrs kafkago.WriteErrors
	if errors.As(err, &writeErrs) {
		for _, e := range writeErrs {
			if e == nil {
				continue
			}
			if Retryable(e) {
				return true
			}
		}
		return false
	}

	var kafkaErr kafkago.Error
	if errors.As(err, &kafkaErr) {
		return kafkaErr.Temporary()
	}

	var netErr net.Error
	return errors.As(err, &netErr)
}
