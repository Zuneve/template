//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package kafka

import (
	"context"
	"time"
)

type publishMetrics interface {
	MessagingPublishFinished(ctx context.Context, topic string, duration time.Duration)
}
