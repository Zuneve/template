//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package tripevents

import (
	"context"

	"github.com/Zuneve/template/internal/infra/kafka"
)

type (
	broker interface {
		Publish(ctx context.Context, msg kafka.Message) error
	}

	retrier interface {
		Do(ctx context.Context, fn func(ctx context.Context) error) error
	}

	eventMetrics interface {
		EventPublished(ctx context.Context, eventType, result string)
	}
)
