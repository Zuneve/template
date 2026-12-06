//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package tripcommands

import (
	"context"

	"github.com/Zuneve/template/internal/infra/kafka"
	createusecase "github.com/Zuneve/template/internal/usecase/trip/createfromcommand"
)

type (
	usecase interface {
		Execute(ctx context.Context, in createusecase.Input) (createusecase.Output, error)
	}

	broker interface {
		Publish(ctx context.Context, msg kafka.Message) error
	}

	commandMetrics interface {
		CommandConsumed(ctx context.Context, result string)
	}
)
