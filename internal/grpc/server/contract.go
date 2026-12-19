//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package server

import (
	"context"
	"time"

	tripv1 "github.com/Zuneve/template/internal/generated/trip/v1"
)

type (
	createTripHandler interface {
		Handle(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error)
	}

	getTripHandler interface {
		Handle(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error)
	}

	finishTripHandler interface {
		Handle(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error)
	}

	addPositionHandler interface {
		Handle(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error)
	}

	listPositionsHandler interface {
		Handle(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error)
	}

	rpcMetrics interface {
		RPCServerFinished(ctx context.Context, method string, code int, duration time.Duration)
	}
)
