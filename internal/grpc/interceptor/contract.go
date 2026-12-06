//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package interceptor

import (
	"context"
	"time"
)

type rpcMetrics interface {
	RPCServerFinished(ctx context.Context, method string, code int, duration time.Duration)
}
