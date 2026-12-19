//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package pushgrpc

import (
	"context"
	"time"
)

type rpcMetrics interface {
	RPCClientFinished(ctx context.Context, method string, code int, duration time.Duration)
}
