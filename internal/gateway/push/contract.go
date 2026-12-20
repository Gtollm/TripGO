//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=push_test
package push

import "context"

type metrics interface {
	ClientCall(ctx context.Context, method, statusCode string, durationSeconds float64)
}
