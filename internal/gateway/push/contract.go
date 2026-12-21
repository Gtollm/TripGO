//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=push
package push

import "context"

type metrics interface {
	ClientCall(ctx context.Context, method, statusCode string, durationSeconds float64)
	RateLimit(ctx context.Context, result string)
	Transition(ctx context.Context, from, to string)
}
