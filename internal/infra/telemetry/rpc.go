package telemetry

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type RPCClientMetrics struct {
	duration    metric.Float64Histogram
	decisions   metric.Int64Counter
	transitions metric.Int64Counter
}

func NewRPCClientMetrics(meter metric.Meter) (*RPCClientMetrics, error) {
	duration, err := meter.Float64Histogram(
		"rpc.client.duration",
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(
			bucket5ms, bucket10ms, bucket25ms, bucket50ms, bucket75ms, bucket100ms,
			bucket250ms, bucket500ms, bucket750ms, bucket1s, bucket2500ms, bucket5s, bucket7500ms, bucket10s,
		),
	)
	if err != nil {
		return nil, fmt.Errorf("rpc client duration metric: %w", err)
	}

	decisions, err := meter.Int64Counter("tripgo.ratelimit.decisions")
	if err != nil {
		return nil, fmt.Errorf("rate limit decisions metric: %w", err)
	}
	transitions, err := meter.Int64Counter("tripgo.circuit_breaker.transitions")
	if err != nil {
		return nil, fmt.Errorf("circuit breaker transitions metric: %w", err)
	}
	return &RPCClientMetrics{duration: duration, decisions: decisions, transitions: transitions}, nil
}

func (m *RPCClientMetrics) ClientCall(ctx context.Context, method, statusCode string, durationSeconds float64) {
	m.duration.Record(ctx, durationSeconds, metric.WithAttributes(
		attribute.String("rpc.method", method),
		attribute.String("rpc.grpc.status_code", statusCode),
	))
}

func (m *RPCClientMetrics) RateLimit(ctx context.Context, result string) {
	m.decisions.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", "push"), attribute.String("result", result)))
}

func (m *RPCClientMetrics) Transition(ctx context.Context, from, to string) {
	m.transitions.Add(ctx, 1, metric.WithAttributes(attribute.String("from", from), attribute.String("to", to)))
}
