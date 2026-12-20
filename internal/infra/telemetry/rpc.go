package telemetry

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type RPCClientMetrics struct {
	duration metric.Float64Histogram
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

	return &RPCClientMetrics{duration: duration}, nil
}

func (m *RPCClientMetrics) ClientCall(ctx context.Context, method, statusCode string, durationSeconds float64) {
	m.duration.Record(ctx, durationSeconds, metric.WithAttributes(
		attribute.String("rpc.method", method),
		attribute.String("rpc.grpc.status_code", statusCode),
	))
}
