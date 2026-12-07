package interceptor

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

const (
	bucket5ms    = 0.005
	bucket10ms   = 0.01
	bucket25ms   = 0.025
	bucket50ms   = 0.05
	bucket75ms   = 0.075
	bucket100ms  = 0.1
	bucket250ms  = 0.25
	bucket500ms  = 0.5
	bucket750ms  = 0.75
	bucket1s     = 1
	bucket2500ms = 2.5
	bucket5s     = 5
	bucket7500ms = 7.5
	bucket10s    = 10
)

type Metrics struct {
	duration metric.Float64Histogram
}

func NewMetrics(meter metric.Meter) (*Metrics, error) {
	duration, err := meter.Float64Histogram(
		"rpc.server.duration",
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(
			bucket5ms, bucket10ms, bucket25ms, bucket50ms, bucket75ms, bucket100ms,
			bucket250ms, bucket500ms, bucket750ms, bucket1s, bucket2500ms, bucket5s, bucket7500ms, bucket10s,
		),
	)
	if err != nil {
		return nil, fmt.Errorf("rpc server duration metric: %w", err)
	}

	return &Metrics{duration: duration}, nil
}

func (m *Metrics) Unary() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		started := time.Now()
		resp, err := handler(ctx, req)
		m.record(ctx, info.FullMethod, started, err)
		return resp, err
	}
}

func (m *Metrics) Stream() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		started := time.Now()
		err := handler(srv, ss)
		m.record(ss.Context(), info.FullMethod, started, err)
		return err
	}
}

func (m *Metrics) record(ctx context.Context, method string, started time.Time, err error) {
	m.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(
		attribute.String("rpc.method", method),
		attribute.String("rpc.grpc.status_code", status.Code(err).String()),
	))
}
