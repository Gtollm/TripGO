package telemetry

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type KafkaMetrics struct {
	publishDuration  metric.Float64Histogram
	eventsPublished  metric.Int64Counter
	commandsConsumed metric.Int64Counter
	registration     *registrationCloser
	stop             context.CancelFunc
	lagFn            atomic.Pointer[func(context.Context) (int64, error)]
}

func NewKafkaMetrics(ctx context.Context, meter metric.Meter, logger *slog.Logger) (*KafkaMetrics, error) {
	publishDuration, err := meter.Float64Histogram(
		"messaging.publish.duration",
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(
			bucket5ms, bucket10ms, bucket25ms, bucket50ms, bucket75ms, bucket100ms,
			bucket250ms, bucket500ms, bucket750ms, bucket1s, bucket2500ms, bucket5s, bucket7500ms, bucket10s,
		),
	)
	if err != nil {
		return nil, fmt.Errorf("messaging publish duration metric: %w", err)
	}

	eventsPublished, err := meter.Int64Counter("tripgo.events.published", metric.WithUnit("{event}"))
	if err != nil {
		return nil, fmt.Errorf("events published metric: %w", err)
	}

	commandsConsumed, err := meter.Int64Counter("tripgo.commands.consumed", metric.WithUnit("{command}"))
	if err != nil {
		return nil, fmt.Errorf("commands consumed metric: %w", err)
	}

	consumerLag, err := meter.Int64ObservableGauge("tripgo.consumer.lag", metric.WithUnit("{message}"))
	if err != nil {
		return nil, fmt.Errorf("consumer lag metric: %w", err)
	}

	stopCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
	m := &KafkaMetrics{
		publishDuration:  publishDuration,
		eventsPublished:  eventsPublished,
		commandsConsumed: commandsConsumed,
		stop:             stop,
	}

	registration, err := meter.RegisterCallback(func(cbCtx context.Context, observer metric.Observer) error {
		if stopCtx.Err() != nil {
			return nil
		}

		fn := m.lagFn.Load()
		if fn == nil {
			return nil
		}

		observeCtx, cancel := context.WithCancel(cbCtx)
		defer cancel()
		stopObserve := context.AfterFunc(stopCtx, cancel)
		defer stopObserve()

		lag, err := (*fn)(observeCtx)
		if err != nil {
			if stopCtx.Err() != nil {
				return nil
			}

			logger.WarnContext(cbCtx, "observe consumer lag failed", "error", err)
			return nil
		}

		observer.ObserveInt64(consumerLag, lag)
		return nil
	}, consumerLag)
	if err != nil {
		stop()
		return nil, fmt.Errorf("register consumer lag: %w", err)
	}

	m.registration = newRegistrationCloser(registration)
	return m, nil
}

func (m *KafkaMetrics) ObserveLag(fn func(context.Context) (int64, error)) {
	m.lagFn.Store(&fn)
}

func (m *KafkaMetrics) PublishCompleted(ctx context.Context, topic, eventType, result string, durationSeconds float64) {
	m.publishDuration.Record(ctx, durationSeconds, metric.WithAttributes(
		attribute.String("messaging.destination.name", topic),
	))
	if eventType != "" {
		m.eventsPublished.Add(ctx, 1, metric.WithAttributes(
			attribute.String("event_type", eventType),
			attribute.String("result", result),
		))
	}
}

func (m *KafkaMetrics) CommandConsumed(ctx context.Context, result string) {
	m.commandsConsumed.Add(ctx, 1, metric.WithAttributes(
		attribute.String("result", result),
	))
}

func (m *KafkaMetrics) Close(ctx context.Context) error {
	m.stop()
	return m.registration.Close(ctx)
}
