package kafka_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.uber.org/goleak"

	"github.com/Gtollm/TripGO/internal/config"
	"github.com/Gtollm/TripGO/internal/infra/kafka"
	"github.com/Gtollm/TripGO/internal/infra/retry"
	"github.com/Gtollm/TripGO/internal/infra/telemetry"
	"github.com/Gtollm/TripGO/internal/model"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func newTestProducer(t *testing.T, now time.Time, produceFn func(context.Context, *kgo.Record) error) (*kafka.Producer, *sdkmetric.ManualReader, *sdktrace.TracerProvider) {
	t.Helper()

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, mp.Shutdown(context.Background())) })

	tp := sdktrace.NewTracerProvider()
	t.Cleanup(func() { require.NoError(t, tp.Shutdown(context.Background())) })

	metrics, err := telemetry.NewKafkaMetrics(t.Context(), mp.Meter("test"), slog.New(slog.NewJSONHandler(io.Discard, nil)))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, metrics.Close(context.Background())) })

	cfg := config.KafkaConfig{
		EventsTopic:      "trip.events.v1",
		CommandsDLQTopic: "trip.commands.v1.dlq",
		OperationTimeout: time.Second,
	}
	policy, err := retry.New(config.RetryConfig{MaxAttempts: 3, Initial: time.Millisecond, Max: time.Second, Multiplier: 2}, mp.Meter("test"), slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	return kafka.NewProducerWithFunc(nil, produceFn, cfg, policy, metrics, tp, propagation.TraceContext{}, func() time.Time { return now }), reader, tp
}

func publishedCount(t *testing.T, reader *sdkmetric.ManualReader, result string) int64 {
	t.Helper()

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))
	var total int64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if sum, ok := m.Data.(metricdata.Sum[int64]); ok && m.Name == "tripgo.events.published" {
				for _, dp := range sum.DataPoints {
					if val, has := dp.Attributes.Value(attribute.Key("result")); has && val.AsString() == result {
						total += dp.Value
					}
				}
			}
		}
	}
	return total
}

func TestProducerPublishTripCompletedAndDLQ(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 9, 1, 12, 18, 0, 0, time.UTC)
	started := now.Add(-18 * time.Minute)
	finished := model.Trip{
		ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(),
		Price: 1450, StartedAt: started, FinishedAt: &now,
	}

	var sent []*kgo.Record
	producer, reader, tp := newTestProducer(t, now, func(_ context.Context, rec *kgo.Record) error {
		sent = append(sent, rec)
		return nil
	})

	ctx, rootSpan := tp.Tracer("test").Start(t.Context(), "http.finish")
	require.NoError(t, producer.PublishTripCompleted(ctx, finished))
	rootSpan.End()

	require.Len(t, sent, 1)
	rec := sent[0]
	require.Equal(t, "trip.events.v1", rec.Topic)
	require.Equal(t, finished.ID.String(), string(rec.Key))

	headers := map[string]string{}
	for _, h := range rec.Headers {
		headers[h.Key] = string(h.Value)
	}
	require.Equal(t, "trip.completed", headers["event_type"])
	require.Equal(t, "application/json", headers["content-type"])
	require.NotEmpty(t, headers["event_id"])
	require.NotEmpty(t, headers["traceparent"])

	var body struct {
		EventID    string    `json:"event_id"`
		EventType  string    `json:"event_type"`
		TripID     string    `json:"trip_id"`
		UserID     string    `json:"user_id"`
		DriverID   string    `json:"driver_id"`
		Price      int64     `json:"price"`
		StartedAt  time.Time `json:"started_at"`
		FinishedAt time.Time `json:"finished_at"`
		OccurredAt time.Time `json:"occurred_at"`
	}
	require.NoError(t, json.Unmarshal(rec.Value, &body))
	require.Equal(t, headers["event_id"], body.EventID)
	require.Equal(t, "trip.completed", body.EventType)
	require.Equal(t, finished.ID.String(), body.TripID)
	require.Equal(t, finished.UserID.String(), body.UserID)
	require.Equal(t, finished.DriverID.String(), body.DriverID)
	require.EqualValues(t, 1450, body.Price)
	require.True(t, started.Equal(body.StartedAt))
	require.True(t, now.Equal(body.FinishedAt))
	require.True(t, now.Equal(body.OccurredAt))

	orig := model.BrokerMessage{
		Topic: "trip.commands.v1", Partition: 2, Offset: 17,
		Key: []byte("driver-1"), Value: []byte("{broken"),
	}
	require.NoError(t, producer.PublishDLQ(t.Context(), orig, "invalid_json", errors.New("invalid json")))
	require.Len(t, sent, 2)

	dlqRec := sent[1]
	require.Equal(t, "trip.commands.v1.dlq", dlqRec.Topic)
	require.Equal(t, orig.Key, dlqRec.Key)
	require.Equal(t, orig.Value, dlqRec.Value)

	dlqHeaders := map[string]string{}
	for _, h := range dlqRec.Headers {
		dlqHeaders[h.Key] = string(h.Value)
	}
	require.Equal(t, "invalid_json", dlqHeaders["dlq.reason"])
	require.Equal(t, "invalid json", dlqHeaders["dlq.error"])
	require.Equal(t, "trip.commands.v1", dlqHeaders["dlq.original_topic"])
	require.Equal(t, "2", dlqHeaders["dlq.original_partition"])
	require.Equal(t, "17", dlqHeaders["dlq.original_offset"])
	require.Equal(t, now.Format(time.RFC3339), dlqHeaders["dlq.occurred_at"])
	require.EqualValues(t, 1, publishedCount(t, reader, "ok"))
}

func TestProducerPublishErrorMetric(t *testing.T) {
	t.Parallel()

	producer, reader, _ := newTestProducer(t, time.Now(), func(context.Context, *kgo.Record) error {
		return errors.New("broker down")
	})

	require.Error(t, producer.PublishTripCompleted(t.Context(), model.Trip{ID: uuid.New()}))
	require.EqualValues(t, 1, publishedCount(t, reader, "error"))
}

func TestProducerRetries(t *testing.T) {
	t.Parallel()

	t.Run("temporary error retries the same event", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			var sent []*kgo.Record
			producer, reader, _ := newTestProducer(t, time.Now(), func(_ context.Context, rec *kgo.Record) error {
				sent = append(sent, rec)
				if len(sent) == 1 {
					return kerr.RequestTimedOut
				}
				if len(sent) == 2 {
					return io.ErrUnexpectedEOF
				}
				return nil
			})

			require.NoError(t, producer.PublishTripCompleted(t.Context(), model.Trip{ID: uuid.New()}))
			require.Len(t, sent, 3)
			require.Equal(t, sent[0].Value, sent[1].Value)
			require.Equal(t, sent[0].Value, sent[2].Value)
			require.EqualValues(t, 1, publishedCount(t, reader, "ok"))
		})
	})

	t.Run("permanent DLQ error stops retries", func(t *testing.T) {
		t.Parallel()

		calls := 0
		producer, _, _ := newTestProducer(t, time.Now(), func(context.Context, *kgo.Record) error {
			calls++
			return kerr.MessageTooLarge
		})

		require.ErrorIs(t, producer.PublishDLQ(t.Context(), model.BrokerMessage{}, "invalid_json", nil), kerr.MessageTooLarge)
		require.Equal(t, 1, calls)
	})
}

func TestProducerReturnsWithinBudgetWhenBrokerUnavailable(t *testing.T) {
	t.Parallel()

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, mp.Shutdown(context.Background())) })

	tp := sdktrace.NewTracerProvider()
	t.Cleanup(func() { require.NoError(t, tp.Shutdown(context.Background())) })

	metrics, err := telemetry.NewKafkaMetrics(t.Context(), mp.Meter("test"), slog.New(slog.NewJSONHandler(io.Discard, nil)))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, metrics.Close(context.Background())) })

	cfg := config.KafkaConfig{
		Brokers:          []string{"127.0.0.1:1"},
		EventsTopic:      "trip.events.v1",
		CommandsDLQTopic: "trip.commands.v1.dlq",
		OperationTimeout: 150 * time.Millisecond,
	}

	producer, err := kafka.NewProducer(cfg, retry.Policy{}, metrics, tp, propagation.TraceContext{}, time.Now)
	require.NoError(t, err)
	t.Cleanup(producer.Close)

	started := time.Now()
	err = producer.PublishTripCompleted(t.Context(), model.Trip{ID: uuid.New()})
	elapsed := time.Since(started)

	require.True(t, errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, context.DeadlineExceeded), "%v", err)
	require.Less(t, elapsed, time.Second)
	require.EqualValues(t, 1, publishedCount(t, reader, "error"))
}
