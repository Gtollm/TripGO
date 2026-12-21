//go:build integration

package container_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	pgcontainer "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/modules/redpanda"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/Gtollm/TripGO/internal/config"
	"github.com/Gtollm/TripGO/internal/consumer/tripcommands"
	"github.com/Gtollm/TripGO/internal/infra/gate"
	"github.com/Gtollm/TripGO/internal/infra/kafka"
	"github.com/Gtollm/TripGO/internal/infra/retry"
	"github.com/Gtollm/TripGO/internal/infra/telemetry"
	"github.com/Gtollm/TripGO/internal/model"
	"github.com/Gtollm/TripGO/internal/repository/command"
	"github.com/Gtollm/TripGO/internal/usecase/trip/finish"
)

const redpandaImage = "docker.redpanda.com/redpandadata/redpanda:v24.2.10"

func TestKafkaEndToEnd(t *testing.T) {
	pgURI := os.Getenv("TRIPGO_TEST_DATABASE_URL")
	if pgURI == "" {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		pg, err := pgcontainer.Run(
			ctx, postgresImage, pgcontainer.WithDatabase("tripgo"), pgcontainer.WithUsername("tripgo"),
			pgcontainer.WithPassword("tripgo-test"), pgcontainer.BasicWaitStrategies(),
		)
		require.NoError(t, err)
		testcontainers.CleanupContainer(t, pg)
		pgURI, err = pg.ConnectionString(t.Context(), "sslmode=disable")
		require.NoError(t, err)
	}

	var brokers []string
	if raw := os.Getenv("TRIPGO_TEST_BROKER_BROKERS"); raw != "" {
		for part := range strings.SplitSeq(raw, ",") {
			if b := strings.TrimSpace(part); b != "" {
				brokers = append(brokers, b)
			}
		}
	} else {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		rp, err := redpanda.Run(ctx, redpandaImage)
		require.NoError(t, err)
		testcontainers.CleanupContainer(t, rp)
		broker, err := rp.KafkaSeedBroker(t.Context())
		require.NoError(t, err)
		brokers = []string{broker}
	}

	db := newDatabase(t, pgURI)
	suffix := uuid.NewString()[:8]
	kafkaCfg := config.KafkaConfig{
		Brokers:          brokers,
		EventsTopic:      "trip.events." + suffix,
		CommandsTopic:    "trip.commands." + suffix,
		CommandsDLQTopic: "trip.commands.dlq." + suffix,
		ConsumerGroup:    "trip-service-" + suffix,
		OperationTimeout: 10 * time.Second,
		FetchMaxWait:     250 * time.Millisecond,
		RetryDelay:       200 * time.Millisecond,
	}

	adminClient, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	require.NoError(t, err)
	t.Cleanup(adminClient.Close)

	adm := kadm.NewClient(adminClient)
	_, err = adm.CreateTopics(
		t.Context(), 1, 1, nil, kafkaCfg.EventsTopic, kafkaCfg.CommandsTopic, kafkaCfg.CommandsDLQTopic,
	)
	require.NoError(t, err)
	t.Cleanup(
		func() {
			cleanCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, _ = adm.DeleteTopics(cleanCtx, kafkaCfg.EventsTopic, kafkaCfg.CommandsTopic, kafkaCfg.CommandsDLQTopic)
		},
	)

	exporter := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	t.Cleanup(func() { require.NoError(t, tp.Shutdown(context.Background())) })

	mp := sdkmetric.NewMeterProvider()
	t.Cleanup(func() { require.NoError(t, mp.Shutdown(context.Background())) })

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	propagator := propagation.TraceContext{}

	kafkaMetrics, err := telemetry.NewKafkaMetrics(t.Context(), mp.Meter("test"), logger)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, kafkaMetrics.Close(context.Background())) })

	producer, err := kafka.NewProducer(kafkaCfg, retry.Policy{}, kafkaMetrics, tp, propagator, time.Now)
	require.NoError(t, err)
	t.Cleanup(producer.Close)

	commandsRepo := command.New(db.pool, 5*time.Second)
	handler := tripcommands.New(db.create, commandsRepo, db.tx, producer, kafkaMetrics, logger, time.Now)
	consumer, err := kafka.NewConsumer(kafkaCfg, handler, tp, propagator, logger)
	require.NoError(t, err)

	consumer.Start(t.Context())
	t.Cleanup(
		func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			require.NoError(t, consumer.Shutdown(shutdownCtx))
		},
	)

	cmdID, userID, driverID := uuid.New(), uuid.New(), uuid.New()
	t.Cleanup(
		func() {
			cleanCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, _ = db.pool.Exec(cleanCtx, "DELETE FROM trips WHERE driver_id = $1", driverID)
		},
	)
	cmdBytes, err := json.Marshal(
		map[string]any{
			"command_id":  cmdID.String(),
			"user_id":     userID.String(),
			"driver_id":   driverID.String(),
			"start_point": map[string]float64{"latitude": 59.9398, "longitude": 30.3146},
			"end_point":   map[string]float64{"latitude": 59.9290, "longitude": 30.3626},
			"price":       1450,
			"issued_at":   time.Now().UTC().Format(time.RFC3339),
		},
	)
	require.NoError(t, err)

	pubCtx, pubSpan := tp.Tracer("test").Start(t.Context(), "publish.command")
	traceID := pubSpan.SpanContext().TraceID()
	carrier := propagation.MapCarrier{}
	propagator.Inject(pubCtx, carrier)
	pubSpan.End()

	cmdHeaders := make([]kgo.RecordHeader, 0, len(carrier)+1)
	cmdHeaders = append(cmdHeaders, kgo.RecordHeader{Key: "content-type", Value: []byte("application/json")})
	for k, v := range carrier {
		cmdHeaders = append(cmdHeaders, kgo.RecordHeader{Key: k, Value: []byte(v)})
	}

	require.NoError(
		t, adminClient.ProduceSync(
			t.Context(),
			&kgo.Record{
				Topic: kafkaCfg.CommandsTopic, Key: []byte(driverID.String()), Value: cmdBytes, Headers: cmdHeaders,
			},
			&kgo.Record{
				Topic: kafkaCfg.CommandsTopic, Key: []byte(driverID.String()), Value: cmdBytes, Headers: cmdHeaders,
			},
			&kgo.Record{Topic: kafkaCfg.CommandsTopic, Key: []byte("bad"), Value: []byte("{broken")},
		).FirstErr(),
	)

	var tripID uuid.UUID
	require.Eventually(
		t, func() bool {
			err := db.pool.QueryRow(
				t.Context(), "SELECT trip_id FROM processed_commands WHERE command_id = $1", cmdID,
			).Scan(&tripID)
			return err == nil && tripID != uuid.Nil
		}, 20*time.Second, 100*time.Millisecond,
	)

	dlqReader, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(kafkaCfg.CommandsDLQTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	require.NoError(t, err)
	t.Cleanup(dlqReader.Close)

	dlqCtx, dlqCancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer dlqCancel()
	var dlqRec *kgo.Record
	for dlqRec == nil {
		fetches := dlqReader.PollFetches(dlqCtx)
		require.NoError(t, fetches.Err())
		fetches.EachRecord(func(r *kgo.Record) { dlqRec = r })
	}
	require.Equal(t, []byte("{broken"), dlqRec.Value)
	dlqHeaders := map[string]string{}
	for _, h := range dlqRec.Headers {
		dlqHeaders[h.Key] = string(h.Value)
	}
	require.Equal(t, "invalid_json", dlqHeaders["dlq.reason"])
	require.Equal(t, kafkaCfg.CommandsTopic, dlqHeaders["dlq.original_topic"])
	require.NotEmpty(t, dlqHeaders["dlq.original_partition"])
	require.NotEmpty(t, dlqHeaders["dlq.original_offset"])
	require.NotEmpty(t, dlqHeaders["dlq.error"])
	require.NotEmpty(t, dlqHeaders["dlq.occurred_at"])

	var activeCount int64
	err = db.pool.QueryRow(
		t.Context(), "SELECT COUNT(*) FROM trips WHERE driver_id = $1 AND status = 'active'", driverID,
	).Scan(&activeCount)
	require.NoError(t, err)
	require.EqualValues(t, 1, activeCount)

	foundConsumeSpan := false
	for _, s := range exporter.GetSpans() {
		if s.Name == "consume" && s.SpanContext.TraceID() == traceID {
			foundConsumeSpan = true
			break
		}
	}
	require.True(t, foundConsumeSpan)

	finishUC := finish.New(db.trips, db.tx, &gate.Gate[uuid.UUID]{}, producer, nil, db.metrics, logger, time.Now)
	_, err = finishUC.Run(t.Context(), model.FinishTrip{ID: tripID})
	require.NoError(t, err)

	eventsReader, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(kafkaCfg.EventsTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	require.NoError(t, err)
	t.Cleanup(eventsReader.Close)

	evCtx, evCancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer evCancel()
	var evRec *kgo.Record
	for evRec == nil {
		fetches := eventsReader.PollFetches(evCtx)
		require.NoError(t, fetches.Err())
		fetches.EachRecord(func(r *kgo.Record) { evRec = r })
	}
	require.Equal(t, tripID.String(), string(evRec.Key))
	evHeaders := map[string]string{}
	for _, h := range evRec.Headers {
		evHeaders[h.Key] = string(h.Value)
	}
	require.Equal(t, "trip.completed", evHeaders["event_type"])
	require.Equal(t, "application/json", evHeaders["content-type"])
	require.NotEmpty(t, evHeaders["event_id"])
}
