package config_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Gtollm/TripGO/internal/config"
)

const (
	maxConnsEnv  = "DATABASE_MAX_CONNS"
	brokersEnv   = "BROKER_BROKERS"
	invalidValue = "invalid"
)

func environment(t *testing.T) {
	t.Helper()

	for name, value := range map[string]string{
		"HTTP_ADDR":                   ":8080",
		"GRPC_ADDR":                   ":9091",
		"GRPC_STREAM_BUFFER_SIZE":     "",
		"GRPC_STREAM_SEND_TIMEOUT":    "",
		"LOG_LEVEL":                   "info",
		"SHUTDOWN_TIMEOUT":            "10s",
		"IDEMPOTENCY_KEY_TTL":         "24h",
		"HTTP_READ_HEADER_TIMEOUT":    "5s",
		"HTTP_READ_TIMEOUT":           "10s",
		"HTTP_WRITE_TIMEOUT":          "15s",
		"HTTP_IDLE_TIMEOUT":           "60s",
		"DATABASE_URL":                "postgres://localhost/tripgo",
		maxConnsEnv:                   "10",
		"DATABASE_MIN_CONNS":          "2",
		"DATABASE_MAX_CONN_LIFETIME":  "30m",
		"DATABASE_CONNECT_TIMEOUT":    "5s",
		"DATABASE_QUERY_TIMEOUT":      "3s",
		"OTEL_SERVICE_NAME":           "trip-service",
		"OTEL_EXPORTER_OTLP_ENDPOINT": "http://localhost:4318",
		"OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf",
		"OTEL_TRACES_SAMPLER":         "parentbased_always_on",
		"OTEL_TRACES_SAMPLER_ARG":     "",
		"PUSH_GRPC_ADDR":              "localhost:9095",
		"PUSH_REQUEST_TIMEOUT":        "",
		"POSITION_CHECK_INTERVAL":     "",
		"POSITION_STALE_AFTER":        "",
		"POSITION_WORKERS":            "",
		"POSITION_QUEUE_SIZE":         "",
		"POSITION_SCAN_BATCH_SIZE":    "",
		brokersEnv:                    "localhost:19092, localhost:19093",
		"TRIP_EVENTS_TOPIC":           "trip.events.v1",
		"TRIP_COMMANDS_TOPIC":         "trip.commands.v1",
		"TRIP_COMMANDS_DLQ_TOPIC":     "trip.commands.v1.dlq",
		"CONSUMER_GROUP":              "trip-service",
		"BROKER_OPERATION_TIMEOUT":    "",
		"BROKER_FETCH_MAX_WAIT":       "",
		"BROKER_RETRY_DELAY":          "",
	} {
		t.Setenv(name, value)
	}
}

func TestLoad(t *testing.T) {
	environment(t)

	cfg, err := config.Load()
	require.NoError(t, err)
	require.Equal(t, ":9091", cfg.GRPC.Addr)
	require.Equal(t, 16, cfg.GRPC.StreamBufferSize)
	require.Equal(t, 2*time.Second, cfg.GRPC.StreamSendTimeout)
	require.Equal(t, 24*time.Hour, cfg.IdempotencyKeyTTL)
	require.EqualValues(t, 10, cfg.DatabaseConfig.MaxConnections)
	require.Equal(t, "http/protobuf", cfg.Telemetry.Protocol)
	require.Equal(t, "localhost:9095", cfg.Push.GRPCAddr)
	require.Equal(t, time.Second, cfg.Push.RequestTimeout)
	require.Equal(t, 30*time.Second, cfg.PositionWorker.CheckInterval)
	require.Equal(t, 60*time.Second, cfg.PositionWorker.StaleAfter)
	require.Equal(t, 4, cfg.PositionWorker.Workers)
	require.Equal(t, 100, cfg.PositionWorker.QueueSize)
	require.Equal(t, 100, cfg.PositionWorker.ScanBatchSize)
	require.Equal(t, []string{"localhost:19092", "localhost:19093"}, cfg.Kafka.Brokers)
	require.Equal(t, "trip.events.v1", cfg.Kafka.EventsTopic)
	require.Equal(t, "trip.commands.v1", cfg.Kafka.CommandsTopic)
	require.Equal(t, "trip.commands.v1.dlq", cfg.Kafka.CommandsDLQTopic)
	require.Equal(t, "trip-service", cfg.Kafka.ConsumerGroup)
	require.Equal(t, 5*time.Second, cfg.Kafka.OperationTimeout)
	require.Equal(t, 250*time.Millisecond, cfg.Kafka.FetchMaxWait)
	require.Equal(t, 200*time.Millisecond, cfg.Kafka.RetryDelay)

	t.Setenv("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc")
	t.Setenv("OTEL_TRACES_SAMPLER", "parentbased_traceidratio")
	t.Setenv("OTEL_TRACES_SAMPLER_ARG", "0.25")
	t.Setenv("PUSH_REQUEST_TIMEOUT", "2s")
	t.Setenv("POSITION_WORKERS", "8")
	t.Setenv("GRPC_STREAM_BUFFER_SIZE", "32")
	t.Setenv("GRPC_STREAM_SEND_TIMEOUT", "3s")
	t.Setenv("BROKER_OPERATION_TIMEOUT", "3s")
	t.Setenv("BROKER_FETCH_MAX_WAIT", "500ms")
	t.Setenv("BROKER_RETRY_DELAY", "400ms")

	cfg, err = config.Load()
	require.NoError(t, err)
	require.Equal(t, 0.25, cfg.Telemetry.SamplerRatio)
	require.Equal(t, 2*time.Second, cfg.Push.RequestTimeout)
	require.Equal(t, 8, cfg.PositionWorker.Workers)
	require.Equal(t, 32, cfg.GRPC.StreamBufferSize)
	require.Equal(t, 3*time.Second, cfg.GRPC.StreamSendTimeout)
	require.Equal(t, 3*time.Second, cfg.Kafka.OperationTimeout)
	require.Equal(t, 500*time.Millisecond, cfg.Kafka.FetchMaxWait)
	require.Equal(t, 400*time.Millisecond, cfg.Kafka.RetryDelay)
}

func TestRejectInvalidConfig(t *testing.T) {
	for _, tc := range []struct{ name, value string }{
		{"DATABASE_URL", ""},
		{maxConnsEnv, "0"},
		{maxConnsEnv, "2147483648"},
		{"DATABASE_MIN_CONNS", "11"},
		{"DATABASE_QUERY_TIMEOUT", "0s"},
		{"HTTP_READ_TIMEOUT", invalidValue},
		{"HTTP_ADDR", ""},
		{"GRPC_ADDR", ""},
		{"GRPC_STREAM_BUFFER_SIZE", "0"},
		{"GRPC_STREAM_SEND_TIMEOUT", "0s"},
		{"SHUTDOWN_TIMEOUT", "-1s"},
		{"OTEL_EXPORTER_OTLP_ENDPOINT", "localhost:4318"},
		{"OTEL_EXPORTER_OTLP_PROTOCOL", invalidValue},
		{"OTEL_TRACES_SAMPLER", invalidValue},
		{"OTEL_SERVICE_NAME", ""},
		{"PUSH_GRPC_ADDR", ""},
		{"PUSH_REQUEST_TIMEOUT", "0s"},
		{"PUSH_RETRY_MAX_ATTEMPTS", "0"},
		{"PUSH_BACKOFF_MAX", "1ns"},
		{"PUSH_BACKOFF_MULTIPLIER", "Inf"},
		{"PUSH_BACKOFF_JITTER", "NaN"},
		{"PUSH_BACKOFF_JITTER", "1.1"},
		{"PUSH_RATE_LIMIT_RPS", "0"},
		{"PUSH_RATE_LIMIT_BURST", "-1"},
		{"PUSH_BREAKER_OPEN_TIMEOUT", "0s"},
		{"CACHE_TTL", "0s"},
		{"CACHE_MAX_ENTRIES", "-1"},
		{"CACHE_SHARDS", "2147483647"},
		{"POSITION_CHECK_INTERVAL", "0s"},
		{"POSITION_STALE_AFTER", invalidValue},
		{"POSITION_QUEUE_SIZE", "0"},
		{"POSITION_SCAN_BATCH_SIZE", invalidValue},
		{brokersEnv, ""},
		{brokersEnv, "localhost:19092,"},
		{"TRIP_EVENTS_TOPIC", ""},
		{"TRIP_COMMANDS_TOPIC", ""},
		{"TRIP_COMMANDS_DLQ_TOPIC", ""},
		{"CONSUMER_GROUP", ""},
		{"BROKER_OPERATION_TIMEOUT", "0s"},
		{"BROKER_FETCH_MAX_WAIT", "0s"},
		{"BROKER_RETRY_DELAY", "0s"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			environment(t)
			t.Setenv(tc.name, tc.value)

			_, err := config.Load()
			require.ErrorContains(t, err, tc.name)
		})
	}

	for _, ratio := range []string{"NaN", "Inf", "-0.1", "1.1", invalidValue} {
		t.Run(ratio, func(t *testing.T) {
			environment(t)
			t.Setenv("OTEL_TRACES_SAMPLER", "traceidratio")
			t.Setenv("OTEL_TRACES_SAMPLER_ARG", ratio)

			_, err := config.Load()
			require.ErrorContains(t, err, "OTEL_TRACES_SAMPLER_ARG")
		})
	}
}
