package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strconv"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/Gtollm/TripGO/internal/config"
	"github.com/Gtollm/TripGO/internal/infra/retry"
	"github.com/Gtollm/TripGO/internal/model"
)

const (
	tracerName           = "github.com/Gtollm/TripGO/internal/infra/kafka"
	tripCompletedType    = "trip.completed"
	contentTypeJSON      = "application/json"
	publishResultOK      = "ok"
	publishResultError   = "error"
	messagingDestAttrKey = "messaging.destination.name"
)

type publishMetrics interface {
	PublishCompleted(ctx context.Context, topic, eventType, result string, durationSeconds float64)
}

type tripCompletedEvent struct {
	EventID    uuid.UUID `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     uuid.UUID `json:"trip_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}

type Producer struct {
	client      *kgo.Client
	produce     func(context.Context, *kgo.Record) error
	eventsTopic string
	dlqTopic    string
	opTimeout   time.Duration
	retry       retry.Policy
	metrics     publishMetrics
	tracer      trace.Tracer
	propagator  propagation.TextMapPropagator
	now         func() time.Time
}

func NewProducer(
	cfg config.KafkaConfig,
	policy retry.Policy,
	metrics publishMetrics,
	tracerProvider trace.TracerProvider,
	propagator propagation.TextMapPropagator,
	now func() time.Time,
) (*Producer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.AllowAutoTopicCreation(),
		kgo.RecordRetries(0),
		kgo.RecordDeliveryTimeout(max(cfg.OperationTimeout, time.Second)),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka producer: %w", err)
	}

	return NewProducerWithFunc(
		client,
		func(ctx context.Context, rec *kgo.Record) error {
			done := make(chan error, 1)
			client.TryProduce(ctx, rec, func(_ *kgo.Record, err error) {
				done <- err
			})

			select {
			case err := <-done:
				return err
			case <-ctx.Done():
				return ctx.Err()
			}
		},
		cfg,
		policy,
		metrics,
		tracerProvider,
		propagator,
		now,
	), nil
}

func NewProducerWithFunc(
	client *kgo.Client,
	produceFn func(context.Context, *kgo.Record) error,
	cfg config.KafkaConfig,
	policy retry.Policy,
	metrics publishMetrics,
	tracerProvider trace.TracerProvider,
	propagator propagation.TextMapPropagator,
	now func() time.Time,
) *Producer {
	if now == nil {
		now = time.Now
	}

	return &Producer{
		client:      client,
		produce:     produceFn,
		eventsTopic: cfg.EventsTopic,
		dlqTopic:    cfg.CommandsDLQTopic,
		opTimeout:   cfg.OperationTimeout,
		retry:       policy,
		metrics:     metrics,
		tracer:      tracerProvider.Tracer(tracerName),
		propagator:  propagator,
		now:         now,
	}
}

func (p *Producer) PublishTripCompleted(ctx context.Context, finished model.Trip) error {
	occurredAt := p.now().UTC()
	finishedAt := occurredAt
	if finished.FinishedAt != nil {
		finishedAt = finished.FinishedAt.UTC()
	}

	eventID := uuid.New()
	payload, err := json.Marshal(tripCompletedEvent{
		EventID:    eventID,
		EventType:  tripCompletedType,
		TripID:     finished.ID,
		UserID:     finished.UserID,
		DriverID:   finished.DriverID,
		Price:      finished.Price,
		StartedAt:  finished.StartedAt.UTC(),
		FinishedAt: finishedAt,
		OccurredAt: occurredAt,
	})
	if err != nil {
		return fmt.Errorf("marshal trip completed event: %w", err)
	}

	rec := &kgo.Record{
		Topic: p.eventsTopic,
		Key:   []byte(finished.ID.String()),
		Value: payload,
		Headers: []kgo.RecordHeader{
			{Key: "event_type", Value: []byte(tripCompletedType)},
			{Key: "event_id", Value: []byte(eventID.String())},
			{Key: "content-type", Value: []byte(contentTypeJSON)},
		},
	}

	return p.send(ctx, rec, tripCompletedType)
}

func (p *Producer) PublishDLQ(ctx context.Context, msg model.BrokerMessage, reason string, cause error) error {
	headers := make([]kgo.RecordHeader, 0, len(msg.Headers)+6)
	for _, h := range msg.Headers {
		headers = append(headers, kgo.RecordHeader{Key: h.Key, Value: h.Value})
	}

	errText := ""
	if cause != nil {
		errText = cause.Error()
	}

	headers = append(headers,
		kgo.RecordHeader{Key: "dlq.reason", Value: []byte(reason)},
		kgo.RecordHeader{Key: "dlq.error", Value: []byte(errText)},
		kgo.RecordHeader{Key: "dlq.original_topic", Value: []byte(msg.Topic)},
		kgo.RecordHeader{Key: "dlq.original_partition", Value: []byte(strconv.FormatInt(int64(msg.Partition), 10))},
		kgo.RecordHeader{Key: "dlq.original_offset", Value: []byte(strconv.FormatInt(msg.Offset, 10))},
		kgo.RecordHeader{Key: "dlq.occurred_at", Value: []byte(p.now().UTC().Format(time.RFC3339))},
	)

	rec := &kgo.Record{
		Topic:   p.dlqTopic,
		Key:     msg.Key,
		Value:   msg.Value,
		Headers: headers,
	}

	return p.send(ctx, rec, "")
}

func (p *Producer) send(ctx context.Context, rec *kgo.Record, eventType string) error {
	pubCtx, cancel := context.WithTimeout(ctx, p.opTimeout)
	defer cancel()

	pubCtx, span := p.tracer.Start(
		pubCtx,
		"publish",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(attribute.String(messagingDestAttrKey, rec.Topic)),
	)
	defer span.End()

	if p.propagator != nil {
		p.propagator.Inject(pubCtx, &recordHeaderCarrier{headers: &rec.Headers})
	}

	started := time.Now()
	err := p.retry.Do(pubCtx, "kafka", func() (retry.Decision, error) {
		attempt := *rec
		err := p.produce(pubCtx, &attempt)
		return retry.Decision{Retry: isRetryable(err)}, err
	})
	duration := time.Since(started).Seconds()

	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "publish failed")
		if p.metrics != nil {
			p.metrics.PublishCompleted(pubCtx, rec.Topic, eventType, publishResultError, duration)
		}
		return fmt.Errorf("publish to %s: %w", rec.Topic, err)
	}

	if p.metrics != nil {
		p.metrics.PublishCompleted(pubCtx, rec.Topic, eventType, publishResultOK, duration)
	}

	return nil
}

func isRetryable(err error) bool {
	var netErr net.Error
	return kerr.IsRetriable(err) ||
		kgo.IsRetryableBrokerErr(err) ||
		errors.Is(err, kgo.ErrRecordTimeout) ||
		errors.Is(err, kgo.ErrRecordRetries) ||
		errors.Is(err, kgo.ErrMaxBuffered) ||
		errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ECONNRESET) ||
		(errors.As(err, &netErr) && netErr.Timeout())
}

func (p *Producer) Close() {
	if p.client != nil {
		p.client.Close()
	}
}
