package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/Gtollm/TripGO/internal/config"
	"github.com/Gtollm/TripGO/internal/model"
)

type MessageHandler interface {
	Handle(ctx context.Context, msg model.BrokerMessage) (dlqReason string, err error)
	SendToDLQ(ctx context.Context, msg model.BrokerMessage, reason string, cause error) error
}

type consumerClient interface {
	PollFetches(ctx context.Context) kgo.Fetches
	Ping(ctx context.Context) error
	AllowRebalance()
	CommitRecords(ctx context.Context, rs ...*kgo.Record) error
	PauseFetchPartitions(topicPartitions map[string][]int32) map[string][]int32
	ResumeFetchPartitions(topicPartitions map[string][]int32)
	Close()
}

type Consumer struct {
	client     consumerClient
	admin      *kadm.Client
	handler    MessageHandler
	topic      string
	group      string
	opTimeout  time.Duration
	retryDelay time.Duration
	tracer     trace.Tracer
	propagator propagation.TextMapPropagator
	logger     *slog.Logger

	mu          sync.Mutex
	started     bool
	stopped     bool
	stopping    chan struct{}
	pollCancel  context.CancelFunc
	drainCtx    context.Context
	drainCancel context.CancelFunc
	pollWG      sync.WaitGroup
	workers     map[int32]*partitionWorker
}

func NewConsumer(
	cfg config.KafkaConfig,
	handler MessageHandler,
	tracerProvider trace.TracerProvider,
	propagator propagation.TextMapPropagator,
	logger *slog.Logger,
) (*Consumer, error) {
	c := &Consumer{
		handler:    handler,
		topic:      cfg.CommandsTopic,
		group:      cfg.ConsumerGroup,
		opTimeout:  cfg.OperationTimeout,
		retryDelay: cfg.RetryDelay,
		tracer:     tracerProvider.Tracer(tracerName),
		propagator: propagator,
		logger:     logger,
		stopping:   make(chan struct{}),
		workers:    make(map[int32]*partitionWorker),
	}

	onRevoke := func(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
		c.revokePartitions(revoked)
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.ConsumerGroup),
		kgo.ConsumeTopics(cfg.CommandsTopic),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.FetchMaxWait(cfg.FetchMaxWait),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.OnPartitionsAssigned(func(ctx context.Context, _ *kgo.Client, assigned map[string][]int32) {
			c.assignPartitions(ctx, assigned)
		}),
		kgo.OnPartitionsRevoked(onRevoke),
		kgo.OnPartitionsLost(onRevoke),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka consumer: %w", err)
	}

	c.client = client
	c.admin = kadm.NewClient(client)
	return c, nil
}

func (c *Consumer) Start(ctx context.Context) {
	c.mu.Lock()
	if c.started || c.stopped {
		c.mu.Unlock()
		return
	}

	c.started = true
	var pollCtx context.Context
	pollCtx, c.pollCancel = context.WithCancel(ctx)
	c.drainCtx, c.drainCancel = context.WithCancel(ctx)
	c.pollWG.Add(1)
	go c.run(pollCtx)
	c.mu.Unlock()

	c.logger.InfoContext(ctx, "kafka consumer started", "topic", c.topic, "group", c.group)
}

func (c *Consumer) Shutdown(ctx context.Context) error {
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return nil
	}

	c.stopped = true
	close(c.stopping)
	started, pollCancel, drainCancel := c.started, c.pollCancel, c.drainCancel
	c.mu.Unlock()

	if pollCancel != nil {
		pollCancel()
	}

	done := make(chan struct{})
	go func() {
		if started {
			c.pollWG.Wait()
		}
		c.stopWorkers(c.takeAllWorkers(), false)
		c.client.Close()
		close(done)
	}()

	var err error
	select {
	case <-done:
	case <-ctx.Done():
		if drainCancel != nil {
			drainCancel()
		}
		c.client.Close()
		<-done
		c.logger.WarnContext(ctx, "kafka consumer forced shutdown", "error", ctx.Err())
		err = fmt.Errorf("shutdown kafka consumer: %w", ctx.Err())
	}

	if drainCancel != nil {
		drainCancel()
	}
	c.logger.InfoContext(ctx, "kafka consumer stopped", "topic", c.topic, "group", c.group)
	return err
}

func (c *Consumer) Lag(ctx context.Context) (int64, error) {
	lagCtx, cancel := context.WithTimeout(ctx, c.opTimeout)
	defer cancel()

	lags, err := c.admin.Lag(lagCtx, c.group)
	if err != nil {
		return 0, fmt.Errorf("describe consumer lag: %w", err)
	}

	groupLag, ok := lags[c.group]
	if !ok {
		return 0, nil
	}
	if err := groupLag.Error(); err != nil {
		return 0, fmt.Errorf("fetch consumer lag: %w", err)
	}

	var total int64
	for _, partLag := range groupLag.Lag[c.topic] {
		if partLag.Lag > 0 {
			total += partLag.Lag
		}
	}
	return total, nil
}

func (c *Consumer) run(ctx context.Context) {
	defer c.pollWG.Done()

	pause := func(topic string, part int32) {
		c.client.PauseFetchPartitions(map[string][]int32{topic: {part}})
	}

	for {
		fetches := c.client.PollFetches(ctx)
		if ctx.Err() != nil {
			c.client.AllowRebalance()
			return
		}

		fetches.EachError(func(topic string, partition int32, err error) {
			if !errors.Is(err, context.Canceled) && !errors.Is(err, kgo.ErrClientClosed) {
				c.logger.WarnContext(ctx, "kafka fetch error", "topic", topic, "partition", partition, "error", err)
			}
		})

		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if len(p.Records) == 0 {
				return
			}

			c.mu.Lock()
			w := c.workers[p.Partition]
			c.mu.Unlock()
			if w != nil {
				w.enqueue(p.Records, pause)
			}
		})

		c.client.AllowRebalance()
	}
}

func (c *Consumer) assignPartitions(ctx context.Context, assigned map[string][]int32) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.stopped {
		return
	}

	baseCtx := c.drainCtx
	if baseCtx == nil {
		baseCtx = context.WithoutCancel(ctx)
	}
	resume := func(topic string, part int32) {
		c.client.ResumeFetchPartitions(map[string][]int32{topic: {part}})
	}

	for topic, partitions := range assigned {
		for _, part := range partitions {
			if _, exists := c.workers[part]; exists {
				continue
			}

			partCtx, cancel := context.WithCancel(baseCtx)
			w := newPartitionWorker(topic, part, cancel)
			c.workers[part] = w
			go w.run(partCtx, resume, c.processRecord)
		}
	}
}

func (c *Consumer) revokePartitions(revoked map[string][]int32) {
	var toStop []*partitionWorker

	c.mu.Lock()
	for _, partitions := range revoked {
		for _, part := range partitions {
			if w, exists := c.workers[part]; exists {
				delete(c.workers, part)
				toStop = append(toStop, w)
			}
		}
	}
	c.mu.Unlock()

	c.stopWorkers(toStop, true)
	if len(revoked) > 0 {
		c.client.ResumeFetchPartitions(revoked)
	}
}

func (c *Consumer) takeAllWorkers() []*partitionWorker {
	c.mu.Lock()
	defer c.mu.Unlock()

	workers := make([]*partitionWorker, 0, len(c.workers))
	for part, w := range c.workers {
		delete(c.workers, part)
		workers = append(workers, w)
	}
	return workers
}

func (c *Consumer) stopWorkers(workers []*partitionWorker, cancel bool) {
	for _, w := range workers {
		w.close()
		if cancel {
			w.cancel()
		}
	}
	for _, w := range workers {
		<-w.done
	}
}

func (c *Consumer) processRecord(ctx context.Context, rec *kgo.Record) bool {
	if c.propagator != nil {
		headers := rec.Headers
		ctx = c.propagator.Extract(ctx, &recordHeaderCarrier{headers: &headers})
	}

	headers := make([]model.MessageHeader, 0, len(rec.Headers))
	for _, h := range rec.Headers {
		headers = append(headers, model.MessageHeader{Key: h.Key, Value: h.Value})
	}
	msg := model.BrokerMessage{
		Topic: rec.Topic, Partition: rec.Partition, Offset: rec.Offset,
		Key: rec.Key, Value: rec.Value, Headers: headers,
	}

	if !c.handleRecord(ctx, rec, msg) {
		return false
	}
	for c.commitRecord(ctx, rec) != nil {
		if !c.waitRetry(ctx) {
			return false
		}
	}
	return true
}

func (c *Consumer) handleRecord(ctx context.Context, rec *kgo.Record, msg model.BrokerMessage) bool {
	msgCtx, span := c.tracer.Start(
		ctx,
		"consume",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String(messagingDestAttrKey, rec.Topic),
			attribute.Int64("messaging.kafka.partition", int64(rec.Partition)),
			attribute.Int64("messaging.kafka.offset", rec.Offset),
		),
	)
	defer span.End()

	reason, err := c.handler.Handle(msgCtx, msg)
	if err == nil {
		return true
	}

	span.RecordError(err)
	span.SetStatus(codes.Error, "handle message failed")
	for {
		publishErr := c.handler.SendToDLQ(msgCtx, msg, reason, err)
		if publishErr == nil {
			return true
		}
		if !isRetryable(publishErr) || !c.waitForBroker(msgCtx) {
			return false
		}
	}
}

func (c *Consumer) commitRecord(ctx context.Context, rec *kgo.Record) error {
	commitCtx, cancel := context.WithTimeout(ctx, c.opTimeout)
	defer cancel()

	err := c.client.CommitRecords(commitCtx, rec)
	if err != nil {
		c.logger.ErrorContext(ctx, "commit kafka offset failed",
			"topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset, "error", err,
		)
	}
	return err
}

func (c *Consumer) waitForBroker(ctx context.Context) bool {
	for c.waitRetry(ctx) {
		pingCtx, cancel := context.WithTimeout(ctx, c.opTimeout)
		err := c.client.Ping(pingCtx)
		cancel()
		if err == nil {
			return true
		}
	}
	return false
}

func (c *Consumer) waitRetry(ctx context.Context) bool {
	select {
	case <-ctx.Done():
	case <-c.stopping:
	case <-time.After(c.retryDelay):
		return true
	}
	return false
}
