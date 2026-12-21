package kafka

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/Gtollm/TripGO/internal/model"
)

const testCommandsTopic = "trip.commands.v1"

type fakeConsumerClient struct {
	ping     func() error
	fetches  chan kgo.Fetches
	commitCh chan int64
	pauseCh  chan int32
	resumeCh chan int32
}

func newFakeConsumerClient() *fakeConsumerClient {
	return &fakeConsumerClient{
		fetches:  make(chan kgo.Fetches, 16),
		commitCh: make(chan int64, 32),
		pauseCh:  make(chan int32, 32),
		resumeCh: make(chan int32, 32),
	}
}

func (f *fakeConsumerClient) PollFetches(ctx context.Context) kgo.Fetches {
	select {
	case res := <-f.fetches:
		return res
	case <-ctx.Done():
		return nil
	}
}

func (f *fakeConsumerClient) Ping(context.Context) error { return f.ping() }
func (f *fakeConsumerClient) AllowRebalance()            {}
func (f *fakeConsumerClient) Close()                     {}

func (f *fakeConsumerClient) CommitRecords(_ context.Context, rs ...*kgo.Record) error {
	for _, rec := range rs {
		f.commitCh <- rec.Offset
	}
	return nil
}

func (f *fakeConsumerClient) PauseFetchPartitions(tp map[string][]int32) map[string][]int32 {
	for _, parts := range tp {
		for _, p := range parts {
			f.pauseCh <- p
		}
	}
	return tp
}

func (f *fakeConsumerClient) ResumeFetchPartitions(tp map[string][]int32) {
	for _, parts := range tp {
		for _, p := range parts {
			f.resumeCh <- p
		}
	}
}

type funcHandler struct {
	handle func(model.BrokerMessage) (string, error)
	dlq    func(string, error) error
}

func (h funcHandler) Handle(_ context.Context, msg model.BrokerMessage) (string, error) {
	return h.handle(msg)
}

func (h funcHandler) SendToDLQ(_ context.Context, _ model.BrokerMessage, reason string, cause error) error {
	return h.dlq(reason, cause)
}

func fetchBatch(partition int32, records ...*kgo.Record) kgo.Fetches {
	return kgo.Fetches{{
		Topics: []kgo.FetchTopic{{
			Topic:      testCommandsTopic,
			Partitions: []kgo.FetchPartition{{Partition: partition, Records: records}},
		}},
	}}
}

func startTestConsumer(t *testing.T, client *fakeConsumerClient, partitions []int32, handler MessageHandler) {
	t.Helper()

	tp := sdktrace.NewTracerProvider()
	t.Cleanup(func() { require.NoError(t, tp.Shutdown(context.Background())) })

	c := &Consumer{
		client: client, handler: handler, topic: testCommandsTopic, group: "trip-service",
		opTimeout: time.Second, retryDelay: 0,
		tracer: tp.Tracer(tracerName), propagator: propagation.TraceContext{},
		logger: slog.New(slog.NewJSONHandler(io.Discard, nil)), stopping: make(chan struct{}),
		workers: make(map[int32]*partitionWorker),
	}
	c.Start(t.Context())
	c.assignPartitions(t.Context(), map[string][]int32{testCommandsTopic: partitions})
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, c.Shutdown(ctx))
	})
}

func TestConsumerDoesNotCommitOnDLQFailure(t *testing.T) {
	t.Parallel()

	client := newFakeConsumerClient()
	dlqCalled := false
	consumer := Consumer{
		client: client,
		tracer: noop.NewTracerProvider().Tracer(tracerName),
		handler: funcHandler{
			handle: func(model.BrokerMessage) (string, error) { return "driver_busy", errors.New("driver busy") },
			dlq: func(string, error) error {
				require.False(t, dlqCalled)
				dlqCalled = true
				return kerr.MessageTooLarge
			},
		},
	}

	require.False(t, consumer.processRecord(t.Context(), &kgo.Record{Topic: testCommandsTopic}))
	require.True(t, dlqCalled)
	require.Empty(t, client.commitCh)
}

func TestConsumerDoesNotSkipOffsetOnHandleFailure(t *testing.T) {
	t.Parallel()

	const wantReason = "driver_busy"
	client := newFakeConsumerClient()
	busy := errors.New("driver busy")
	var attempts atomic.Int32
	retried, allowRecover := make(chan struct{}), make(chan struct{})
	secondHandled := make(chan struct{}, 1)

	pings := 0
	client.ping = func() error {
		pings++
		if pings == 1 {
			return kerr.RequestTimedOut
		}
		return nil
	}

	startTestConsumer(t, client, []int32{0}, funcHandler{
		handle: func(msg model.BrokerMessage) (string, error) {
			if msg.Offset == 0 {
				if attempts.Load() != 0 {
					t.Error("command handled twice")
				}
				return wantReason, busy
			}
			secondHandled <- struct{}{}
			return "", nil
		},
		dlq: func(reason string, cause error) error {
			if reason != wantReason || !errors.Is(cause, busy) {
				t.Errorf("unexpected DLQ reason %q, cause %v", reason, cause)
			}
			switch attempts.Add(1) {
			case 1:
				return kerr.RequestTimedOut
			case 2:
				close(retried)
				<-allowRecover
			}
			return nil
		},
	})

	client.fetches <- fetchBatch(
		0,
		&kgo.Record{Topic: testCommandsTopic, Partition: 0, Offset: 0},
		&kgo.Record{Topic: testCommandsTopic, Partition: 0, Offset: 1},
	)

	<-retried
	require.Equal(t, 2, pings)
	require.Empty(t, secondHandled)
	require.Empty(t, client.commitCh)

	close(allowRecover)
	require.EqualValues(t, 0, <-client.commitCh)
	<-secondHandled
	require.EqualValues(t, 1, <-client.commitCh)
	require.EqualValues(t, 0, <-client.resumeCh)
	require.EqualValues(t, 2, attempts.Load())
}

func TestConsumerSlowPartitionDoesNotBlockOtherPartitions(t *testing.T) {
	t.Parallel()

	client := newFakeConsumerClient()
	p0Started, releaseP0 := make(chan struct{}), make(chan struct{})

	startTestConsumer(t, client, []int32{0, 1}, funcHandler{handle: func(msg model.BrokerMessage) (string, error) {
		if msg.Partition == 0 {
			close(p0Started)
			<-releaseP0
		}
		return "", nil
	}})

	client.fetches <- fetchBatch(0, &kgo.Record{Topic: testCommandsTopic, Partition: 0, Offset: 10})
	<-p0Started
	require.EqualValues(t, 0, <-client.pauseCh)

	for off := int64(20); off < 23; off++ {
		client.fetches <- fetchBatch(1, &kgo.Record{Topic: testCommandsTopic, Partition: 1, Offset: off})
		require.EqualValues(t, off, <-client.commitCh)
	}

	close(releaseP0)
	require.EqualValues(t, 10, <-client.commitCh)
	for <-client.resumeCh != 0 {
	}
}
