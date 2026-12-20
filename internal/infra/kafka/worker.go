package kafka

import (
	"context"
	"sync"

	"github.com/twmb/franz-go/pkg/kgo"
)

type partitionWorker struct {
	topic  string
	part   int32
	mu     sync.Mutex
	queue  [][]*kgo.Record
	paused bool
	closed bool
	notify chan struct{}
	cancel context.CancelFunc
	done   chan struct{}
}

func newPartitionWorker(topic string, part int32, cancel context.CancelFunc) *partitionWorker {
	return &partitionWorker{
		topic:  topic,
		part:   part,
		notify: make(chan struct{}, 1),
		cancel: cancel,
		done:   make(chan struct{}),
	}
}

func (w *partitionWorker) enqueue(batch []*kgo.Record, pause func(topic string, part int32)) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return
	}

	w.queue = append(w.queue, batch)
	if !w.paused {
		w.paused = true
		pause(w.topic, w.part)
	}

	select {
	case w.notify <- struct{}{}:
	default:
	}
}

func (w *partitionWorker) run(ctx context.Context, resume func(topic string, part int32), process func(context.Context, *kgo.Record) bool) {
	defer close(w.done)

	for {
		batch, ok := w.next(ctx, resume)
		if !ok {
			return
		}

		for _, rec := range batch {
			if !process(ctx, rec) {
				return
			}
		}
	}
}

func (w *partitionWorker) next(ctx context.Context, resume func(topic string, part int32)) ([]*kgo.Record, bool) {
	for {
		w.mu.Lock()
		if len(w.queue) > 0 {
			batch := w.queue[0]
			w.queue[0] = nil
			w.queue = w.queue[1:]
			w.mu.Unlock()
			return batch, true
		}

		closed := w.closed
		if !closed && w.paused {
			w.paused = false
			resume(w.topic, w.part)
		}
		w.mu.Unlock()

		if closed {
			return nil, false
		}

		select {
		case <-w.notify:
		case <-ctx.Done():
			return nil, false
		}
	}
}

func (w *partitionWorker) close() {
	w.mu.Lock()
	w.closed = true
	w.mu.Unlock()

	select {
	case w.notify <- struct{}{}:
	default:
	}
}
