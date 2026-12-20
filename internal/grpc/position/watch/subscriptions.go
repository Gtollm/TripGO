package watch

import (
	"sync"
	"sync/atomic"

	"github.com/google/uuid"

	"github.com/Gtollm/TripGO/internal/model"
)

type subscription struct {
	ch          chan model.Position
	done        chan struct{}
	overflowed  atomic.Bool
	closed      bool
	unsubscribe func()
}

func (s *subscription) closeLocked() {
	if !s.closed {
		s.closed = true
		close(s.done)
		close(s.ch)
	}
}

type subscriptions struct {
	mu      sync.Mutex
	closed  bool
	bufSize int
	byTrip  map[uuid.UUID]map[*subscription]struct{}
}

func newSubscriptions(bufSize int) *subscriptions {
	if bufSize <= 0 {
		bufSize = 1
	}

	return &subscriptions{
		bufSize: bufSize,
		byTrip:  make(map[uuid.UUID]map[*subscription]struct{}),
	}
}

func (r *subscriptions) subscribe(tripID uuid.UUID) *subscription {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed {
		sub := &subscription{
			ch:          make(chan model.Position),
			done:        make(chan struct{}),
			closed:      true,
			unsubscribe: func() {},
		}
		close(sub.done)
		close(sub.ch)
		return sub
	}

	sub := &subscription{
		ch:   make(chan model.Position, r.bufSize),
		done: make(chan struct{}),
	}
	sub.unsubscribe = func() {
		r.mu.Lock()
		defer r.mu.Unlock()

		if current, exists := r.byTrip[tripID]; exists {
			delete(current, sub)
			if len(current) == 0 {
				delete(r.byTrip, tripID)
			}
		}
		sub.closeLocked()
	}

	tripSubs, ok := r.byTrip[tripID]
	if !ok {
		tripSubs = make(map[*subscription]struct{})
		r.byTrip[tripID] = tripSubs
	}
	tripSubs[sub] = struct{}{}
	return sub
}

func (r *subscriptions) positionSaved(pos model.Position) {
	r.mu.Lock()
	defer r.mu.Unlock()

	tripSubs, ok := r.byTrip[pos.TripID]
	if !ok {
		return
	}

	for sub := range tripSubs {
		select {
		case sub.ch <- pos:
		default:
			sub.overflowed.Store(true)
			sub.closeLocked()
			delete(tripSubs, sub)
		}
	}

	if len(tripSubs) == 0 {
		delete(r.byTrip, pos.TripID)
	}
}

func (r *subscriptions) tripFinished(tripID uuid.UUID) {
	r.mu.Lock()
	defer r.mu.Unlock()

	tripSubs, ok := r.byTrip[tripID]
	if !ok {
		return
	}

	for sub := range tripSubs {
		sub.closeLocked()
	}
	delete(r.byTrip, tripID)
}

func (r *subscriptions) close() {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed {
		return
	}

	r.closed = true
	for tripID, tripSubs := range r.byTrip {
		for sub := range tripSubs {
			sub.closeLocked()
		}
		delete(r.byTrip, tripID)
	}
}
