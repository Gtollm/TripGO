package cache

import (
	"container/list"
	"context"
	"fmt"
	"hash/maphash"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/Gtollm/TripGO/internal/config"
	"github.com/Gtollm/TripGO/internal/model"
)

const (
	reasonTTL  = "ttl"
	reasonSize = "size"
)

type Cache struct {
	shards    []shard
	seed      maphash.Seed
	ttl       time.Duration
	load      func(context.Context, uuid.UUID) (model.Trip, error)
	requests  metric.Int64Counter
	evictions metric.Int64Counter
}

type shard struct {
	mu      sync.Mutex
	entries map[uuid.UUID]*list.Element
	lru     list.List
	limit   int
	flights map[uuid.UUID]*flight
}

type entry struct {
	trip      model.Trip
	expiresAt time.Time
}

type flight struct {
	done     chan struct{}
	trip     model.Trip
	err      error
	canceled bool
}

func New(cfg config.CacheConfig, meter metric.Meter, load func(context.Context, uuid.UUID) (model.Trip, error)) (
	*Cache, error,
) {
	requests, err := meter.Int64Counter("tripgo.cache.requests")
	if err != nil {
		return nil, fmt.Errorf("cache requests metric: %w", err)
	}
	evictions, err := meter.Int64Counter("tripgo.cache.evictions")
	if err != nil {
		return nil, fmt.Errorf("cache evictions metric: %w", err)
	}
	c := &Cache{
		seed: maphash.MakeSeed(), ttl: cfg.TTL, load: load,
		shards: make([]shard, cfg.Shards), requests: requests, evictions: evictions,
	}
	for i := range c.shards {
		s := &c.shards[i]
		s.entries = make(map[uuid.UUID]*list.Element)
		s.flights = make(map[uuid.UUID]*flight)
		s.limit = cfg.MaxEntries / cfg.Shards
		if i < cfg.MaxEntries%cfg.Shards {
			s.limit++
		}
	}
	_, err = meter.Int64ObservableGauge("tripgo.cache.size", metric.WithInt64Callback(c.observeSize))
	if err != nil {
		return nil, fmt.Errorf("cache size metric: %w", err)
	}
	return c, nil
}

func (c *Cache) observeSize(_ context.Context, observer metric.Int64Observer) error {
	var size int64
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		size += int64(len(s.entries))
		s.mu.Unlock()
	}
	observer.Observe(size)
	return nil
}

func (c *Cache) shard(id uuid.UUID) *shard {
	return &c.shards[maphash.Bytes(c.seed, id[:])%uint64(len(c.shards))]
}

func (c *Cache) Get(ctx context.Context, id uuid.UUID) (model.Trip, error) {
	s := c.shard(id)
	for {
		if err := ctx.Err(); err != nil {
			return model.Trip{}, err
		}
		s.mu.Lock()
		if el := s.entries[id]; el != nil {
			item := el.Value.(entry)
			if time.Now().Before(item.expiresAt) {
				s.lru.MoveToFront(el)
				s.mu.Unlock()
				c.requests.Add(ctx, 1, metric.WithAttributes(attribute.String("result", "hit")))
				return item.trip, nil
			}
			c.evict(ctx, s, el, reasonTTL)
		}

		c.requests.Add(ctx, 1, metric.WithAttributes(attribute.String("result", "miss")))
		f := s.flights[id]
		if f == nil {
			f = &flight{done: make(chan struct{})}
			s.flights[id] = f
			s.mu.Unlock()
			c.fill(ctx, s, id, f)
			return f.trip, f.err
		}
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return model.Trip{}, ctx.Err()
		case <-f.done:
			if !f.canceled {
				return f.trip, f.err
			}
		}
	}
}

func (c *Cache) fill(ctx context.Context, s *shard, id uuid.UUID, f *flight) {
	f.trip, f.err = c.load(ctx, id)
	f.canceled = f.err != nil && ctx.Err() != nil
	s.mu.Lock()
	defer s.mu.Unlock()
	defer close(f.done)

	if s.flights[id] != f {
		return
	}
	delete(s.flights, id)

	if f.err != nil {
		return
	}

	if len(s.entries) == s.limit {
		c.evict(ctx, s, s.lru.Back(), reasonSize)
	}

	s.entries[id] = s.lru.PushFront(entry{trip: f.trip, expiresAt: time.Now().Add(c.ttl)})
}

func (c *Cache) Invalidate(id uuid.UUID) {
	s := c.shard(id)
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.flights, id)
	if el := s.entries[id]; el != nil {
		s.lru.Remove(el)
		delete(s.entries, id)
	}
}

func (c *Cache) evict(ctx context.Context, s *shard, el *list.Element, reason string) {
	delete(s.entries, el.Value.(entry).trip.ID)
	s.lru.Remove(el)
	c.evictions.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", reason)))
}

func (c *Cache) Run(ctx context.Context) {
	ticker := time.NewTicker(c.ttl)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			for i := range c.shards {
				s := &c.shards[i]
				s.mu.Lock()
				for _, el := range s.entries {
					if !now.Before(el.Value.(entry).expiresAt) {
						c.evict(ctx, s, el, reasonTTL)
					}
				}
				s.mu.Unlock()
			}
		}
	}
}
