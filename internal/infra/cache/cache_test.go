package cache

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/goleak"

	"github.com/Gtollm/TripGO/internal/config"
	"github.com/Gtollm/TripGO/internal/model"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func testCache(t *testing.T, load func(context.Context, uuid.UUID) (model.Trip, error)) *Cache {
	t.Helper()

	c, err := New(config.CacheConfig{Shards: 1, MaxEntries: 2, TTL: time.Minute}, noop.NewMeterProvider().Meter("test"), load)
	require.NoError(t, err)
	return c
}

func TestCache(t *testing.T) {
	t.Parallel()

	setup := func(t *testing.T) (*Cache, func(uuid.UUID) int64) {
		t.Helper()

		var calls int64
		c := testCache(t, func(_ context.Context, id uuid.UUID) (model.Trip, error) {
			calls++
			return model.Trip{ID: id, Price: calls}, nil
		})
		get := func(id uuid.UUID) int64 {
			t.Helper()

			trip, err := c.Get(t.Context(), id)
			require.NoError(t, err)
			require.Equal(t, id, trip.ID)
			return trip.Price
		}
		return c, get
	}

	t.Run("miss then hit", func(t *testing.T) {
		t.Parallel()

		_, get := setup(t)
		id := uuid.New()
		require.EqualValues(t, 1, get(id))
		require.EqualValues(t, 1, get(id))
	})

	t.Run("invalidation", func(t *testing.T) {
		t.Parallel()

		c, get := setup(t)
		id := uuid.New()
		require.EqualValues(t, 1, get(id))
		c.Invalidate(id)
		require.EqualValues(t, 2, get(id))
	})

	t.Run("least recently used entry is evicted", func(t *testing.T) {
		t.Parallel()

		c, get := setup(t)
		a, b, d := uuid.New(), uuid.New(), uuid.New()
		require.EqualValues(t, 1, get(a))
		require.EqualValues(t, 2, get(b))
		require.EqualValues(t, 1, get(a))
		require.EqualValues(t, 3, get(d))
		require.Len(t, c.shards[0].entries, 2)
		require.EqualValues(t, 1, get(a))
		require.EqualValues(t, 4, get(b))
	})

	t.Run("hit does not extend TTL", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			_, get := setup(t)
			id := uuid.New()
			require.EqualValues(t, 1, get(id))
			<-time.After(time.Minute - time.Nanosecond)
			require.EqualValues(t, 1, get(id))
			<-time.After(time.Nanosecond)
			require.EqualValues(t, 2, get(id))
		})
	})

	t.Run("background cleanup", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			c, get := setup(t)
			get(uuid.New())
			require.Len(t, c.shards[0].entries, 1)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			go c.Run(ctx)
			synctest.Wait()
			<-time.After(time.Minute)
			synctest.Wait()
			require.Empty(t, c.shards[0].entries)
		})
	})
}

func TestSingleFlight(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var calls atomic.Int32
		c := testCache(t, func(_ context.Context, id uuid.UUID) (model.Trip, error) {
			calls.Add(1)
			<-release
			return model.Trip{ID: id}, nil
		})
		id := uuid.New()
		results := make(chan model.Trip, 100)
		for range 100 {
			go func() {
				item, err := c.Get(t.Context(), id)
				if err != nil {
					t.Error(err)
				}
				results <- item
			}()
		}
		synctest.Wait()
		close(release)
		for range 100 {
			require.Equal(t, id, (<-results).ID)
		}
		require.EqualValues(t, 1, calls.Load())
	})
}

func TestInvalidateDuringLoad(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var calls atomic.Int64
		c := testCache(t, func(_ context.Context, id uuid.UUID) (model.Trip, error) {
			version := calls.Add(1)
			if version == 1 {
				<-release
			}
			return model.Trip{ID: id, Price: version}, nil
		})
		id := uuid.New()
		go func() {
			if _, err := c.Get(t.Context(), id); err != nil {
				t.Error(err)
			}
		}()
		synctest.Wait()
		c.Invalidate(id)
		got, err := c.Get(t.Context(), id)
		require.NoError(t, err)
		require.EqualValues(t, 2, got.Price)
		close(release)
		synctest.Wait()
		got, err = c.Get(t.Context(), id)
		require.NoError(t, err)
		require.EqualValues(t, 2, got.Price)
	})
}
