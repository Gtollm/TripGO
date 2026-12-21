package push

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/Gtollm/TripGO/internal/config"
	"github.com/Gtollm/TripGO/internal/infra/telemetry"
)

func testGuard(t *testing.T, burst int) *guard {
	t.Helper()

	m, err := telemetry.NewRPCClientMetrics(noop.NewMeterProvider().Meter("test"))
	require.NoError(t, err)
	g := newGuard(config.PushConfig{
		RateLimitRPS: 10, RateLimitBurst: burst,
		BreakerFailureThreshold: 2, BreakerOpenTimeout: time.Second, BreakerSuccessThreshold: 2,
	}, m)
	return &g
}

func mustAcquire(t *testing.T, g *guard) uint64 {
	t.Helper()

	generation, err := g.acquire(t.Context())
	require.NoError(t, err)
	return generation
}

func TestTokenBucket(t *testing.T) {
	t.Parallel()

	t.Run("burst", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			g := testGuard(t, 3)
			<-time.After(time.Hour)
			for range 3 {
				mustAcquire(t, g)
			}
			_, err := g.acquire(t.Context())
			require.ErrorIs(t, err, ErrRateLimited)
		})
	})

	t.Run("refill", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			g := testGuard(t, 1)
			mustAcquire(t, g)
			for range 10 {
				<-time.After(50 * time.Millisecond)
				_, err := g.acquire(t.Context())
				require.ErrorIs(t, err, ErrRateLimited)
				<-time.After(50 * time.Millisecond)
				mustAcquire(t, g)
			}
		})
	})

	t.Run("concurrent access", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			g := testGuard(t, 3)
			var allowed atomic.Int32
			var wg sync.WaitGroup
			for range 100 {
				wg.Go(func() {
					if _, err := g.acquire(t.Context()); err == nil {
						allowed.Add(1)
					}
				})
			}
			wg.Wait()
			require.EqualValues(t, 3, allowed.Load())
		})
	})
}

func TestCircuitBreaker(t *testing.T) {
	t.Parallel()

	openBreaker := func(t *testing.T, g *guard) {
		t.Helper()

		require.True(t, g.finish(t.Context(), mustAcquire(t, g), false, true))
		require.False(t, g.finish(t.Context(), mustAcquire(t, g), false, true))
		require.Equal(t, open, g.state)
	}

	t.Run("full lifecycle", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			g := testGuard(t, 10)
			require.Equal(t, closed, g.state)
			openBreaker(t, g)

			<-time.After(time.Second - time.Nanosecond)
			_, err := g.acquire(t.Context())
			require.ErrorIs(t, err, ErrCircuitOpen)

			<-time.After(time.Nanosecond)
			g.finish(t.Context(), mustAcquire(t, g), true, false)
			require.Equal(t, halfOpen, g.state)
			g.finish(t.Context(), mustAcquire(t, g), true, false)
			require.Equal(t, closed, g.state)
		})
	})

	t.Run("failed probe reopens breaker", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			g := testGuard(t, 10)
			openBreaker(t, g)
			<-time.After(time.Second)

			probe := mustAcquire(t, g)
			require.Equal(t, halfOpen, g.state)
			require.False(t, g.finish(t.Context(), probe, false, true))
			require.Equal(t, open, g.state)
			_, err := g.acquire(t.Context())
			require.ErrorIs(t, err, ErrCircuitOpen)
		})
	})

	t.Run("late response is ignored", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			g := testGuard(t, 10)
			late := mustAcquire(t, g)
			openBreaker(t, g)
			<-time.After(time.Second)

			probe := mustAcquire(t, g)
			g.finish(t.Context(), late, true, false)
			_, err := g.acquire(t.Context())
			require.ErrorIs(t, err, ErrCircuitOpen)
			g.finish(t.Context(), probe, true, false)
			require.Equal(t, halfOpen, g.state)
		})
	})

	t.Run("canceled request is ignored", func(t *testing.T) {
		t.Parallel()

		g := testGuard(t, 10)
		ctx, cancel := context.WithCancel(t.Context())
		generation := mustAcquire(t, g)
		cancel()
		g.finish(ctx, generation, false, true)
		require.Zero(t, g.count)
	})

	t.Run("timeout counts as failure", func(t *testing.T) {
		t.Parallel()

		g := testGuard(t, 10)
		generation := mustAcquire(t, g)
		ctx, cancel := context.WithTimeout(t.Context(), 0)
		defer cancel()
		g.finish(ctx, generation, false, true)
		require.Equal(t, 1, g.count)
	})
}
