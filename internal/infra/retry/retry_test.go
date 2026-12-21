package retry

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/goleak"

	"github.com/Gtollm/TripGO/internal/config"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestBackoff(t *testing.T) {
	t.Parallel()

	p := Policy{RetryConfig: config.RetryConfig{
		Initial: 100 * time.Millisecond, Multiplier: 2, Max: time.Second, Jitter: 0.2,
	}}
	checkDelay := func(t *testing.T, attempt int, want time.Duration) {
		t.Helper()
		require.Equal(t, want, p.delay(attempt, 0.5))
		require.Equal(t, want*8/10, p.delay(attempt, 0))
		require.Equal(t, min(want*12/10, p.Max), p.delay(attempt, 1))
	}

	t.Run("exponential growth with jitter", func(t *testing.T) {
		t.Parallel()

		checkDelay(t, 0, 100*time.Millisecond)
		checkDelay(t, 1, 200*time.Millisecond)
		checkDelay(t, 2, 400*time.Millisecond)
		checkDelay(t, 3, 800*time.Millisecond)
	})

	t.Run("max delay with jitter", func(t *testing.T) {
		t.Parallel()

		checkDelay(t, 4, time.Second)
		checkDelay(t, 5, time.Second)
	})
}

func TestRetry(t *testing.T) {
	t.Parallel()

	cfg := config.RetryConfig{MaxAttempts: 3, Initial: time.Second, Multiplier: 2, Max: 2 * time.Second}
	p, err := New(cfg, noop.NewMeterProvider().Meter("test"), slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	failure := errors.New("failure")

	checkRetry := func(t *testing.T, decision Decision, attempts int, elapsed time.Duration) {
		t.Helper()
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			start := time.Now()
			calls := 0
			err := p.Do(ctx, "test", func() (Decision, error) {
				calls++
				return decision, failure
			})
			require.ErrorIs(t, err, failure)
			require.Equal(t, attempts, calls)
			require.Equal(t, elapsed, time.Since(start))
		})
	}

	t.Run("permanent error", func(t *testing.T) {
		t.Parallel()

		checkRetry(t, Decision{}, 1, 0)
	})

	t.Run("temporary error", func(t *testing.T) {
		t.Parallel()

		checkRetry(t, Decision{Retry: true}, 3, 3*time.Second)
	})

	t.Run("retry after respects deadline", func(t *testing.T) {
		t.Parallel()

		after := 4 * time.Second
		checkRetry(t, Decision{Retry: true, After: &after}, 2, after)
	})

	t.Run("cancel during backoff", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() {
				done <- p.Do(ctx, "test", func() (Decision, error) { return Decision{Retry: true}, failure })
			}()
			synctest.Wait()
			cancel()
			require.ErrorIs(t, <-done, context.Canceled)
		})
	})
}
