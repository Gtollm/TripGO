package gate_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/Gtollm/TripGO/internal/infra/gate"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestGateSerializesSameKey(t *testing.T) {
	t.Parallel()

	var g gate.Gate[uuid.UUID]
	key := uuid.New()
	entered := make(chan struct{})
	release := make(chan struct{})
	var active atomic.Int32
	var maxActive atomic.Int32

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		err := g.Do(t.Context(), key, func() error {
			cur := active.Add(1)
			maxActive.Store(max(maxActive.Load(), cur))
			close(entered)
			<-release
			active.Add(-1)
			return nil
		})
		require.NoError(t, err)
	}()

	<-entered
	secondDone := make(chan struct{})
	go func() {
		defer wg.Done()
		defer close(secondDone)
		err := g.Do(t.Context(), key, func() error {
			cur := active.Add(1)
			maxActive.Store(max(maxActive.Load(), cur))
			active.Add(-1)
			return nil
		})
		require.NoError(t, err)
	}()

	select {
	case <-secondDone:
		t.Fatal("second caller entered before first released")
	case <-time.After(20 * time.Millisecond):
	}

	close(release)
	wg.Wait()
	require.EqualValues(t, 1, maxActive.Load())
}

func TestGateAllowsDifferentKeysInParallel(t *testing.T) {
	t.Parallel()

	var g gate.Gate[uuid.UUID]
	firstEntered := make(chan struct{})
	secondEntered := make(chan struct{})

	done := make(chan error, 1)
	go func() {
		done <- g.Do(t.Context(), uuid.New(), func() error {
			close(firstEntered)
			<-secondEntered
			return nil
		})
	}()

	<-firstEntered
	err := g.Do(t.Context(), uuid.New(), func() error {
		close(secondEntered)
		return nil
	})
	require.NoError(t, err)
	require.NoError(t, <-done)
}

func TestGateContextCanceled(t *testing.T) {
	t.Parallel()

	var g gate.Gate[uuid.UUID]
	key := uuid.New()

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, g.Do(canceled, key, func() error { return nil }), context.Canceled)

	entered := make(chan struct{})
	release := make(chan struct{})
	holderDone := make(chan error, 1)
	go func() {
		holderDone <- g.Do(t.Context(), key, func() error {
			close(entered)
			<-release
			return nil
		})
	}()

	<-entered
	waitCtx, waitCancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer waitCancel()
	require.ErrorIs(t, g.Do(waitCtx, key, func() error { return nil }), context.DeadlineExceeded)

	close(release)
	require.NoError(t, <-holderDone)
}

func TestGateReleasesOnErrorAndPanic(t *testing.T) {
	t.Parallel()

	var g gate.Gate[uuid.UUID]
	key := uuid.New()
	sentinel := errors.New("boom")

	require.ErrorIs(t, g.Do(t.Context(), key, func() error { return sentinel }), sentinel)

	require.Panics(t, func() {
		_ = g.Do(t.Context(), key, func() error { panic("unexpected") })
	})

	require.NoError(t, g.Do(t.Context(), key, func() error { return nil }))
}
