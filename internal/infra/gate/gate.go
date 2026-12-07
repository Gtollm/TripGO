package gate

import (
	"context"
	"sync"
)

type Gate[K comparable] struct {
	busy sync.Map
}

func (g *Gate[K]) Do(ctx context.Context, key K, fn func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	done := make(chan struct{})
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		previous, busy := g.busy.LoadOrStore(key, done)
		if !busy {
			defer func() {
				g.busy.Delete(key)
				close(done)
			}()
			return fn()
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-previous.(chan struct{}):
		}
	}
}
