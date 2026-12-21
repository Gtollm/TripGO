package push

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/Gtollm/TripGO/internal/config"
)

const (
	closed   = "closed"
	open     = "open"
	halfOpen = "half-open"
)

type guard struct {
	mu         sync.Mutex
	cfg        config.PushConfig
	metrics    metrics
	tokens     float64
	last       time.Time
	state      string
	until      time.Time
	generation uint64
	count      int
	probing    bool
}

func newGuard(cfg config.PushConfig, metrics metrics) guard {
	return guard{cfg: cfg, metrics: metrics, tokens: float64(cfg.RateLimitBurst), last: time.Now(), state: closed}
}

func (g *guard) acquire(ctx context.Context) (uint64, error) {
	g.mu.Lock()
	defer g.mu.Unlock()

	now := time.Now()
	if g.state == open {
		if now.Before(g.until) {
			return 0, ErrCircuitOpen
		}
		g.transition(ctx, halfOpen)
	}
	if g.probing {
		return 0, ErrCircuitOpen
	}

	g.tokens = min(float64(g.cfg.RateLimitBurst), g.tokens+now.Sub(g.last).Seconds()*float64(g.cfg.RateLimitRPS))
	g.last = now
	if g.tokens < 1 {
		g.metrics.RateLimit(ctx, "throttled")
		return 0, ErrRateLimited
	}
	g.tokens--
	g.metrics.RateLimit(ctx, "allowed")
	g.probing = g.state == halfOpen
	return g.generation, nil
}

func (g *guard) finish(ctx context.Context, generation uint64, success, temporary bool) bool {
	g.mu.Lock()
	defer g.mu.Unlock()

	if generation != g.generation {
		return false
	}
	g.probing = false
	switch {
	case success && g.state == halfOpen:
		g.count++
		if g.count >= g.cfg.BreakerSuccessThreshold {
			g.transition(ctx, closed)
		}
	case success:
		g.count = 0
	case temporary && !errors.Is(ctx.Err(), context.Canceled):
		g.count++
		if g.state == halfOpen || g.count >= g.cfg.BreakerFailureThreshold {
			g.until = time.Now().Add(g.cfg.BreakerOpenTimeout)
			g.transition(ctx, open)
		}
	}
	return g.state == closed
}

func (g *guard) transition(ctx context.Context, to string) {
	g.metrics.Transition(ctx, g.state, to)
	g.state = to
	g.generation++
	g.count = 0
}
