package retry

import (
	"context"
	"crypto/rand"
	"fmt"
	"log/slog"
	"math"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/Gtollm/TripGO/internal/config"
)

type Policy struct {
	config.RetryConfig
	logger   *slog.Logger
	attempts metric.Int64Counter
}

type Decision struct {
	Retry bool
	After *time.Duration
}

func New(cfg config.RetryConfig, meter metric.Meter, logger *slog.Logger) (Policy, error) {
	attempts, err := meter.Int64Counter("tripgo.retry.attempts")
	if err != nil {
		return Policy{}, fmt.Errorf("retry attempts metric: %w", err)
	}

	return Policy{RetryConfig: cfg, logger: logger, attempts: attempts}, nil
}

func (p Policy) Do(ctx context.Context, operation string, call func() (Decision, error)) error {
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		decision, err := call()
		if err == nil {
			p.record(ctx, operation, "success")
			return nil
		}

		if !decision.Retry {
			return err
		}

		delay := p.waitDuration(attempt-1, decision.After)
		deadline, limited := ctx.Deadline()
		if attempt >= p.MaxAttempts || ctx.Err() != nil || (limited && time.Until(deadline) <= delay) {
			p.record(ctx, operation, "exhausted")
			return err
		}

		p.logger.WarnContext(
			ctx, "retry outgoing call", "operation", operation, "attempt", attempt+1, "delay", delay, "error", err,
		)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
			p.record(ctx, operation, "retry")
		}
	}
}

func (p Policy) waitDuration(attempt int, after *time.Duration) time.Duration {
	if after != nil {
		return *after
	}
	var noise [1]byte
	_, _ = rand.Read(noise[:])

	return p.delay(attempt, float64(noise[0])/math.MaxUint8)
}

func (p Policy) delay(attempt int, random float64) time.Duration {
	base := min(float64(p.Max), float64(p.Initial)*math.Pow(p.Multiplier, float64(attempt)))
	delay := base * (1 + p.Jitter*(2*random-1))
	if delay >= float64(p.Max) {
		return p.Max
	}

	return time.Duration(delay)
}

func (p Policy) record(ctx context.Context, operation, outcome string) {
	if p.attempts != nil {
		p.attempts.Add(
			ctx, 1,
			metric.WithAttributes(attribute.String("operation", operation), attribute.String("outcome", outcome)),
		)
	}
}
