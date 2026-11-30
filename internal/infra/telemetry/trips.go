package telemetry

import (
	"context"
	"fmt"
	"log/slog"

	"go.opentelemetry.io/otel/metric"
)

type TripMetrics struct {
	tripsCreated   metric.Int64Counter
	tripsCompleted metric.Int64Counter
	positionsSaved metric.Int64Counter
	registration   *registrationCloser
	stop           context.CancelFunc
}

func NewTripMetrics(ctx context.Context, meter metric.Meter, trips activeTrips, logger *slog.Logger) (*TripMetrics, error) {
	tripsCreated, err := meter.Int64Counter("tripgo.trips.created", metric.WithUnit("{trip}"))
	if err != nil {
		return nil, fmt.Errorf("created metric: %w", err)
	}

	tripsCompleted, err := meter.Int64Counter("tripgo.trips.completed", metric.WithUnit("{trip}"))
	if err != nil {
		return nil, fmt.Errorf("completed metric: %w", err)
	}

	positionsSaved, err := meter.Int64Counter("tripgo.positions.saved", metric.WithUnit("{position}"))
	if err != nil {
		return nil, fmt.Errorf("positions saved metric: %w", err)
	}

	tripsActive, err := meter.Int64ObservableGauge("tripgo.trips.active", metric.WithUnit("{trip}"))
	if err != nil {
		return nil, fmt.Errorf("active metric: %w", err)
	}

	stopCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
	registration, err := meter.RegisterCallback(func(cbCtx context.Context, observer metric.Observer) error {
		if stopCtx.Err() != nil {
			return nil
		}

		observeCtx, cancel := context.WithCancel(cbCtx)
		defer cancel()
		stopObserve := context.AfterFunc(stopCtx, cancel)
		defer stopObserve()

		count, err := trips.CountActive(observeCtx)
		if err != nil {
			if stopCtx.Err() != nil {
				return nil
			}

			logger.WarnContext(cbCtx, "observe active trips failed", "error", err)
			return nil
		}

		observer.ObserveInt64(tripsActive, count)
		return nil
	}, tripsActive)
	if err != nil {
		stop()
		return nil, fmt.Errorf("register active trips: %w", err)
	}

	return &TripMetrics{
		tripsCreated:   tripsCreated,
		tripsCompleted: tripsCompleted,
		positionsSaved: positionsSaved,
		registration:   newRegistrationCloser(registration),
		stop:           stop,
	}, nil
}

func (m *TripMetrics) Created(ctx context.Context)       { m.tripsCreated.Add(ctx, 1) }
func (m *TripMetrics) Completed(ctx context.Context)     { m.tripsCompleted.Add(ctx, 1) }
func (m *TripMetrics) PositionSaved(ctx context.Context) { m.positionsSaved.Add(ctx, 1) }

func (m *TripMetrics) Close(ctx context.Context) error {
	m.stop()
	return m.registration.Close(ctx)
}
