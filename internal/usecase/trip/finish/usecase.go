package finish

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/Gtollm/TripGO/internal/domain/trip"
	"github.com/Gtollm/TripGO/internal/model"
)

type UseCase struct {
	trips    tripRepository
	tx       txManager
	order    tripOrder
	events   eventPublisher
	observer tripFinishObserver
	metrics  metrics
	logger   *slog.Logger
	now      func() time.Time
}

func New(
	trips tripRepository,
	tx txManager,
	order tripOrder,
	events eventPublisher,
	observer tripFinishObserver,
	metrics metrics,
	logger *slog.Logger,
	now func() time.Time,
) *UseCase {
	return &UseCase{
		trips:    trips,
		tx:       tx,
		order:    order,
		events:   events,
		observer: observer,
		metrics:  metrics,
		logger:   logger,
		now:      now,
	}
}

func (u *UseCase) Run(ctx context.Context, input model.FinishTrip) (model.FinishTripResult, error) {
	var finished model.Trip
	finish := func(ctx context.Context) error {
		stored, err := u.trips.GetForUpdate(ctx, input.ID)
		if err != nil {
			return err
		}

		found := trip.Trip(stored)
		change, err := found.Finish(u.now().Truncate(time.Microsecond))
		if err != nil {
			return err
		}

		if err := u.trips.UpdateStatus(ctx, model.Trip(found), model.Transition(change)); err != nil {
			return err
		}

		finished = model.Trip(found)
		return nil
	}

	err := u.order.Do(ctx, input.ID, func() error {
		if err := u.tx.Do(ctx, finish); err != nil {
			return err
		}
		if u.observer != nil {
			u.observer.TripFinished(finished.ID)
		}
		return nil
	})
	if err != nil {
		return model.FinishTripResult{}, fmt.Errorf("finish trip: %w", err)
	}

	if u.events != nil {
		if err := u.events.PublishTripCompleted(ctx, finished); err != nil {
			u.logger.ErrorContext(ctx, "publish trip completed event failed", "trip_id", finished.ID.String(), "error", err)
		}
	}

	u.metrics.Completed(ctx)
	u.logger.InfoContext(ctx, "trip completed", "trip_id", finished.ID.String())
	return model.FinishTripResult{Trip: finished}, nil
}
