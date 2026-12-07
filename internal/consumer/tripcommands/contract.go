//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=tripcommands_test
package tripcommands

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/Gtollm/TripGO/internal/model"
)

type createTripUseCase interface {
	Run(ctx context.Context, input model.CreateTrip) (model.CreatedTrip, error)
}

type commandRepository interface {
	Exists(ctx context.Context, commandID uuid.UUID) (bool, error)
	MarkProcessed(ctx context.Context, commandID, tripID uuid.UUID, at time.Time) (bool, error)
}

type txManager interface {
	Do(ctx context.Context, fn func(ctx context.Context) error) error
}

type dlqPublisher interface {
	PublishDLQ(ctx context.Context, msg model.BrokerMessage, reason string, cause error) error
}

type metrics interface {
	CommandConsumed(ctx context.Context, result string)
}
