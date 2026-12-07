//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=watch_test
package watch

import (
	"context"

	"github.com/Gtollm/TripGO/internal/model"
)

type getTripUseCase interface {
	Run(ctx context.Context, input model.GetTrip) (model.GetTripResult, error)
}
