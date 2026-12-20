package finish

import (
	"context"

	tripv1 "github.com/Gtollm/TripGO/internal/generated/trip/v1"
	"github.com/Gtollm/TripGO/internal/grpc/domainerror"
	"github.com/Gtollm/TripGO/internal/grpc/trip/convert"
	"github.com/Gtollm/TripGO/internal/model"
)

type Handler struct {
	useCase useCase
}

func New(useCase useCase) *Handler {
	return &Handler{useCase: useCase}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	id, err := convert.ParseTripID(req.GetTripId())
	if err != nil {
		return nil, domainerror.ToStatus(err)
	}

	finished, err := h.useCase.Run(ctx, model.FinishTrip{ID: id})
	if err != nil {
		return nil, domainerror.ToStatus(err)
	}

	resp, err := convert.TripToProto(finished.Trip)
	if err != nil {
		return nil, domainerror.ToStatus(err)
	}

	return resp, nil
}
