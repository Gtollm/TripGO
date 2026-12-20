package list

import (
	"context"

	tripv1 "github.com/Gtollm/TripGO/internal/generated/trip/v1"
	"github.com/Gtollm/TripGO/internal/grpc/domainerror"
	"github.com/Gtollm/TripGO/internal/grpc/position/convert"
	"github.com/Gtollm/TripGO/internal/model"
)

type Handler struct {
	useCase useCase
}

func New(useCase useCase) *Handler {
	return &Handler{useCase: useCase}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	id, err := convert.ParseTripID(req.GetTripId())
	if err != nil {
		return nil, domainerror.ToStatus(err)
	}

	listed, err := h.useCase.Run(ctx, model.ListPositions{TripID: id})
	if err != nil {
		return nil, domainerror.ToStatus(err)
	}

	return convert.PositionsToProto(listed.Positions), nil
}
