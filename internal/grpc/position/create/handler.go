package create

import (
	"context"

	tripv1 "github.com/Gtollm/TripGO/internal/generated/trip/v1"
	"github.com/Gtollm/TripGO/internal/grpc/domainerror"
	"github.com/Gtollm/TripGO/internal/grpc/position/convert"
)

type Handler struct {
	useCase useCase
}

func New(useCase useCase) *Handler {
	return &Handler{useCase: useCase}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	input, err := convert.CreateFromProto(req)
	if err != nil {
		return nil, domainerror.ToStatus(err)
	}

	created, err := h.useCase.Run(ctx, input)
	if err != nil {
		return nil, domainerror.ToStatus(err)
	}

	return convert.PositionToProto(created.Position), nil
}
