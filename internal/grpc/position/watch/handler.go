package watch

import (
	"context"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Gtollm/TripGO/internal/domain/trip"
	tripv1 "github.com/Gtollm/TripGO/internal/generated/trip/v1"
	"github.com/Gtollm/TripGO/internal/grpc/domainerror"
	"github.com/Gtollm/TripGO/internal/grpc/position/convert"
	"github.com/Gtollm/TripGO/internal/model"
)

type Handler struct {
	getTrip     getTripUseCase
	subs        *subscriptions
	sendTimeout time.Duration
}

func New(getTrip getTripUseCase, bufSize int, sendTimeout time.Duration) *Handler {
	return &Handler{
		getTrip:     getTrip,
		subs:        newSubscriptions(bufSize),
		sendTimeout: sendTimeout,
	}
}

func (h *Handler) PositionSaved(pos model.Position) {
	h.subs.positionSaved(pos)
}

func (h *Handler) TripFinished(tripID uuid.UUID) {
	h.subs.tripFinished(tripID)
}

func (h *Handler) Close() {
	h.subs.close()
}

func (h *Handler) Handle(req *tripv1.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[tripv1.Position]) error {
	tripID, err := convert.ParseTripID(req.GetTripId())
	if err != nil {
		return domainerror.ToStatus(err)
	}

	sub := h.subs.subscribe(tripID)
	defer sub.unsubscribe()

	ctx := stream.Context()
	found, err := h.getTrip.Run(ctx, model.GetTrip{ID: tripID})
	if err != nil {
		return domainerror.ToStatus(err)
	}

	if found.Trip.Status != trip.StatusACTIVE {
		return nil
	}

	sendCh := make(chan *tripv1.Position)
	sendResult := make(chan error, 1)
	go func() {
		for msg := range sendCh {
			err := stream.Send(msg)
			sendResult <- err
			if err != nil {
				return
			}
		}
	}()
	defer close(sendCh)

	for {
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case pos, ok := <-sub.ch:
			if !ok {
				if sub.overflowed.Load() {
					return status.Error(codes.ResourceExhausted, "position stream buffer overflow")
				}
				return nil
			}

			if err := h.sendPosition(ctx, sendCh, sendResult, sub, convert.PositionToProto(pos)); err != nil {
				return err
			}
		}
	}
}

func (h *Handler) sendPosition(
	ctx context.Context,
	sendCh chan<- *tripv1.Position,
	sendResult <-chan error,
	sub *subscription,
	msg *tripv1.Position,
) error {
	sendCh <- msg

	timer := time.NewTimer(h.sendTimeout)
	defer timer.Stop()

	doneCh := sub.done
	for {
		select {
		case err := <-sendResult:
			return err
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-doneCh:
			if sub.overflowed.Load() {
				return status.Error(codes.ResourceExhausted, "position stream buffer overflow")
			}
			doneCh = nil
		case <-timer.C:
			if sub.overflowed.Load() {
				return status.Error(codes.ResourceExhausted, "position stream buffer overflow")
			}
			return status.Error(codes.ResourceExhausted, "position stream send timeout")
		}
	}
}
