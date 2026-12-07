package domainerror

import (
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Gtollm/TripGO/internal/domain/trip"
)

var ErrInvalidRequest = errors.New("request validation failed")

type internalStatusError struct {
	st    *status.Status
	cause error
}

func (e *internalStatusError) Error() string {
	return e.st.Err().Error()
}

func (e *internalStatusError) GRPCStatus() *status.Status {
	return e.st
}

func (e *internalStatusError) Unwrap() error {
	return e.cause
}

func ToStatus(err error) error {
	if err == nil {
		return nil
	}

	var invalid *trip.ValidationError
	switch {
	case errors.As(err, &invalid):
		return status.Error(codes.InvalidArgument, invalid.Error())
	case errors.Is(err, ErrInvalidRequest):
		return status.Error(codes.InvalidArgument, "request validation failed")
	case errors.Is(err, trip.ErrTripNotFound):
		return status.Error(codes.NotFound, "trip not found")
	case errors.Is(err, trip.ErrTripCompleted):
		return status.Error(codes.FailedPrecondition, "trip already completed")
	case errors.Is(err, trip.ErrDriverBusy):
		return status.Error(codes.AlreadyExists, "driver already has an active trip")
	default:
		return &internalStatusError{
			st:    status.New(codes.Internal, "internal server error"),
			cause: err,
		}
	}
}
