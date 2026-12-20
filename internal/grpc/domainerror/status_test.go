package domainerror_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Gtollm/TripGO/internal/domain/trip"
	"github.com/Gtollm/TripGO/internal/grpc/domainerror"
)

func TestToStatus(t *testing.T) {
	t.Parallel()

	require.NoError(t, domainerror.ToStatus(nil))

	for _, tc := range []struct {
		name string
		err  error
		code codes.Code
		msg  string
	}{
		{
			name: "validation error",
			err:  &trip.ValidationError{Field: "price", Reason: "must be >= 0"},
			code: codes.InvalidArgument,
			msg:  "price: must be >= 0",
		},
		{
			name: "invalid request",
			err:  fmt.Errorf("decode: %w", domainerror.ErrInvalidRequest),
			code: codes.InvalidArgument,
			msg:  "request validation failed",
		},
		{
			name: "not found",
			err:  fmt.Errorf("get trip: %w", trip.ErrTripNotFound),
			code: codes.NotFound,
			msg:  "trip not found",
		},
		{
			name: "completed",
			err:  fmt.Errorf("finish trip: %w", trip.ErrTripCompleted),
			code: codes.FailedPrecondition,
			msg:  "trip already completed",
		},
		{
			name: "driver busy",
			err:  fmt.Errorf("create trip: %w", trip.ErrDriverBusy),
			code: codes.AlreadyExists,
			msg:  "driver already has an active trip",
		},
		{
			name: "internal error hides details",
			err:  errors.New("pq: secret connection string"),
			code: codes.Internal,
			msg:  "internal server error",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			mapped := domainerror.ToStatus(tc.err)
			st, ok := status.FromError(mapped)
			require.True(t, ok)
			require.Equal(t, tc.code, st.Code())
			require.Equal(t, tc.msg, st.Message())
			require.NotContains(t, st.Message(), "secret")
			if tc.code == codes.Internal {
				require.ErrorIs(t, mapped, tc.err)
				require.NotContains(t, mapped.Error(), "secret")
			}
		})
	}
}
