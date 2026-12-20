package convert_test

import (
	"math"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/Gtollm/TripGO/internal/domain/trip"
	tripv1 "github.com/Gtollm/TripGO/internal/generated/trip/v1"
	"github.com/Gtollm/TripGO/internal/grpc/trip/convert"
	"github.com/Gtollm/TripGO/internal/model"
)

func TestTripRoundTripAndEdgeCases(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)
	fin := now.Add(15 * time.Minute)
	lastPos := now.Add(10 * time.Minute)
	src := model.Trip{
		ID:             uuid.New(),
		UserID:         uuid.New(),
		DriverID:       uuid.New(),
		Start:          trip.Coordinates{Latitude: 59.93, Longitude: 30.31},
		End:            trip.Coordinates{Latitude: 59.95, Longitude: 30.35},
		Price:          1450,
		Status:         trip.StatusCOMPLETED,
		StartedAt:      now,
		FinishedAt:     &fin,
		LastPositionAt: &lastPos,
	}

	pb, err := convert.TripToProto(src)
	require.NoError(t, err)
	got, err := convert.TripFromProto(pb)
	require.NoError(t, err)
	require.Equal(t, src, got)

	zeroTime := time.Time{}
	active := src
	active.Status = trip.StatusACTIVE
	active.StartedAt = time.Time{}
	active.FinishedAt = &zeroTime
	active.LastPositionAt = nil

	pbActive, err := convert.TripToProto(active)
	require.NoError(t, err)
	require.Nil(t, pbActive.GetStartedAt())
	require.Nil(t, pbActive.GetFinishedAt())
	require.Nil(t, pbActive.GetLastPositionAt())

	gotActive, err := convert.TripFromProto(pbActive)
	require.NoError(t, err)
	require.True(t, gotActive.StartedAt.IsZero())
	require.Nil(t, gotActive.FinishedAt)
	require.Nil(t, gotActive.LastPositionAt)

	_, err = convert.TripToProto(model.Trip{Status: trip.StatusNONE})
	require.Error(t, err)

	_, err = convert.TripFromProto(nil)
	var validationErr *trip.ValidationError
	require.ErrorAs(t, err, &validationErr)

	pbActive.Status = tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED
	_, err = convert.TripFromProto(pbActive)
	require.ErrorAs(t, err, &validationErr)
}

func TestCreateTripAndIDConversion(t *testing.T) {
	t.Parallel()

	var validationErr *trip.ValidationError
	_, err := convert.CreateTripFromProto(nil)
	require.ErrorAs(t, err, &validationErr)

	_, err = convert.CreateTripFromProto(&tripv1.CreateTripRequest{
		UserId:     uuid.NewString(),
		DriverId:   uuid.NewString(),
		StartPoint: &tripv1.Coordinates{Latitude: new(math.NaN()), Longitude: new(30.0)},
		EndPoint:   &tripv1.Coordinates{Latitude: new(59.0), Longitude: new(30.0)},
		Price:      new(int64),
	})
	require.ErrorAs(t, err, &validationErr)

	userID := uuid.New()
	driverID := uuid.New()
	req, err := convert.CreateTripFromProto(&tripv1.CreateTripRequest{
		UserId:     userID.String(),
		DriverId:   driverID.String(),
		StartPoint: &tripv1.Coordinates{Latitude: new(59.93), Longitude: new(30.31)},
		EndPoint:   &tripv1.Coordinates{Latitude: new(59.95), Longitude: new(30.35)},
		Price:      new(int64(1200)),
	})
	require.NoError(t, err)
	require.Equal(t, userID, req.UserID)
	require.Equal(t, driverID, req.DriverID)
	require.EqualValues(t, 1200, req.Price)

	_, err = convert.ParseTripID("not-a-uuid")
	require.ErrorAs(t, err, &validationErr)
}
