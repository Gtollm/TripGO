package convert_test

import (
	"math"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Gtollm/TripGO/internal/domain/trip"
	tripv1 "github.com/Gtollm/TripGO/internal/generated/trip/v1"
	"github.com/Gtollm/TripGO/internal/grpc/position/convert"
	"github.com/Gtollm/TripGO/internal/model"
)

func TestPositionRoundTripAndEdgeCases(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 9, 1, 12, 5, 0, 0, time.UTC)
	pos := model.Position{
		ID:          42,
		TripID:      uuid.New(),
		Coordinates: trip.Coordinates{Latitude: 59.935, Longitude: 30.335},
		RecordedAt:  now,
	}

	pb := convert.PositionToProto(pos)
	got, err := convert.PositionFromProto(pb)
	require.NoError(t, err)
	require.Equal(t, pos, got)

	zeroPos := pos
	zeroPos.RecordedAt = time.Time{}
	pbZero := convert.PositionToProto(zeroPos)
	require.Nil(t, pbZero.GetRecordedAt())
	gotZero, err := convert.PositionFromProto(pbZero)
	require.NoError(t, err)
	require.True(t, gotZero.RecordedAt.IsZero())

	listResp := convert.PositionsToProto([]model.Position{pos})
	require.Len(t, listResp.GetPositions(), 1)

	var validationErr *trip.ValidationError
	_, err = convert.PositionFromProto(nil)
	require.ErrorAs(t, err, &validationErr)

	_, err = convert.CreateFromProto(nil)
	require.ErrorAs(t, err, &validationErr)

	_, err = convert.CreateFromProto(&tripv1.AddPositionRequest{
		TripId:      uuid.NewString(),
		Coordinates: &tripv1.Coordinates{Latitude: new(math.NaN()), Longitude: new(30.0)},
		RecordedAt:  timestamppb.New(now),
	})
	require.ErrorAs(t, err, &validationErr)

	_, err = convert.CreateFromProto(&tripv1.AddPositionRequest{
		TripId:      uuid.NewString(),
		Coordinates: &tripv1.Coordinates{Latitude: new(59.0), Longitude: new(30.0)},
	})
	require.ErrorAs(t, err, &validationErr)

	addReq, err := convert.CreateFromProto(&tripv1.AddPositionRequest{
		TripId:      pos.TripID.String(),
		Coordinates: &tripv1.Coordinates{Latitude: new(59.935), Longitude: new(30.335)},
		RecordedAt:  timestamppb.New(now),
	})
	require.NoError(t, err)
	require.Equal(t, pos.TripID, addReq.TripID)
	require.Equal(t, now, addReq.RecordedAt)

	_, err = convert.ParseTripID("not-a-uuid")
	require.ErrorAs(t, err, &validationErr)
}
