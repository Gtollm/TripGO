package convert

import (
	"math"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Gtollm/TripGO/internal/domain/trip"
	tripv1 "github.com/Gtollm/TripGO/internal/generated/trip/v1"
	"github.com/Gtollm/TripGO/internal/model"
)

const reasonRequired = "is required"

func PositionToProto(item model.Position) *tripv1.Position {
	return &tripv1.Position{
		Id:          item.ID,
		TripId:      item.TripID.String(),
		Coordinates: &tripv1.Coordinates{Latitude: new(item.Coordinates.Latitude), Longitude: new(item.Coordinates.Longitude)},
		RecordedAt:  timeToProto(item.RecordedAt),
	}
}

func PositionFromProto(pb *tripv1.Position) (model.Position, error) {
	if pb == nil {
		return model.Position{}, &trip.ValidationError{Field: "position", Reason: reasonRequired}
	}

	tripID, err := ParseTripID(pb.GetTripId())
	if err != nil {
		return model.Position{}, err
	}

	coords, err := coordsFromProto("coordinates", pb.GetCoordinates())
	if err != nil {
		return model.Position{}, err
	}

	return model.Position{
		ID:          pb.GetId(),
		TripID:      tripID,
		Coordinates: coords,
		RecordedAt:  timeFromProto(pb.GetRecordedAt()),
	}, nil
}

func PositionsToProto(items []model.Position) *tripv1.ListPositionsResponse {
	positions := make([]*tripv1.Position, 0, len(items))
	for _, item := range items {
		positions = append(positions, PositionToProto(item))
	}

	return &tripv1.ListPositionsResponse{Positions: positions}
}

func CreateFromProto(req *tripv1.AddPositionRequest) (model.CreatePosition, error) {
	if req == nil {
		return model.CreatePosition{}, &trip.ValidationError{Field: "request", Reason: reasonRequired}
	}

	tripID, err := ParseTripID(req.GetTripId())
	if err != nil {
		return model.CreatePosition{}, err
	}

	coords, err := coordsFromProto("coordinates", req.GetCoordinates())
	if err != nil {
		return model.CreatePosition{}, err
	}

	if req.GetRecordedAt() == nil || !req.GetRecordedAt().IsValid() {
		return model.CreatePosition{}, &trip.ValidationError{Field: "recorded_at", Reason: reasonRequired}
	}

	return model.CreatePosition{
		TripID:      tripID,
		Coordinates: coords,
		RecordedAt:  req.GetRecordedAt().AsTime().UTC(),
	}, nil
}

func ParseTripID(raw string) (uuid.UUID, error) {
	id, err := uuid.Parse(raw)
	if err != nil {
		return uuid.Nil, &trip.ValidationError{Field: "trip_id", Reason: "must be a valid UUID"}
	}

	return id, nil
}

func coordsFromProto(field string, pb *tripv1.Coordinates) (trip.Coordinates, error) {
	if pb == nil || pb.Latitude == nil || pb.Longitude == nil {
		return trip.Coordinates{}, &trip.ValidationError{Field: field, Reason: reasonRequired}
	}

	lat, lon := pb.GetLatitude(), pb.GetLongitude()
	if math.IsNaN(lat) || math.IsInf(lat, 0) || math.IsNaN(lon) || math.IsInf(lon, 0) {
		return trip.Coordinates{}, &trip.ValidationError{Field: field, Reason: "must be finite numbers"}
	}

	return trip.Coordinates{Latitude: lat, Longitude: lon}, nil
}

func timeToProto(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}

	return timestamppb.New(t.UTC())
}

func timeFromProto(ts *timestamppb.Timestamp) time.Time {
	if ts == nil || !ts.IsValid() {
		return time.Time{}
	}

	return ts.AsTime().UTC()
}
