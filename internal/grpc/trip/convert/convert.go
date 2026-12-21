package convert

import (
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Gtollm/TripGO/internal/domain/trip"
	tripv1 "github.com/Gtollm/TripGO/internal/generated/trip/v1"
	"github.com/Gtollm/TripGO/internal/model"
)

const reasonRequired = "is required"

func TripToProto(item model.Trip) (*tripv1.Trip, error) {
	status, err := statusToProto(item.Status)
	if err != nil {
		return nil, err
	}

	return &tripv1.Trip{
		Id:             item.ID.String(),
		UserId:         item.UserID.String(),
		DriverId:       item.DriverID.String(),
		StartPoint:     coordsToProto(item.Start),
		EndPoint:       coordsToProto(item.End),
		Price:          item.Price,
		Status:         status,
		StartedAt:      timeToProto(item.StartedAt),
		FinishedAt:     timePtrToProto(item.FinishedAt),
		LastPositionAt: timePtrToProto(item.LastPositionAt),
	}, nil
}

func TripFromProto(pb *tripv1.Trip) (model.Trip, error) {
	if pb == nil {
		return model.Trip{}, &trip.ValidationError{Field: "trip", Reason: reasonRequired}
	}

	id, err := parseUUID("id", pb.GetId())
	if err != nil {
		return model.Trip{}, err
	}

	userID, err := parseUUID("user_id", pb.GetUserId())
	if err != nil {
		return model.Trip{}, err
	}

	driverID, err := parseUUID("driver_id", pb.GetDriverId())
	if err != nil {
		return model.Trip{}, err
	}

	start, err := coordsFromProto("start_point", pb.GetStartPoint())
	if err != nil {
		return model.Trip{}, err
	}

	end, err := coordsFromProto("end_point", pb.GetEndPoint())
	if err != nil {
		return model.Trip{}, err
	}

	status, err := statusFromProto(pb.GetStatus())
	if err != nil {
		return model.Trip{}, err
	}

	return model.Trip{
		ID:             id,
		UserID:         userID,
		DriverID:       driverID,
		Start:          start,
		End:            end,
		Price:          pb.GetPrice(),
		Status:         status,
		StartedAt:      timeFromProto(pb.GetStartedAt()),
		FinishedAt:     timePtrFromProto(pb.GetFinishedAt()),
		LastPositionAt: timePtrFromProto(pb.GetLastPositionAt()),
	}, nil
}

func CreateTripFromProto(req *tripv1.CreateTripRequest) (model.CreateTrip, error) {
	if req == nil {
		return model.CreateTrip{}, &trip.ValidationError{Field: "request", Reason: reasonRequired}
	}

	userID, err := parseUUID("user_id", req.GetUserId())
	if err != nil {
		return model.CreateTrip{}, err
	}

	driverID, err := parseUUID("driver_id", req.GetDriverId())
	if err != nil {
		return model.CreateTrip{}, err
	}

	start, err := coordsFromProto("start_point", req.GetStartPoint())
	if err != nil {
		return model.CreateTrip{}, err
	}

	end, err := coordsFromProto("end_point", req.GetEndPoint())
	if err != nil {
		return model.CreateTrip{}, err
	}

	if req.Price == nil {
		return model.CreateTrip{}, &trip.ValidationError{Field: "price", Reason: reasonRequired}
	}

	return model.CreateTrip{
		UserID:   userID,
		DriverID: driverID,
		Start:    start,
		End:      end,
		Price:    req.GetPrice(),
	}, nil
}

func ParseTripID(raw string) (uuid.UUID, error) {
	return parseUUID("trip_id", raw)
}

func parseUUID(field, raw string) (uuid.UUID, error) {
	id, err := uuid.Parse(raw)
	if err != nil {
		return uuid.Nil, &trip.ValidationError{Field: field, Reason: "must be a valid UUID"}
	}

	return id, nil
}

func coordsToProto(c trip.Coordinates) *tripv1.Coordinates {
	return &tripv1.Coordinates{Latitude: new(c.Latitude), Longitude: new(c.Longitude)}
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

func statusToProto(status trip.Status) (tripv1.TripStatus, error) {
	switch status {
	case trip.StatusACTIVE:
		return tripv1.TripStatus_TRIP_STATUS_ACTIVE, nil
	case trip.StatusCOMPLETED:
		return tripv1.TripStatus_TRIP_STATUS_COMPLETED, nil
	default:
		return tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED, fmt.Errorf("unexpected trip status %q", status)
	}
}

func statusFromProto(status tripv1.TripStatus) (trip.Status, error) {
	switch status {
	case tripv1.TripStatus_TRIP_STATUS_ACTIVE:
		return trip.StatusACTIVE, nil
	case tripv1.TripStatus_TRIP_STATUS_COMPLETED:
		return trip.StatusCOMPLETED, nil
	default:
		return trip.StatusNONE, &trip.ValidationError{Field: "status", Reason: "must be specified"}
	}
}

func timeToProto(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}

	return timestamppb.New(t.UTC())
}

func timePtrToProto(t *time.Time) *timestamppb.Timestamp {
	if t == nil || t.IsZero() {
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

func timePtrFromProto(ts *timestamppb.Timestamp) *time.Time {
	if ts == nil || !ts.IsValid() {
		return nil
	}

	v := ts.AsTime().UTC()
	return &v
}
