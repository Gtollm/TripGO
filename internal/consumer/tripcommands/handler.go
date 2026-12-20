package tripcommands

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/google/uuid"

	"github.com/Gtollm/TripGO/internal/domain/trip"
	"github.com/Gtollm/TripGO/internal/model"
)

const (
	resultOK               = "ok"
	resultDuplicate        = "duplicate"
	resultDLQ              = "dlq"
	reasonValidationFailed = "validation_failed"
	reasonRequired         = "is required"
)

var errDuplicateCommand = errors.New("command already processed")

type coordinatesPayload struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

type commandPayload struct {
	CommandID  string              `json:"command_id"`
	UserID     string              `json:"user_id"`
	DriverID   string              `json:"driver_id"`
	StartPoint *coordinatesPayload `json:"start_point"`
	EndPoint   *coordinatesPayload `json:"end_point"`
	Price      *int64              `json:"price"`
	IssuedAt   *time.Time          `json:"issued_at"`
}

type Handler struct {
	createTrip createTripUseCase
	commands   commandRepository
	tx         txManager
	dlq        dlqPublisher
	metrics    metrics
	logger     *slog.Logger
	now        func() time.Time
}

func New(
	createTrip createTripUseCase,
	commands commandRepository,
	tx txManager,
	dlq dlqPublisher,
	metrics metrics,
	logger *slog.Logger,
	now func() time.Time,
) *Handler {
	if now == nil {
		now = time.Now
	}

	return &Handler{
		createTrip: createTrip,
		commands:   commands,
		tx:         tx,
		dlq:        dlq,
		metrics:    metrics,
		logger:     logger,
		now:        now,
	}
}

func (h *Handler) Handle(ctx context.Context, msg model.BrokerMessage) (string, error) {
	commandID, input, reason, err := decodeCommand(msg.Value)
	if err != nil {
		return reason, err
	}
	if string(msg.Key) != input.DriverID.String() {
		h.logger.WarnContext(ctx, "kafka command key differs from driver_id",
			"command_id", commandID.String(), "driver_id", input.DriverID.String(),
			"key", string(msg.Key), "topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset,
		)
	}

	duplicate := false
	err = h.tx.Do(ctx, func(ctx context.Context) error {
		exists, err := h.commands.Exists(ctx, commandID)
		if err != nil {
			return err
		}

		if exists {
			duplicate = true
			return nil
		}

		created, err := h.createTrip.Run(ctx, input)
		if err != nil {
			return err
		}

		inserted, err := h.commands.MarkProcessed(ctx, commandID, created.Trip.ID, h.now().UTC())
		if err != nil {
			return err
		}

		if !inserted {
			return errDuplicateCommand
		}

		return nil
	})
	if errors.Is(err, trip.ErrDriverBusy) {
		if exists, checkErr := h.commands.Exists(ctx, commandID); checkErr == nil && exists {
			err = errDuplicateCommand
		}
	}
	if errors.Is(err, errDuplicateCommand) {
		duplicate = true
		err = nil
	}

	if err != nil {
		return dlqReason(err), err
	}

	if duplicate {
		h.metrics.CommandConsumed(ctx, resultDuplicate)
		return "", nil
	}

	h.metrics.CommandConsumed(ctx, resultOK)
	return "", nil
}

func (h *Handler) SendToDLQ(ctx context.Context, msg model.BrokerMessage, reason string, cause error) error {
	if err := h.dlq.PublishDLQ(ctx, msg, reason, cause); err != nil {
		h.logger.ErrorContext(ctx, "publish to dlq failed",
			"topic", msg.Topic,
			"partition", msg.Partition,
			"offset", msg.Offset,
			"reason", reason,
			"error", err,
		)
		return fmt.Errorf("publish to dlq: %w", err)
	}

	h.metrics.CommandConsumed(ctx, resultDLQ)
	h.logger.ErrorContext(ctx, "command sent to dlq",
		"topic", msg.Topic,
		"partition", msg.Partition,
		"offset", msg.Offset,
		"reason", reason,
		"error", cause,
	)
	return nil
}

func decodeCommand(raw []byte) (uuid.UUID, model.CreateTrip, string, error) {
	var payload commandPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return uuid.Nil, model.CreateTrip{}, "invalid_json", fmt.Errorf("unmarshal command: %w", err)
	}

	commandID, err := parseRequiredUUID("command_id", payload.CommandID)
	if err != nil {
		return uuid.Nil, model.CreateTrip{}, reasonValidationFailed, err
	}

	userID, err := parseRequiredUUID("user_id", payload.UserID)
	if err != nil {
		return uuid.Nil, model.CreateTrip{}, reasonValidationFailed, err
	}

	driverID, err := parseRequiredUUID("driver_id", payload.DriverID)
	if err != nil {
		return uuid.Nil, model.CreateTrip{}, reasonValidationFailed, err
	}

	start, err := parseCoords("start_point", payload.StartPoint)
	if err != nil {
		return uuid.Nil, model.CreateTrip{}, reasonValidationFailed, err
	}

	end, err := parseCoords("end_point", payload.EndPoint)
	if err != nil {
		return uuid.Nil, model.CreateTrip{}, reasonValidationFailed, err
	}

	if payload.Price == nil {
		return uuid.Nil, model.CreateTrip{}, reasonValidationFailed, &trip.ValidationError{Field: "price", Reason: reasonRequired}
	}

	if payload.IssuedAt == nil || payload.IssuedAt.IsZero() {
		return uuid.Nil, model.CreateTrip{}, reasonValidationFailed, &trip.ValidationError{Field: "issued_at", Reason: reasonRequired}
	}

	return commandID, model.CreateTrip{
		UserID:   userID,
		DriverID: driverID,
		Start:    start,
		End:      end,
		Price:    *payload.Price,
	}, "", nil
}

func parseRequiredUUID(field, raw string) (uuid.UUID, error) {
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, &trip.ValidationError{Field: field, Reason: "must be a valid UUID"}
	}

	return id, nil
}

func parseCoords(field string, p *coordinatesPayload) (trip.Coordinates, error) {
	if p == nil || p.Latitude == nil || p.Longitude == nil {
		return trip.Coordinates{}, &trip.ValidationError{Field: field, Reason: reasonRequired}
	}

	lat, lon := *p.Latitude, *p.Longitude
	if math.IsNaN(lat) || math.IsInf(lat, 0) || math.IsNaN(lon) || math.IsInf(lon, 0) {
		return trip.Coordinates{}, &trip.ValidationError{Field: field, Reason: "must be finite numbers"}
	}

	return trip.Coordinates{Latitude: lat, Longitude: lon}, nil
}

func dlqReason(err error) string {
	var invalid *trip.ValidationError
	switch {
	case errors.As(err, &invalid):
		return reasonValidationFailed
	case errors.Is(err, trip.ErrDriverBusy):
		return "driver_busy"
	default:
		return "processing_failed"
	}
}
