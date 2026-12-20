package tripcommands_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/Gtollm/TripGO/internal/consumer/tripcommands"
	"github.com/Gtollm/TripGO/internal/domain/trip"
	"github.com/Gtollm/TripGO/internal/model"
)

const commandsTopic = "trip.commands.v1"

func validMessage(t *testing.T, commandID, userID, driverID uuid.UUID) model.BrokerMessage {
	t.Helper()

	raw, err := json.Marshal(map[string]any{
		"command_id":  commandID.String(),
		"user_id":     userID.String(),
		"driver_id":   driverID.String(),
		"start_point": map[string]float64{"latitude": 59.9398, "longitude": 30.3146},
		"end_point":   map[string]float64{"latitude": 59.9290, "longitude": 30.3626},
		"price":       1450,
		"issued_at":   "2026-08-24T12:00:00Z",
		"extra_field": "ignored",
	})
	require.NoError(t, err)

	return model.BrokerMessage{
		Topic:     commandsTopic,
		Partition: 1,
		Offset:    5,
		Key:       []byte(driverID.String()),
		Value:     raw,
	}
}

func runTx(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) }

func TestHandlerValidDuplicateAndDLQ(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))

	t.Run("creates trip on valid command", func(t *testing.T) {
		t.Parallel()

		ctrl := gomock.NewController(t)
		createTrip := NewMockcreateTripUseCase(ctrl)
		commands := NewMockcommandRepository(ctrl)
		tx := NewMocktxManager(ctrl)
		dlq := NewMockdlqPublisher(ctrl)
		metrics := NewMockmetrics(ctrl)

		commandID, userID, driverID, tripID := uuid.New(), uuid.New(), uuid.New(), uuid.New()
		msg := validMessage(t, commandID, userID, driverID)

		tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(runTx)
		commands.EXPECT().Exists(gomock.Any(), commandID).Return(false, nil)
		createTrip.EXPECT().Run(gomock.Any(), model.CreateTrip{
			UserID:   userID,
			DriverID: driverID,
			Start:    trip.Coordinates{Latitude: 59.9398, Longitude: 30.3146},
			End:      trip.Coordinates{Latitude: 59.9290, Longitude: 30.3626},
			Price:    1450,
		}).Return(model.CreatedTrip{Trip: model.Trip{ID: tripID}}, nil)
		commands.EXPECT().MarkProcessed(gomock.Any(), commandID, tripID, now).Return(true, nil)
		metrics.EXPECT().CommandConsumed(gomock.Any(), "ok")

		h := tripcommands.New(createTrip, commands, tx, dlq, metrics, logger, func() time.Time { return now })
		_, err := h.Handle(t.Context(), msg)
		require.NoError(t, err)
	})

	t.Run("duplicate command skips trip creation", func(t *testing.T) {
		t.Parallel()

		ctrl := gomock.NewController(t)
		createTrip := NewMockcreateTripUseCase(ctrl)
		commands := NewMockcommandRepository(ctrl)
		tx := NewMocktxManager(ctrl)
		dlq := NewMockdlqPublisher(ctrl)
		metrics := NewMockmetrics(ctrl)

		commandID := uuid.New()
		msg := validMessage(t, commandID, uuid.New(), uuid.New())

		tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(runTx)
		commands.EXPECT().Exists(gomock.Any(), commandID).Return(true, nil)
		metrics.EXPECT().CommandConsumed(gomock.Any(), "duplicate")

		h := tripcommands.New(createTrip, commands, tx, dlq, metrics, logger, func() time.Time { return now })
		_, err := h.Handle(t.Context(), msg)
		require.NoError(t, err)
	})

	t.Run("broken json goes to dlq and does not block next message", func(t *testing.T) {
		t.Parallel()

		ctrl := gomock.NewController(t)
		createTrip := NewMockcreateTripUseCase(ctrl)
		commands := NewMockcommandRepository(ctrl)
		tx := NewMocktxManager(ctrl)
		dlq := NewMockdlqPublisher(ctrl)
		metrics := NewMockmetrics(ctrl)

		broken := model.BrokerMessage{Topic: commandsTopic, Partition: 0, Offset: 1, Value: []byte("{bad")}
		dlq.EXPECT().PublishDLQ(gomock.Any(), broken, "invalid_json", gomock.Any()).Return(nil)
		metrics.EXPECT().CommandConsumed(gomock.Any(), "dlq")

		commandID, userID, driverID, tripID := uuid.New(), uuid.New(), uuid.New(), uuid.New()
		next := validMessage(t, commandID, userID, driverID)
		tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(runTx)
		commands.EXPECT().Exists(gomock.Any(), commandID).Return(false, nil)
		createTrip.EXPECT().Run(gomock.Any(), gomock.Any()).Return(model.CreatedTrip{Trip: model.Trip{ID: tripID}}, nil)
		commands.EXPECT().MarkProcessed(gomock.Any(), commandID, tripID, now).Return(true, nil)
		metrics.EXPECT().CommandConsumed(gomock.Any(), "ok")

		h := tripcommands.New(createTrip, commands, tx, dlq, metrics, logger, func() time.Time { return now })
		reason, err := h.Handle(t.Context(), broken)
		require.Error(t, err)
		require.NoError(t, h.SendToDLQ(t.Context(), broken, reason, err))
		_, err = h.Handle(t.Context(), next)
		require.NoError(t, err)
	})

	t.Run("driver busy conflict goes to dlq", func(t *testing.T) {
		t.Parallel()

		ctrl := gomock.NewController(t)
		createTrip := NewMockcreateTripUseCase(ctrl)
		commands := NewMockcommandRepository(ctrl)
		tx := NewMocktxManager(ctrl)
		dlq := NewMockdlqPublisher(ctrl)
		metrics := NewMockmetrics(ctrl)

		commandID := uuid.New()
		msg := validMessage(t, commandID, uuid.New(), uuid.New())

		tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(runTx)
		commands.EXPECT().Exists(gomock.Any(), commandID).Return(false, nil).Times(2)
		createTrip.EXPECT().Run(gomock.Any(), gomock.Any()).Return(model.CreatedTrip{}, trip.ErrDriverBusy)
		dlq.EXPECT().PublishDLQ(gomock.Any(), msg, "driver_busy", gomock.Any()).Return(nil)
		metrics.EXPECT().CommandConsumed(gomock.Any(), "dlq")

		h := tripcommands.New(createTrip, commands, tx, dlq, metrics, logger, func() time.Time { return now })
		reason, err := h.Handle(t.Context(), msg)
		require.ErrorIs(t, err, trip.ErrDriverBusy)
		require.NoError(t, h.SendToDLQ(t.Context(), msg, reason, err))
	})

	t.Run("dlq publish failure returns error to avoid committing offset", func(t *testing.T) {
		t.Parallel()

		ctrl := gomock.NewController(t)
		dlq := NewMockdlqPublisher(ctrl)
		broken := model.BrokerMessage{Topic: commandsTopic, Value: []byte("{bad")}
		dlq.EXPECT().PublishDLQ(gomock.Any(), broken, "invalid_json", gomock.Any()).Return(errors.New("broker down"))

		h := tripcommands.New(NewMockcreateTripUseCase(ctrl), NewMockcommandRepository(ctrl), NewMocktxManager(ctrl), dlq, NewMockmetrics(ctrl), logger, nil)
		reason, err := h.Handle(t.Context(), broken)
		require.ErrorContains(t, h.SendToDLQ(t.Context(), broken, reason, err), "broker down")
	})
}
