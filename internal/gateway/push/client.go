package push

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/Gtollm/TripGO/internal/config"
	pushv1 "github.com/Gtollm/TripGO/internal/generated/push/v1"
)

var (
	ErrUnavailable       = errors.New("push service unavailable")
	ErrDeadlineExceeded  = errors.New("push service deadline exceeded")
	ErrResourceExhausted = errors.New("push service resource exhausted")
)

type StatusError struct {
	Code    codes.Code
	Message string
}

func (e *StatusError) Error() string {
	if e.Message == "" {
		return fmt.Sprintf("push service returned %s", e.Code)
	}

	return fmt.Sprintf("push service returned %s: %s", e.Code, e.Message)
}

func (e *StatusError) Unwrap() error {
	switch e.Code {
	case codes.Unavailable:
		return ErrUnavailable
	case codes.DeadlineExceeded:
		return ErrDeadlineExceeded
	case codes.ResourceExhausted:
		return ErrResourceExhausted
	default:
		return nil
	}
}

type Client struct {
	conn    *grpc.ClientConn
	client  pushv1.PushServiceClient
	timeout time.Duration
	metrics metrics
}

func New(
	cfg config.PushConfig,
	metrics metrics,
	tracerProvider trace.TracerProvider,
	propagator propagation.TextMapPropagator,
) (*Client, error) {
	otelOpts := []otelgrpc.Option{
		otelgrpc.WithMeterProvider(noop.NewMeterProvider()),
	}
	if tracerProvider != nil {
		otelOpts = append(otelOpts, otelgrpc.WithTracerProvider(tracerProvider))
	}
	if propagator != nil {
		otelOpts = append(otelOpts, otelgrpc.WithPropagators(propagator))
	}

	conn, err := grpc.NewClient(
		cfg.GRPCAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler(otelOpts...)),
	)
	if err != nil {
		return nil, fmt.Errorf("create push grpc client: %w", err)
	}

	return &Client{
		conn:    conn,
		client:  pushv1.NewPushServiceClient(conn),
		timeout: cfg.RequestTimeout,
		metrics: metrics,
	}, nil
}

func (c *Client) RequestPosition(ctx context.Context, tripID, driverID uuid.UUID) error {
	callCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	started := time.Now()
	_, err := c.client.SendPush(callCtx, &pushv1.SendPushRequest{
		RequestId:   uuid.NewString(),
		RecipientId: driverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": tripID.String()},
	})

	if c.metrics != nil {
		c.metrics.ClientCall(ctx, pushv1.PushService_SendPush_FullMethodName, status.Code(err).String(), time.Since(started).Seconds())
	}

	if err == nil {
		return nil
	}

	st, ok := status.FromError(err)
	if ok {
		return &StatusError{Code: st.Code(), Message: st.Message()}
	}

	return fmt.Errorf("send push request: %w", err)
}

func (c *Client) Close() error {
	return c.conn.Close()
}
