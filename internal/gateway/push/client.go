package push

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/Gtollm/TripGO/internal/config"
	pushv1 "github.com/Gtollm/TripGO/internal/generated/push/v1"
	"github.com/Gtollm/TripGO/internal/infra/retry"
)

var (
	ErrUnavailable       = errors.New("push service unavailable")
	ErrDeadlineExceeded  = errors.New("push service deadline exceeded")
	ErrResourceExhausted = errors.New("push service resource exhausted")
	ErrRateLimited       = errors.New("push rate limit exceeded")
	ErrCircuitOpen       = errors.New("push circuit open")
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
	guard   guard
	retry   retry.Policy
}

func New(
	cfg config.PushConfig,
	policy retry.Policy,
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
		grpc.WithDisableRetry(),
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
		guard:   newGuard(cfg, metrics),
		retry:   policy,
	}, nil
}

func (c *Client) RequestPosition(ctx context.Context, tripID, driverID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	req := &pushv1.SendPushRequest{
		RequestId:   uuid.NewString(),
		RecipientId: driverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": tripID.String()},
	}

	return c.retry.Do(ctx, "push", func() (retry.Decision, error) {
		generation, err := c.guard.acquire(ctx)
		if err != nil {
			return retry.Decision{}, err
		}

		decision, err := c.send(ctx, req)
		allowed := c.guard.finish(ctx, generation, err == nil, decision.Retry)
		decision.Retry = decision.Retry && allowed
		return decision, err
	})
}

func (c *Client) send(ctx context.Context, req *pushv1.SendPushRequest) (retry.Decision, error) {
	var header, trailer metadata.MD
	started := time.Now()
	_, err := c.client.SendPush(ctx, req, grpc.Header(&header), grpc.Trailer(&trailer))

	st, ok := status.FromError(err)
	code := st.Code()
	c.metrics.ClientCall(ctx, pushv1.PushService_SendPush_FullMethodName, code.String(), time.Since(started).Seconds())

	if err == nil {
		return retry.Decision{}, nil
	}
	if !ok {
		return retry.Decision{}, fmt.Errorf("send push request: %w", err)
	}

	return retryDecision(code, header, trailer), &StatusError{Code: code, Message: st.Message()}
}

func retryDecision(code codes.Code, header, trailer metadata.MD) retry.Decision {
	switch code {
	case codes.Unavailable, codes.DeadlineExceeded:
		return retry.Decision{Retry: true}
	case codes.ResourceExhausted:
		return retry.Decision{Retry: true, After: retryAfter(header, trailer)}
	default:
		return retry.Decision{}
	}
}

func retryAfter(headers ...metadata.MD) *time.Duration {
	for _, md := range headers {
		for _, raw := range md.Get("retry-after") {
			if seconds, err := strconv.ParseUint(raw, 10, 32); err == nil {
				delay := time.Duration(seconds) * time.Second
				return &delay
			}
			if at, err := http.ParseTime(raw); err == nil {
				delay := max(time.Until(at), 0)
				return &delay
			}
		}
	}
	return nil
}

func (c *Client) Close() error {
	return c.conn.Close()
}
