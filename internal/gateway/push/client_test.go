package push_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Gtollm/TripGO/internal/config"
	"github.com/Gtollm/TripGO/internal/gateway/push"
	pushv1 "github.com/Gtollm/TripGO/internal/generated/push/v1"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type fakePushServer struct {
	pushv1.UnimplementedPushServiceServer
	handler func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error)
}

func (s *fakePushServer) SendPush(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	return s.handler(ctx, req)
}

func startPushServer(t *testing.T, fn func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error)) string {
	t.Helper()

	var lc net.ListenConfig
	lis, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	srv := grpc.NewServer()
	pushv1.RegisterPushServiceServer(srv, &fakePushServer{handler: fn})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.GracefulStop()
		_ = lis.Close()
	})

	return lis.Addr().String()
}

func TestRequestPositionSuccess(t *testing.T) {
	t.Parallel()

	type captured struct {
		req         *pushv1.SendPushRequest
		traceparent string
	}

	tripID, driverID := uuid.New(), uuid.New()
	received := make(chan captured, 1)

	addr := startPushServer(t, func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		var tpHeader string
		if vals := md.Get("traceparent"); len(vals) > 0 {
			tpHeader = vals[0]
		}
		received <- captured{req: req, traceparent: tpHeader}
		return &pushv1.SendPushResponse{MessageId: "msg-1", AcceptedAt: timestamppb.Now()}, nil
	})

	ctrl := gomock.NewController(t)
	metrics := NewMockmetrics(ctrl)
	metrics.EXPECT().ClientCall(gomock.Any(), pushv1.PushService_SendPush_FullMethodName, codes.OK.String(), gomock.Any())

	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(tracetest.NewInMemoryExporter()))
	t.Cleanup(func() { require.NoError(t, tp.Shutdown(context.Background())) })

	client, err := push.New(config.PushConfig{GRPCAddr: addr, RequestTimeout: time.Second}, metrics, tp, propagation.TraceContext{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })

	ctx, span := tp.Tracer("test").Start(t.Context(), "root")
	err = client.RequestPosition(ctx, tripID, driverID)
	span.End()

	require.NoError(t, err)
	got := <-received
	require.NotEmpty(t, got.traceparent)
	require.NotEmpty(t, got.req.GetRequestId())
	require.Equal(t, driverID.String(), got.req.GetRecipientId())
	require.Equal(t, pushv1.PushKind_PUSH_KIND_REQUEST_POSITION, got.req.GetKind())
	require.Equal(t, map[string]string{"trip_id": tripID.String()}, got.req.GetData())
}

func TestRequestPositionErrors(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		code   codes.Code
		target error
	}{
		{"unavailable", codes.Unavailable, push.ErrUnavailable},
		{"resource exhausted", codes.ResourceExhausted, push.ErrResourceExhausted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			addr := startPushServer(t, func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
				return nil, status.Error(tc.code, "injected")
			})

			ctrl := gomock.NewController(t)
			metrics := NewMockmetrics(ctrl)
			metrics.EXPECT().ClientCall(gomock.Any(), pushv1.PushService_SendPush_FullMethodName, tc.code.String(), gomock.Any())

			client, err := push.New(config.PushConfig{GRPCAddr: addr, RequestTimeout: time.Second}, metrics, nil, nil)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, client.Close()) })

			require.ErrorIs(t, client.RequestPosition(t.Context(), uuid.New(), uuid.New()), tc.target)
		})
	}

	t.Run("timeout", func(t *testing.T) {
		t.Parallel()

		addr := startPushServer(t, func(ctx context.Context, _ *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
			<-ctx.Done()
			return nil, status.FromContextError(ctx.Err()).Err()
		})

		ctrl := gomock.NewController(t)
		metrics := NewMockmetrics(ctrl)
		metrics.EXPECT().ClientCall(gomock.Any(), pushv1.PushService_SendPush_FullMethodName, codes.DeadlineExceeded.String(), gomock.Any())

		client, err := push.New(config.PushConfig{GRPCAddr: addr, RequestTimeout: 30 * time.Millisecond}, metrics, nil, nil)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, client.Close()) })

		require.ErrorIs(t, client.RequestPosition(t.Context(), uuid.New(), uuid.New()), push.ErrDeadlineExceeded)
	})
}
