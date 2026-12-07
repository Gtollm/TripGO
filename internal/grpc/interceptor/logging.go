package interceptor

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func UnaryLogging(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		started := time.Now()
		resp, err := handler(ctx, req)
		logRPC(ctx, logger, info.FullMethod, started, err)
		return resp, err
	}
}

func StreamLogging(logger *slog.Logger) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		started := time.Now()
		err := handler(srv, ss)
		logRPC(ss.Context(), logger, info.FullMethod, started, err)
		return err
	}
}

func logRPC(ctx context.Context, logger *slog.Logger, method string, started time.Time, err error) {
	code := status.Code(err)
	level := slog.LevelInfo
	attrs := []slog.Attr{
		slog.String("method", method),
		slog.String("grpc_code", code.String()),
		slog.Float64("duration_ms", float64(time.Since(started))/float64(time.Millisecond)),
	}

	if code == codes.Internal || code == codes.Unknown {
		level = slog.LevelError
		if err != nil {
			cause := err
			if unwrapped := errors.Unwrap(err); unwrapped != nil {
				cause = unwrapped
			}
			attrs = append(attrs, slog.Any("error", cause))
		}
	}

	logger.LogAttrs(ctx, level, "grpc request handled", attrs...)
}
