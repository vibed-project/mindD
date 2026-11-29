package client

import (
	"context"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/vibed-project/mindD/pkg/client/wire"
)

type callTokenKey struct{}

// WithCallToken returns a context whose calls use token instead of the client's
// TokenSource.
//
// An empty token fails the call with Unauthenticated. It never falls back to the
// source, so a service that forwards its caller's token cannot answer with its
// own rights when the caller sent none.
func WithCallToken(ctx context.Context, token string) context.Context {
	return context.WithValue(ctx, callTokenKey{}, token)
}

// withCapability puts the call's token in the outgoing metadata, replacing any
// capability header already there. With neither a per-call token nor a source it
// leaves the context alone: the server decides whether the method needs a token.
func withCapability(ctx context.Context, src TokenSource) (context.Context, error) {
	token, perCall := ctx.Value(callTokenKey{}).(string)
	switch {
	case perCall:
	case src != nil:
		var err error
		if token, err = src.Token(ctx); err != nil {
			return nil, status.Errorf(codes.Unauthenticated, "client: token source: %v", err)
		}
	default:
		return ctx, nil
	}
	if token = strings.TrimSpace(token); token == "" {
		return nil, status.Error(codes.Unauthenticated, "client: empty capability token")
	}
	md, _ := metadata.FromOutgoingContext(ctx)
	md = md.Copy()
	md.Set(wire.CapabilityHeader, "Bearer "+token)
	return metadata.NewOutgoingContext(ctx, md), nil
}

func authUnary(src TokenSource) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		ctx, err := withCapability(ctx, src)
		if err != nil {
			return err
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

func authStream(src TokenSource) grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		ctx, err := withCapability(ctx, src)
		if err != nil {
			return nil, err
		}
		return streamer(ctx, desc, cc, method, opts...)
	}
}

func timeoutUnary(d time.Duration) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if _, ok := ctx.Deadline(); !ok {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, d)
			defer cancel()
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}
