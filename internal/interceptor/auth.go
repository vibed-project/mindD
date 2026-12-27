package interceptor

import (
	"context"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/vibed-project/mindD/internal/auth"
	"github.com/vibed-project/mindD/pkg/client/wire"
)

// CapabilityHeader is the gRPC metadata key carrying the bearer token.
const CapabilityHeader = wire.CapabilityHeader

// AuthUnary builds a unary interceptor that verifies the bearer token in the
// capability header and attaches the parsed Capability to the request context.
func AuthUnary(v auth.TokenVerifier, opts ...AuthOption) grpc.UnaryServerInterceptor {
	o := authOpts(opts)
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		newCtx, err := o.authenticate(ctx, v, info.FullMethod)
		if err != nil {
			return nil, err
		}
		return handler(newCtx, req)
	}
}

// AuthStream is the streaming-call equivalent of AuthUnary.
func AuthStream(v auth.TokenVerifier, opts ...AuthOption) grpc.StreamServerInterceptor {
	o := authOpts(opts)
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		newCtx, err := o.authenticate(ss.Context(), v, info.FullMethod)
		if err != nil {
			return err
		}
		return handler(srv, &wrappedStream{ServerStream: ss, ctx: newCtx})
	}
}

// AuthOption configures AuthUnary and AuthStream.
type AuthOption func(*authOptions)

type authOptions struct {
	peer func(ctx context.Context, method string) *auth.Capability
}

func authOpts(opts []AuthOption) authOptions {
	var o authOptions
	for _, f := range opts {
		f(&o)
	}
	return o
}

// WithPeerCapability lets a call that carries no capability header be
// authorized by its transport peer: f returns the capability of the verified
// peer for the method, or nil. A call with a header is decided by its token
// alone.
func WithPeerCapability(f func(ctx context.Context, method string) *auth.Capability) AuthOption {
	return func(o *authOptions) { o.peer = f }
}

func (o authOptions) authenticate(ctx context.Context, v auth.TokenVerifier, method string) (context.Context, error) {
	if isPublicMethod(method) {
		return ctx, nil
	}
	md, _ := metadata.FromIncomingContext(ctx)
	values := md.Get(CapabilityHeader)
	if len(values) == 0 {
		if o.peer != nil {
			if cap := o.peer(ctx, method); cap != nil && !cap.Expired(time.Now()) {
				recordCapability(ctx, cap)
				return auth.WithCapability(ctx, cap), nil
			}
		}
		if md == nil {
			return nil, status.Error(codes.Unauthenticated, "missing metadata")
		}
		return nil, status.Errorf(codes.Unauthenticated, "missing %s header", CapabilityHeader)
	}
	tok := strings.TrimSpace(values[0])
	if strings.HasPrefix(strings.ToLower(tok), "bearer ") {
		tok = strings.TrimSpace(tok[7:])
	}
	if tok == "" {
		return nil, status.Error(codes.Unauthenticated, "empty bearer token")
	}
	cap, err := v.Verify(ctx, tok)
	if err != nil {
		return nil, status.Errorf(codes.Unauthenticated, "invalid token: %v", err)
	}
	if cap.Expired(time.Now()) {
		return nil, status.Error(codes.Unauthenticated, "token expired")
	}
	recordCapability(ctx, cap)
	return auth.WithCapability(ctx, cap), nil
}

func isPublicMethod(fullMethod string) bool {
	switch {
	case strings.HasPrefix(fullMethod, "/grpc.health."):
		return true
	case strings.HasPrefix(fullMethod, "/grpc.reflection."):
		return true
	}
	return false
}

type wrappedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (w *wrappedStream) Context() context.Context { return w.ctx }
