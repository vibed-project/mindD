package interceptor

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/vibed-project/mindD/internal/auth"
)

// opDurationHistogram builds the mindd.op.duration histogram (seconds)
// from mp, falling back to the global meter provider when mp is nil. It returns
// nil only on construction error, which makes recording a no-op.
func opDurationHistogram(mp metric.MeterProvider) metric.Float64Histogram {
	if mp == nil {
		mp = otel.GetMeterProvider()
	}
	h, err := mp.Meter("mindd/interceptor").Float64Histogram(
		"mindd.op.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Server-side RPC duration by building block and op class (write vs query)."),
	)
	if err != nil {
		return nil
	}
	return h
}

// requestInfo carries what the inner interceptors learn about a call out to
// the observability interceptor. That one runs outside auth, so that it also
// sees rejected calls, and a context only passes values inward.
//
// authenticate writes it before the handler runs and annotate reads it after
// the handler has returned, so it needs no lock.
type requestInfo struct {
	capability *auth.Capability // nil unless the token was verified
}

type requestInfoKey struct{}

func withRequestInfo(ctx context.Context) (context.Context, *requestInfo) {
	info := &requestInfo{}
	return context.WithValue(ctx, requestInfoKey{}, info), info
}

// recordCapability notes the verified caller for the access log and the span.
func recordCapability(ctx context.Context, c *auth.Capability) {
	if info, ok := ctx.Value(requestInfoKey{}).(*requestInfo); ok {
		info.capability = c
	}
}

// observer writes what is known about a finished call to the access log, its
// span and the op-duration metric.
type observer struct {
	log         *slog.Logger
	hist        metric.Float64Histogram
	tenantLabel bool
}

// ObservabilityOption adjusts the observability interceptors.
type ObservabilityOption func(*observer)

// WithTenantLabel adds the caller's tenant to the op-duration metric. Off by
// default: it multiplies the number of series by the number of tenants.
func WithTenantLabel(on bool) ObservabilityOption {
	return func(o *observer) { o.tenantLabel = on }
}

func newObserver(log *slog.Logger, mp metric.MeterProvider, opts []ObservabilityOption) *observer {
	o := &observer{log: log, hist: opDurationHistogram(mp)}
	for _, opt := range opts {
		opt(o)
	}
	return o
}

// ObservabilityUnary records the caller, namespace and op of a call on its
// span and in a structured access log line, plus an op-duration metric split
// by op class (write vs query).
func ObservabilityUnary(log *slog.Logger, mp metric.MeterProvider, opts ...ObservabilityOption) grpc.UnaryServerInterceptor {
	o := newObserver(log, mp, opts)
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		ctx, call := withRequestInfo(ctx)
		resp, err := handler(ctx, req)
		o.annotate(ctx, info.FullMethod, namespaceFromRequest(req), call, time.Since(start), err)
		return resp, err
	}
}

// ObservabilityStream is the streaming-call equivalent of ObservabilityUnary.
// The namespace comes from the stream's first message, so it stays empty when
// the call ends before one was received.
func ObservabilityStream(log *slog.Logger, mp metric.MeterProvider, opts ...ObservabilityOption) grpc.StreamServerInterceptor {
	o := newObserver(log, mp, opts)
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		start := time.Now()
		ctx, call := withRequestInfo(ss.Context())
		obs := &observedStream{ServerStream: ss, ctx: ctx}
		err := handler(srv, obs)
		namespace := ""
		if ns := obs.namespace.Load(); ns != nil {
			namespace = *ns
		}
		o.annotate(ctx, info.FullMethod, namespace, call, time.Since(start), err)
		return err
	}
}

// observedStream notes the namespace in the first message it receives.
type observedStream struct {
	grpc.ServerStream
	ctx context.Context
	// namespace is atomic because a handler may return while a goroutine it
	// started is still in RecvMsg.
	namespace atomic.Pointer[string]
}

func (s *observedStream) Context() context.Context { return s.ctx }

func (s *observedStream) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	if s.namespace.Load() == nil {
		ns := namespaceFromRequest(m)
		s.namespace.Store(&ns)
	}
	return nil
}

// listenerName returns the name a listener gave the call's connection, such
// as the token-only listener of a SPIFFE-mode mindD, or "" when it gave none.
func listenerName(ctx context.Context) string {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return ""
	}
	if l, ok := p.AuthInfo.(interface{ Listener() string }); ok {
		return l.Listener()
	}
	return ""
}

func (o *observer) annotate(ctx context.Context, method, namespace string, call *requestInfo, latency time.Duration, callErr error) {
	level := slog.LevelInfo
	code := "OK"
	if callErr != nil {
		level = slog.LevelWarn
		code = status.Code(callErr).String()
	}
	line := []slog.Attr{
		slog.String("method", method),
		slog.String("code", code),
		slog.Duration("latency", latency),
	}
	spanAttrs := []attribute.KeyValue{attribute.String("mindd.method", method)}
	add := func(name, value string) {
		line = append(line, slog.String(name, value))
		spanAttrs = append(spanAttrs, attribute.String("mindd."+name, value))
	}

	if l := listenerName(ctx); l != "" {
		add("listener", l)
	}
	tenant := ""
	if c := call.capability; c != nil {
		tenant = c.Scope.Tenant
		add("tenant", tenant)
		add("agent", c.Scope.Agent)
		add("subject", c.Subject)
		add("token_id", c.TokenID)
		add("issuer", c.Issuer)
	}
	m, mapped := methodToOp[method]
	if mapped {
		add("block", m.block)
		add("op", string(m.op))
	}
	if namespace != "" {
		add("namespace", namespace)
	}
	trace.SpanFromContext(ctx).SetAttributes(spanAttrs...)
	o.log.LogAttrs(ctx, level, "rpc", line...)

	// Record op.duration only for recognized building-block methods, so metric
	// cardinality stays bounded (health/reflection calls are skipped). op_class
	// reuses the write flag already maintained in methodToOp — the paper's
	// construction-vs-query split (RQ5/F5) for free. Agent, subject and token
	// never become labels.
	if o.hist == nil || !mapped {
		return
	}
	opClass := "query"
	if m.write {
		opClass = "write"
	}
	labels := []attribute.KeyValue{
		attribute.String("block", m.block),
		attribute.String("op", string(m.op)),
		attribute.String("op_class", opClass),
		attribute.String("namespace", namespace),
		attribute.String("code", code),
	}
	if o.tenantLabel {
		labels = append(labels, attribute.String("tenant", tenant))
	}
	o.hist.Record(ctx, latency.Seconds(), metric.WithAttributes(labels...))
}
