// Command mindd-context is the serving half of the context plane: one Recall
// call over every kind of memory in mindd, ranked and within a budget. It is a
// client of mindd and holds no credential: each request's own token is sent
// on every read it makes.
//
//	mindd-context --config context.yaml serve
//	mindd-context --config context.yaml validate
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	contextv1 "github.com/vibed-project/mindD/gen/mindd/context/v1"
	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
	"github.com/vibed-project/mindD/internal/config"
	"github.com/vibed-project/mindD/internal/obs"
	planecfg "github.com/vibed-project/mindD/internal/plane/config"
	"github.com/vibed-project/mindD/internal/plane/edge"
	"github.com/vibed-project/mindD/internal/plane/telemetry"
	"github.com/vibed-project/mindD/internal/recall"
	"github.com/vibed-project/mindD/internal/version"
	"github.com/vibed-project/mindD/pkg/client"
	"github.com/vibed-project/mindD/pkg/client/wire"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr, nil)
	stop()
	os.Exit(code)
}

const usage = `usage: mindd-context --config FILE COMMAND

commands:
  serve       serve Recall over gRPC and HTTP until stopped
  validate    check the config
`

// Request bodies over HTTP are small: a query, scopes and a budget.
const maxHTTPBody = 1 << 20

// run is main without the process around it, so that tests can drive it.
// ready, if set, is told the addresses serve listens on.
func run(ctx context.Context, args []string, stdout, stderr io.Writer, ready func(grpcAddr, httpAddr string)) int {
	fs := flag.NewFlagSet("mindd-context", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() { _, _ = fmt.Fprint(stderr, usage) }
	cfgPath := fs.String("config", "", "path to context.yaml")
	showVersion := fs.Bool("version", false, "print the version and exit")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if *showVersion {
		_, _ = fmt.Fprintln(stdout, "mindd-context", version.String())
		return 0
	}
	rest := fs.Args()
	if len(rest) != 1 {
		_, _ = fmt.Fprint(stderr, usage)
		return 2
	}
	if *cfgPath == "" {
		_, _ = fmt.Fprintln(stderr, "mindd-context: --config is required")
		return 2
	}
	var err error
	switch rest[0] {
	case "validate":
		_, err = planecfg.LoadContext(*cfgPath)
		if err == nil {
			_, _ = fmt.Fprintln(stdout, "ok")
		}
	case "serve":
		err = cmdServe(ctx, *cfgPath, ready)
	default:
		_, _ = fmt.Fprintf(stderr, "mindd-context: unknown command %q\n%s", rest[0], usage)
		return 2
	}
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "mindd-context:", err)
		return 1
	}
	return 0
}

// recallConfig turns the file's recall section into the service's.
func recallConfig(r planecfg.Recall) recall.Config {
	c := recall.Config{
		Scopes: recall.Scopes{Semantic: r.Scopes.Semantic, Graph: r.Scopes.Graph, Episodic: r.Scopes.Episodic},
		Budget: recall.Budget{
			MaxItems: r.Budget.MaxItems, MaxTokens: r.Budget.MaxTokens, SemanticK: r.Budget.SemanticK,
			GraphDepth: r.Budget.GraphDepth, GraphNodes: r.Budget.GraphNodes,
			EpisodicEvents: r.Budget.EpisodicEvents, MaxItemTokens: r.Budget.MaxItemTokens,
		},
		LaneTimeout: time.Duration(r.LaneTimeout), RRFK: float64(r.RRFK), MaxPerDocument: r.MaxPerDocument,
		Weights: map[contextv1.Lane]float64{},
	}
	for _, k := range r.Scopes.KV {
		c.Scopes.KV = append(c.Scopes.KV, recall.KVKeys{Namespace: k.Namespace, Keys: k.Keys})
	}
	for name, w := range r.Weights {
		c.Weights[contextv1.Lane(contextv1.Lane_value["LANE_"+strings.ToUpper(name)])] = w
	}
	switch r.SemanticMode {
	case "dense":
		c.SemanticMode = semanticv1.SearchMode_SEARCH_MODE_DENSE
	case "sparse":
		c.SemanticMode = semanticv1.SearchMode_SEARCH_MODE_SPARSE
	default:
		c.SemanticMode = semanticv1.SearchMode_SEARCH_MODE_HYBRID
	}
	return c
}

func cmdServe(ctx context.Context, cfgPath string, ready func(string, string)) error {
	cfg, err := planecfg.LoadContext(cfgPath)
	if err != nil {
		return err
	}
	logs, err := obs.NewLogger(config.LoggingConfig{Level: cfg.Observability.Logging.Level, Format: cfg.Observability.Logging.Format})
	if err != nil {
		return fmt.Errorf("observability.logging: %w", err)
	}
	log := logs.Logger
	opts, release, err := cfg.Mindd.Connect(ctx)
	if err != nil {
		return err
	}
	defer release()
	c, err := client.Dial(ctx, cfg.Mindd.Addr, opts...)
	if err != nil {
		return fmt.Errorf("mindd.addr: %w", err)
	}
	defer func() { _ = c.Close() }()

	mcfg := config.MetricsConfig{Exporter: "none"}
	if m := cfg.Observability.Metrics; m.Addr != "" {
		mcfg = config.MetricsConfig{Exporter: "prometheus", Prometheus: config.PrometheusConfig{Addr: m.Addr, Path: m.Path}}
	}
	ms, err := obs.SetupMetrics(mcfg)
	if err != nil {
		return err
	}
	defer func() { _ = ms.Shutdown(context.WithoutCancel(ctx)) }()
	rec, err := telemetry.NewContext(ms.MeterProvider)
	if err != nil {
		return err
	}
	if ms.HTTPHandler != nil {
		mux := http.NewServeMux()
		mux.Handle(ms.Path, ms.HTTPHandler)
		srv := &http.Server{Addr: ms.Addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
		go func() {
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Error("metrics server stopped", "error", err.Error())
			}
		}()
		defer func() { _ = srv.Close() }()
		log.Info("serving metrics", "addr", ms.Addr, "path", ms.Path)
	}

	// Every caller's token is checked with mindd before any work is done for
	// it; mindd still authorizes each read.
	chk := &edge.Checker{WhoAmI: edge.ClientWhoAmI(c), Recorder: rec.TokenCheck, Logger: log}
	svc := &recall.Service{
		Backend: recall.ClientBackend{Client: c}, Config: recallConfig(cfg.Recall), Recorder: rec, Logger: log,
		Gate: func(ctx context.Context, token string) (context.Context, error) {
			me, err := chk.Check(ctx, token)
			if err != nil {
				return nil, err
			}
			return edge.WithCaller(ctx, me), nil
		},
	}
	var mcpH http.Handler
	if cfg.MCP.On() && cfg.Listen.HTTPEnabled() {
		mcpH = mcpHandler(cfg.MCP, mcpServer(cfg.MCP, c, svc), chk, log)
	}
	return serve(ctx, cfg.Listen, svc, mcpH, log, ready)
}

// serve runs the gRPC server and, unless it is off, the HTTP listener with the
// JSON mirror and, when mcpH is set, /mcp, until ctx ends.
func serve(ctx context.Context, l planecfg.Listen, svc contextv1.ContextServer, mcpH http.Handler, log *slog.Logger, ready func(string, string)) error {
	var tlsCfg *tls.Config
	if l.TLS.CertFile != "" {
		cert, err := tls.LoadX509KeyPair(l.TLS.CertFile, l.TLS.KeyFile)
		if err != nil {
			return fmt.Errorf("listen.tls: %w", err)
		}
		tlsCfg = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	}

	gopts := []grpc.ServerOption{grpc.ChainUnaryInterceptor(recoverUnary(log)), grpc.MaxRecvMsgSize(maxHTTPBody)}
	if tlsCfg != nil {
		gopts = append(gopts, grpc.Creds(credentials.NewTLS(tlsCfg)))
	}
	gs := grpc.NewServer(gopts...)
	contextv1.RegisterContextServer(gs, svc)
	hs := health.NewServer()
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	hs.SetServingStatus(contextv1.Context_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(gs, hs)

	glis, err := net.Listen("tcp", l.GRPC)
	if err != nil {
		return fmt.Errorf("listen.grpc: %w", err)
	}
	errs := make(chan error, 2)
	go func() { errs <- gs.Serve(glis) }()
	defer gs.Stop()

	httpAddr := ""
	if l.HTTPEnabled() {
		gw := runtime.NewServeMux(
			runtime.WithIncomingHeaderMatcher(func(key string) (string, bool) {
				switch k := strings.ToLower(key); k {
				case wire.CapabilityHeader, "authorization":
					return k, true
				}
				return runtime.DefaultHeaderMatcher(key)
			}),
			runtime.WithMarshalerOption(runtime.MIMEWildcard, &runtime.JSONPb{}),
		)
		if err := contextv1.RegisterContextHandlerServer(ctx, gw, svc); err != nil {
			return fmt.Errorf("http: %w", err)
		}
		mux := http.NewServeMux()
		mux.Handle("/", http.MaxBytesHandler(gw, maxHTTPBody))
		if mcpH != nil {
			mux.Handle("/mcp", mcpH)
		}
		mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, "ok\n")
		})
		hsrv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second, ReadTimeout: time.Minute, TLSConfig: tlsCfg}
		hlis, err := net.Listen("tcp", l.HTTP)
		if err != nil {
			return fmt.Errorf("listen.http: %w", err)
		}
		httpAddr = hlis.Addr().String()
		go func() {
			var err error
			if tlsCfg != nil {
				err = hsrv.ServeTLS(hlis, "", "")
			} else {
				err = hsrv.Serve(hlis)
			}
			if errors.Is(err, http.ErrServerClosed) {
				err = nil
			}
			errs <- err
		}()
		defer func() {
			down, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			_ = hsrv.Shutdown(down)
		}()
	}

	if tlsCfg == nil {
		log.Warn("serving without TLS: callers' tokens cross the network in the clear; set listen.tls outside loopback")
	}
	log.Info("mindd-context serving", "version", version.String(), "grpc", glis.Addr().String(), "http", httpAddr, "mcp", mcpH != nil)
	if ready != nil {
		ready(glis.Addr().String(), httpAddr)
	}
	select {
	case <-ctx.Done():
	case err := <-errs:
		if err != nil {
			return err
		}
	}
	hs.Shutdown()
	stopped := make(chan struct{})
	go func() { gs.GracefulStop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		gs.Stop()
	}
	log.Info("mindd-context stopped")
	return nil
}

// recoverUnary turns a panic in a handler into an Internal error.
func recoverUnary(log *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if r := recover(); r != nil {
				log.Error("panic in handler", "method", info.FullMethod, "panic", fmt.Sprint(r), "stack", string(debug.Stack()))
				err = status.Error(codes.Internal, "internal error")
			}
		}()
		return handler(ctx, req)
	}
}
