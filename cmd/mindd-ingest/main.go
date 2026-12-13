// Command mindd-ingest is the intake half of the context plane: it reads
// documents from sources, stores them and what it makes of them in mindd,
// through mindd's public API and with a token of its own.
//
//	mindd-ingest --config ingest.yaml validate [--sample N]
//	mindd-ingest --config ingest.yaml sync <source> [--retry-failed]
//	mindd-ingest --config ingest.yaml run
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/vibed-project/mindD/internal/config"
	"github.com/vibed-project/mindD/internal/ingest"
	_ "github.com/vibed-project/mindD/internal/ingest/builtin" // the shipped connectors and pipelines
	"github.com/vibed-project/mindD/internal/obs"
	planecfg "github.com/vibed-project/mindD/internal/plane/config"
	"github.com/vibed-project/mindD/internal/plane/telemetry"
	"github.com/vibed-project/mindD/internal/version"
	"github.com/vibed-project/mindD/pkg/client"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

const usage = `usage: mindd-ingest --config FILE COMMAND [flags]

commands:
  validate [--sample N]       check the config, the token and what each source would produce
  sync SOURCE [--retry-failed]  run one pass over a source
  run                         sync every source on its interval until stopped
`

// run is main without the process around it, so that tests can drive it.
func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("mindd-ingest", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() { _, _ = fmt.Fprint(stderr, usage) }
	cfgPath := fs.String("config", "", "path to ingest.yaml")
	showVersion := fs.Bool("version", false, "print the version and exit")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if *showVersion {
		_, _ = fmt.Fprintln(stdout, "mindd-ingest", version.String())
		return 0
	}
	rest := fs.Args()
	if len(rest) == 0 {
		_, _ = fmt.Fprint(stderr, usage)
		return 2
	}
	if *cfgPath == "" {
		_, _ = fmt.Fprintln(stderr, "mindd-ingest: --config is required")
		return 2
	}

	var err error
	switch cmd, cmdArgs := rest[0], rest[1:]; cmd {
	case "validate":
		err = cmdValidate(ctx, *cfgPath, cmdArgs, stdout, stderr)
	case "sync":
		err = cmdSync(ctx, *cfgPath, cmdArgs, stdout, stderr)
	case "run":
		err = cmdRun(ctx, *cfgPath, cmdArgs, stderr)
	default:
		_, _ = fmt.Fprintf(stderr, "mindd-ingest: unknown command %q\n%s", cmd, usage)
		return 2
	}
	var usageErr usageError
	switch {
	case err == nil:
		return 0
	case errors.As(err, &usageErr):
		_, _ = fmt.Fprintln(stderr, "mindd-ingest:", err)
		return 2
	default:
		_, _ = fmt.Fprintln(stderr, "mindd-ingest:", err)
		return 1
	}
}

type usageError struct{ error }

// setup is what every command needs: the config, a logger and a client.
type setup struct {
	cfg    *planecfg.Ingest
	log    *slog.Logger
	client *client.Client
}

func newSetup(ctx context.Context, cfgPath string, stderr io.Writer) (*setup, error) {
	cfg, err := planecfg.LoadIngest(cfgPath)
	if err != nil {
		return nil, err
	}
	logs, err := obs.NewLogger(config.LoggingConfig{Level: cfg.Observability.Logging.Level, Format: cfg.Observability.Logging.Format})
	if err != nil {
		return nil, fmt.Errorf("observability.logging: %w", err)
	}
	// obs.NewLogger writes to stderr, which is where the operator reads logs.
	_ = stderr
	opts, err := cfg.Mindd.Options()
	if err != nil {
		return nil, err
	}
	c, err := client.Dial(ctx, cfg.Mindd.Addr, opts...)
	if err != nil {
		return nil, fmt.Errorf("mindd.addr: %w", err)
	}
	return &setup{cfg: cfg, log: logs.Logger, client: c}, nil
}

// specs turns the configured sources into what the service runs.
func (s *setup) specs() []ingest.Spec {
	out := make([]ingest.Spec, 0, len(s.cfg.Sources))
	for _, src := range s.cfg.Sources {
		out = append(out, ingest.Spec{
			Config: ingest.Config{
				Source: src.Name, Artifact: src.Targets.Artifact, Semantic: src.Targets.Semantic, Graph: src.Targets.Graph,
				State: s.cfg.State.KV, Lease: s.cfg.State.Lease, Audit: s.cfg.State.Audit,
				OnDelete:         src.OnDelete,
				MaxItemBytes:     src.Limits.MaxItemBytes,
				MaxChunksPerItem: src.Limits.MaxChunksPerItem,
				MaxItemsPerRun:   src.Limits.MaxItemsPerRun,
				MaxAttempts:      src.Limits.MaxAttempts,
				Workers:          src.Limits.Workers,
				LeaseTTL:         time.Duration(src.Limits.LeaseTTL),
			},
			Connector: src.Connector, ConnectorOptions: src.Options,
			Pipeline: src.Pipeline.Name, PipelineOptions: src.Pipeline.Options,
			Interval: time.Duration(src.Interval),
		})
	}
	return out
}

func (s *setup) spec(name string) (ingest.Spec, bool) {
	for _, sp := range s.specs() {
		if sp.Config.Source == name {
			return sp, true
		}
	}
	return ingest.Spec{}, false
}

func cmdValidate(ctx context.Context, cfgPath string, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("validate", flag.ContinueOnError)
	fs.SetOutput(stderr)
	sample := fs.Int("sample", 0, "also run the first N items of each source through the pipeline, writing nothing")
	if err := fs.Parse(args); err != nil {
		return usageError{err}
	}
	s, err := newSetup(ctx, cfgPath, stderr)
	if err != nil {
		return err
	}
	defer func() { _ = s.client.Close() }()

	svc := &ingest.Service{Client: s.client, Logger: s.log}
	problems := 0
	for _, sp := range s.specs() {
		name := sp.Config.Source
		e, err := svc.Engine(ctx, sp)
		if err != nil {
			_, _ = fmt.Fprintf(stdout, "%s: FAIL %v\n", name, err)
			problems++
			continue
		}
		defer func() { _ = e.Close() }()
		bad := e.Probe(ctx)
		for _, p := range bad {
			_, _ = fmt.Fprintf(stdout, "%s: FAIL %v\n", name, p)
		}
		problems += len(bad)
		if len(bad) == 0 {
			_, _ = fmt.Fprintf(stdout, "%s: ok (namespaces reachable; audit namespace is append-only and not probed)\n", name)
		}
		if *sample > 0 && len(bad) == 0 {
			items, err := e.Sample(ctx, *sample)
			if err != nil {
				_, _ = fmt.Fprintf(stdout, "%s: FAIL sample: %v\n", name, err)
				problems++
				continue
			}
			for _, it := range items {
				if it.Err != nil {
					_, _ = fmt.Fprintf(stdout, "  %s: FAIL %v\n", it.Item.ID, it.Err)
					problems++
					continue
				}
				_, _ = fmt.Fprintf(stdout, "  %s: %d chunks, %d nodes, %d edges: %q\n", it.Item.ID, it.Chunks, it.Nodes, it.Edges, it.Preview)
			}
			if len(items) == 0 {
				_, _ = fmt.Fprintf(stdout, "  the source offered no items\n")
			}
		}
	}
	if problems > 0 {
		return fmt.Errorf("%d problems", problems)
	}
	return nil
}

func cmdSync(ctx context.Context, cfgPath string, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("sync", flag.ContinueOnError)
	fs.SetOutput(stderr)
	retry := fs.Bool("retry-failed", false, "also retry items parked as failed")
	// The source name may come before or after the flags.
	_ = fs.Bool("once", true, "accepted for compatibility: sync always makes one pass")
	var name string
	for {
		if err := fs.Parse(args); err != nil {
			return usageError{err}
		}
		if fs.NArg() == 0 {
			break
		}
		if name != "" {
			return usageError{errors.New("sync takes one source")}
		}
		name, args = fs.Arg(0), fs.Args()[1:]
	}
	if name == "" {
		return usageError{errors.New("sync needs the name of a source")}
	}
	s, err := newSetup(ctx, cfgPath, stderr)
	if err != nil {
		return err
	}
	defer func() { _ = s.client.Close() }()
	sp, ok := s.spec(name)
	if !ok {
		return usageError{fmt.Errorf("no source named %q in %s", name, cfgPath)}
	}
	e, err := (&ingest.Service{Client: s.client, Logger: s.log}).Engine(ctx, sp)
	if err != nil {
		return err
	}
	defer func() { _ = e.Close() }()
	res, err := e.Sync(ctx, ingest.SyncOptions{RetryFailed: *retry})
	if errors.Is(err, ingest.ErrSourceBusy) {
		return fmt.Errorf("source %q is being synced by another process", name)
	}
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintf(stdout, "%s: discovered %d, indexed %d, unchanged %d, deleted %d, retry %d, failed %d (retried from before: %d)\n",
		name, res.Discovered, res.Indexed, res.Unchanged, res.Deleted, res.Retry, res.Failed, res.Retried)
	if res.More {
		_, _ = fmt.Fprintf(stdout, "%s: stopped at max_items_per_run; run sync again for the rest\n", name)
	}
	return nil
}

func cmdRun(ctx context.Context, cfgPath string, args []string, stderr io.Writer) error {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.SetOutput(stderr)
	if err := fs.Parse(args); err != nil {
		return usageError{err}
	}
	s, err := newSetup(ctx, cfgPath, stderr)
	if err != nil {
		return err
	}
	defer func() { _ = s.client.Close() }()

	mcfg := config.MetricsConfig{Exporter: "none"}
	if m := s.cfg.Observability.Metrics; m.Addr != "" {
		mcfg = config.MetricsConfig{Exporter: "prometheus", Prometheus: config.PrometheusConfig{Addr: m.Addr, Path: m.Path}}
	}
	ms, err := obs.SetupMetrics(mcfg)
	if err != nil {
		return err
	}
	defer func() { _ = ms.Shutdown(context.WithoutCancel(ctx)) }()
	rec, err := telemetry.NewIngest(ms.MeterProvider)
	if err != nil {
		return err
	}

	if ms.HTTPHandler != nil {
		mux := http.NewServeMux()
		mux.Handle(ms.Path, ms.HTTPHandler)
		srv := &http.Server{Addr: ms.Addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
		go func() {
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				s.log.Error("metrics server stopped", "error", err.Error())
			}
		}()
		defer func() {
			down, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			_ = srv.Shutdown(down)
		}()
		s.log.Info("serving metrics", "addr", ms.Addr, "path", ms.Path)
	}

	s.log.Info("mindd-ingest running", "version", version.String(), "sources", len(s.cfg.Sources))
	svc := &ingest.Service{Client: s.client, Recorder: rec, Logger: s.log}
	if err := svc.Run(ctx, s.specs()); err != nil {
		return err
	}
	s.log.Info("mindd-ingest stopped")
	return nil
}
