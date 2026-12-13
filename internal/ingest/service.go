package ingest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/vibed-project/mindD/pkg/client"
)

// Spec is one source as a binary configures it.
type Spec struct {
	Config Config
	// Connector and Pipeline are registered names; the options are theirs.
	Connector        string
	ConnectorOptions map[string]any
	Pipeline         string
	PipelineOptions  map[string]any
	// Interval is how often Run syncs the source.
	Interval time.Duration
}

// Service runs sources.
type Service struct {
	Client   *client.Client
	Recorder Recorder
	Logger   *slog.Logger
	// Serve receives the engines of the sources whose connector is a Pusher
	// and serves them until ctx is done. Run fails if there are such sources
	// and Serve is nil, and stops when Serve returns an error.
	Serve func(ctx context.Context, pushed []*Engine) error
}

func (s *Service) logger() *slog.Logger {
	if s.Logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return s.Logger
}

// Engine builds the engine for a source: its connector, its pipeline and the
// namespaces it writes to. The pipeline's digest is the pipeline's own version
// together with its name and options, so that changing any of them processes
// every item again.
func (s *Service) Engine(ctx context.Context, sp Spec) (*Engine, error) {
	cf, err := lookupConnector(sp.Connector)
	if err != nil {
		return nil, fmt.Errorf("source %q: %w", sp.Config.Source, err)
	}
	pf, err := lookupPipeline(sp.Pipeline)
	if err != nil {
		return nil, fmt.Errorf("source %q: %w", sp.Config.Source, err)
	}
	conn, err := cf(ctx, sp.ConnectorOptions)
	if err != nil {
		return nil, fmt.Errorf("source %q: connector %s: %w", sp.Config.Source, sp.Connector, err)
	}
	pl, err := pf(sp.PipelineOptions)
	if err != nil {
		return nil, fmt.Errorf("source %q: pipeline %s: %w", sp.Config.Source, sp.Pipeline, err)
	}
	cfg := sp.Config
	cfg.PipelineDigest = pipelineDigest(sp.Pipeline, sp.PipelineOptions, pl.Version)
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	e := &Engine{
		Client: s.Client, Config: cfg, Connector: conn, Extractor: pl.Extractor, Shaper: pl.Shaper,
		Recorder: s.Recorder, Logger: s.logger(),
	}
	e.Sink = &MindSink{Client: s.Client, Semantic: cfg.Semantic, Graph: cfg.Graph, Do: e.do}
	return e, nil
}

// pipelineDigest is stable for equal inputs: encoding/json sorts map keys.
func pipelineDigest(name string, options map[string]any, version string) string {
	b, _ := json.Marshal([]any{name, options, version}) // config values only; cannot fail
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// Run syncs every source on its interval until ctx ends: once at once, then
// again after each interval, with a little jitter so that replicas do not move
// in step. A sync that fails is logged and tried again at the next interval; a
// source held by another process is skipped quietly.
func (s *Service) Run(ctx context.Context, specs []Spec) error {
	engines := make([]*Engine, 0, len(specs))
	defer func() {
		for _, e := range engines {
			_ = e.Close()
		}
	}()
	for _, sp := range specs {
		e, err := s.Engine(ctx, sp)
		if err != nil {
			return err
		}
		engines = append(engines, e)
	}
	var pushed []*Engine
	for _, e := range engines {
		if _, ok := e.Connector.(Pusher); ok {
			pushed = append(pushed, e)
		}
	}
	if len(pushed) > 0 && s.Serve == nil {
		return fmt.Errorf("source %q receives pushes, but nothing serves them", pushed[0].Config.Source)
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var wg sync.WaitGroup
	if len(pushed) > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := s.Serve(ctx, pushed); err != nil {
				cancel(err)
			}
		}()
	}
	for i, e := range engines {
		if _, ok := e.Connector.(Pusher); ok {
			continue // never synced: its items arrive through Serve
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.loop(ctx, e, specs[i].Interval)
		}()
	}
	wg.Wait()
	if err := context.Cause(ctx); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}

func (s *Service) loop(ctx context.Context, e *Engine, interval time.Duration) {
	log := s.logger().With("source", e.Config.Source)
	for {
		res, err := e.Sync(ctx, SyncOptions{})
		switch {
		case ctx.Err() != nil:
			return
		case errors.Is(err, ErrSourceBusy):
			log.Debug("another process is syncing this source")
		case err != nil:
			log.Error("sync failed", "error", err.Error())
		default:
			log.Info("sync done", "discovered", res.Discovered, "indexed", res.Indexed, "unchanged", res.Unchanged,
				"deleted", res.Deleted, "retry", res.Retry, "failed", res.Failed, "retried", res.Retried)
		}
		wait := interval
		if res.More && err == nil {
			wait = 0 // more is waiting at the source: do not sit idle
		} else if interval > 0 {
			wait = interval - interval/10 + rand.N(interval/5+1) //nolint:gosec // jitter, not a secret
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}
