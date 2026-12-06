package ingest

import (
	"context"
	"fmt"
	"sort"
	"sync"
)

// ConnectorFactory builds a connector from the options of a source's config.
// It must reject options it does not understand.
type ConnectorFactory func(ctx context.Context, options map[string]any) (Connector, error)

// Pipeline is an extractor and shaper that work together.
type Pipeline struct {
	Extractor Extractor
	Shaper    Shaper
	// Version identifies the code and settings that make the output: change it
	// whenever a new build or new options would produce different chunks, so
	// that every item is processed again.
	Version string
}

// PipelineFactory builds a pipeline from the options of a source's config. It
// must reject options it does not understand.
type PipelineFactory func(options map[string]any) (Pipeline, error)

var (
	regMu      sync.RWMutex
	connectors = map[string]ConnectorFactory{}
	pipelines  = map[string]PipelineFactory{}
)

// RegisterConnector makes a connector available to configs by name. Packages
// providing connectors call it from init, like database/sql drivers; it panics
// on a duplicate name.
func RegisterConnector(name string, f ConnectorFactory) {
	regMu.Lock()
	defer regMu.Unlock()
	if _, dup := connectors[name]; dup {
		panic(fmt.Sprintf("ingest: connector %q registered twice", name))
	}
	connectors[name] = f
}

// RegisterPipeline makes a pipeline available to configs by name. It panics on
// a duplicate name.
func RegisterPipeline(name string, f PipelineFactory) {
	regMu.Lock()
	defer regMu.Unlock()
	if _, dup := pipelines[name]; dup {
		panic(fmt.Sprintf("ingest: pipeline %q registered twice", name))
	}
	pipelines[name] = f
}

// Connectors lists the registered connector names.
func Connectors() []string { return names(connectors) }

// Pipelines lists the registered pipeline names.
func Pipelines() []string { return names(pipelines) }

func names[F any](m map[string]F) []string {
	regMu.RLock()
	defer regMu.RUnlock()
	out := make([]string, 0, len(m))
	for n := range m {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

func lookupConnector(name string) (ConnectorFactory, error) {
	regMu.RLock()
	defer regMu.RUnlock()
	if f, ok := connectors[name]; ok {
		return f, nil
	}
	return nil, fmt.Errorf("unknown connector %q (this build has: %s)", name, listOrNone(connectors))
}

func lookupPipeline(name string) (PipelineFactory, error) {
	regMu.RLock()
	defer regMu.RUnlock()
	if f, ok := pipelines[name]; ok {
		return f, nil
	}
	return nil, fmt.Errorf("unknown pipeline %q (this build has: %s)", name, listOrNone(pipelines))
}

func listOrNone[F any](m map[string]F) string {
	if len(m) == 0 {
		return "none"
	}
	out := make([]string, 0, len(m))
	for n := range m {
		out = append(out, n)
	}
	sort.Strings(out)
	s := out[0]
	for _, n := range out[1:] {
		s += ", " + n
	}
	return s
}
