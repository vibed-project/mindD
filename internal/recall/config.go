// Package recall answers the context plane's Recall: it asks every memory
// lane at once, fuses their rankings, removes duplicates and stale revisions,
// and packs the result into a budget.
//
// It holds no credential. Every read it makes to mindd carries the caller's
// own token, so a bundle never holds what the caller could not have read.
// Ranking is by rank only (reciprocal rank fusion), so lanes whose raw scores
// cannot be compared still mix, and the same request against the same memory
// returns the same bundle.
package recall

import (
	"fmt"
	"time"

	contextv1 "github.com/vibed-project/mindD/gen/mindd/context/v1"
	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
)

// Caps no request can exceed.
const (
	CapItems          = 100
	CapTokens         = 32000
	CapSemanticK      = 100
	CapGraphDepth     = 2
	CapGraphNodes     = 100
	CapEpisodicEvents = 100
	CapNamespaces     = 16
	CapKVKeys         = 100
	// MaxSeeds bounds the graph lane's starting points per namespace.
	MaxSeeds = 8
)

// Budget is a request's limits, after defaults and caps.
type Budget struct {
	MaxItems       int
	MaxTokens      int
	SemanticK      int
	GraphDepth     int
	GraphNodes     int
	EpisodicEvents int
	MaxItemTokens  int // 0: no limit beyond MaxTokens
}

// DefaultBudget is used for every field a request and the configuration leave
// at zero.
var DefaultBudget = Budget{
	MaxItems: 20, MaxTokens: 4000, SemanticK: 24, GraphDepth: 1, GraphNodes: 16, EpisodicEvents: 20,
}

// Validate reports a budget outside the caps.
func (b Budget) Validate() error {
	for _, f := range []struct {
		name     string
		v, limit int
	}{
		{"max_items", b.MaxItems, CapItems},
		{"max_tokens", b.MaxTokens, CapTokens},
		{"semantic_k", b.SemanticK, CapSemanticK},
		{"graph_depth", b.GraphDepth, CapGraphDepth},
		{"graph_nodes", b.GraphNodes, CapGraphNodes},
		{"episodic_events", b.EpisodicEvents, CapEpisodicEvents},
		{"max_item_tokens", b.MaxItemTokens, CapTokens},
	} {
		if f.v < 0 || f.v > f.limit {
			return fmt.Errorf("budget.%s must be between 0 and %d, got %d", f.name, f.limit, f.v)
		}
	}
	return nil
}

// KVKeys names keys in one kv namespace.
type KVKeys struct {
	Namespace string
	Keys      []string
}

// Scopes are the namespaces each lane reads.
type Scopes struct {
	Semantic []string
	Graph    []string
	Episodic []string
	KV       []KVKeys
}

// Config is how the service recalls when a request does not say.
type Config struct {
	// Scopes is read by every lane a request gives no namespaces for.
	Scopes Scopes
	// Budget fills the fields a request leaves at zero; DefaultBudget fills
	// the rest.
	Budget Budget
	// LaneTimeout bounds each lane in each namespace. Default 2s.
	LaneTimeout time.Duration
	// Weights scale each lane's contribution to the fused score. A lane
	// left out weighs 1.
	Weights map[contextv1.Lane]float64
	// RRFK is reciprocal rank fusion's k. Default 60.
	RRFK float64
	// MaxPerDocument bounds the passages of one document. Default 3.
	MaxPerDocument int
	// SemanticMode is how the semantic lane searches. Default hybrid
	// (vector and lexical, fused by mindd).
	SemanticMode semanticv1.SearchMode
}

func (c Config) laneTimeout() time.Duration {
	if c.LaneTimeout > 0 {
		return c.LaneTimeout
	}
	return 2 * time.Second
}

func (c Config) rrfK() float64 {
	if c.RRFK > 0 {
		return c.RRFK
	}
	return 60
}

func (c Config) maxPerDocument() int {
	if c.MaxPerDocument > 0 {
		return c.MaxPerDocument
	}
	return 3
}

func (c Config) weight(l contextv1.Lane) float64 {
	if w, ok := c.Weights[l]; ok {
		return w
	}
	return 1
}

func (c Config) semanticMode() semanticv1.SearchMode {
	if c.SemanticMode != semanticv1.SearchMode_SEARCH_MODE_UNSPECIFIED {
		return c.SemanticMode
	}
	return semanticv1.SearchMode_SEARCH_MODE_HYBRID
}

// budget resolves a request's budget: the request, then the configuration,
// then DefaultBudget, each field capped.
func (c Config) budget(req *contextv1.Budget) Budget {
	pick := func(r uint32, conf, def, limit int) int {
		v := int(r)
		if v == 0 {
			v = conf
		}
		if v == 0 {
			v = def
		}
		return min(v, limit)
	}
	d := DefaultBudget
	return Budget{
		MaxItems:       pick(req.GetMaxItems(), c.Budget.MaxItems, d.MaxItems, CapItems),
		MaxTokens:      pick(req.GetMaxTokens(), c.Budget.MaxTokens, d.MaxTokens, CapTokens),
		SemanticK:      pick(req.GetSemanticK(), c.Budget.SemanticK, d.SemanticK, CapSemanticK),
		GraphDepth:     pick(req.GetGraphDepth(), c.Budget.GraphDepth, d.GraphDepth, CapGraphDepth),
		GraphNodes:     pick(req.GetGraphNodes(), c.Budget.GraphNodes, d.GraphNodes, CapGraphNodes),
		EpisodicEvents: pick(req.GetEpisodicEvents(), c.Budget.EpisodicEvents, d.EpisodicEvents, CapEpisodicEvents),
		MaxItemTokens:  pick(req.GetMaxItemTokens(), c.Budget.MaxItemTokens, 0, CapTokens),
	}
}
