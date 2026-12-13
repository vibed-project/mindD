package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
)

// Context is the configuration of mindd-context (context.yaml).
type Context struct {
	// Mindd says how to reach mindd. It names no token: mindd-context sends
	// each caller's own token and holds none of its own.
	Mindd         Mindd         `yaml:"mindd"`
	Listen        Listen        `yaml:"listen"`
	Recall        Recall        `yaml:"recall"`
	MCP           MCP           `yaml:"mcp"`
	Observability Observability `yaml:"observability"`
}

// Listen is where mindd-context serves.
type Listen struct {
	// GRPC is the gRPC address. Default 127.0.0.1:7780.
	GRPC string `yaml:"grpc"`
	// HTTP is the address of the HTTP/JSON mirror (POST
	// /mindd.context.v1.Context/Recall). Default 127.0.0.1:7781; "off"
	// turns it off.
	HTTP string    `yaml:"http"`
	TLS  ServerTLS `yaml:"tls"`
}

// ServerTLS is the certificate both listeners serve. Without it they serve
// plaintext, which carries callers' tokens in the clear: use it only on
// loopback or inside a boundary that protects the connection.
type ServerTLS struct {
	CertFile string `yaml:"cert_file"`
	KeyFile  string `yaml:"key_file"`
}

// MCP is the Model Context Protocol endpoint, POST /mcp on the HTTP listener
// (streamable HTTP, stateless). Each request carries its caller's token in
// Authorization.
type MCP struct {
	// Enabled serves /mcp. Default true; it needs the HTTP listener.
	Enabled *bool `yaml:"enabled"`
	// AllowedOrigins are the browser origins (scheme://host[:port]) that may
	// call /mcp from another site. Requests without an Origin, such as those
	// of desktop hosts and servers, are not affected.
	AllowedOrigins []string `yaml:"allowed_origins"`
	// MemoryNamespace is the semantic namespace memory_remember writes to and
	// memory_forget removes from. Empty leaves those two tools out.
	MemoryNamespace string `yaml:"memory_namespace"`
}

// On reports whether /mcp is served.
func (m MCP) On() bool { return m.Enabled == nil || *m.Enabled }

// Recall is how recall behaves when a request does not say.
type Recall struct {
	Scopes RecallScopes `yaml:"scopes"`
	Budget RecallBudget `yaml:"budget"`
	// LaneTimeout bounds each lane in each namespace. Default 2s.
	LaneTimeout Duration `yaml:"lane_timeout"`
	// Weights scale each lane's share of the fused score: keys semantic,
	// graph, episodic, kv. A lane left out weighs 1.
	Weights map[string]float64 `yaml:"weights"`
	// RRFK is reciprocal rank fusion's k. Default 60.
	RRFK int `yaml:"rrf_k"`
	// MaxPerDocument bounds the passages of one document. Default 3.
	MaxPerDocument int `yaml:"max_per_document"`
	// SemanticMode is hybrid (default), dense or sparse.
	SemanticMode string `yaml:"semantic_mode"`
}

// RecallScopes are the namespaces read when a request names none.
type RecallScopes struct {
	Semantic []string `yaml:"semantic"`
	Graph    []string `yaml:"graph"`
	Episodic []string `yaml:"episodic"`
	KV       []KVKeys `yaml:"kv"`
}

// KVKeys names keys in one kv namespace.
type KVKeys struct {
	Namespace string   `yaml:"namespace"`
	Keys      []string `yaml:"keys"`
}

// RecallBudget sets defaults for a request's budget. Zero takes the built-in
// default.
type RecallBudget struct {
	MaxItems       int `yaml:"max_items"`
	MaxTokens      int `yaml:"max_tokens"`
	SemanticK      int `yaml:"semantic_k"`
	GraphDepth     int `yaml:"graph_depth"`
	GraphNodes     int `yaml:"graph_nodes"`
	EpisodicEvents int `yaml:"episodic_events"`
	MaxItemTokens  int `yaml:"max_item_tokens"`
}

// Default listen addresses: loopback, so nothing is exposed until the
// operator says so.
const (
	DefaultContextGRPC = "127.0.0.1:7780"
	DefaultContextHTTP = "127.0.0.1:7781"
)

// LoadContext reads and validates a context.yaml.
func LoadContext(path string) (*Context, error) {
	data, err := os.ReadFile(path) //nolint:gosec // the operator names this file
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	var c Context
	if err := decode(data, &c); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if c.Listen.GRPC == "" {
		c.Listen.GRPC = DefaultContextGRPC
	}
	if c.Listen.HTTP == "" {
		c.Listen.HTTP = DefaultContextHTTP
	}
	if err := c.Validate(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return &c, nil
}

// HTTPEnabled reports whether the HTTP mirror is served.
func (l Listen) HTTPEnabled() bool { return l.HTTP != "off" }

// Validate reports every problem it finds, not only the first.
func (c *Context) Validate() error {
	var errs []error
	if c.Mindd.TokenEnv != "" || c.Mindd.TokenFile != "" {
		errs = append(errs, errors.New("mindd: mindd-context sends each caller's own token and holds none; remove token_env and token_file"))
	}
	if err := c.Mindd.validate(false); err != nil {
		errs = append(errs, err)
	}
	if c.Listen.GRPC == "" {
		errs = append(errs, errors.New("listen.grpc is required"))
	}
	if c.Listen.GRPC == c.Listen.HTTP && !strings.HasSuffix(c.Listen.GRPC, ":0") { // port 0: any free port
		errs = append(errs, errors.New("listen.grpc and listen.http must differ"))
	}
	if (c.Listen.TLS.CertFile == "") != (c.Listen.TLS.KeyFile == "") {
		errs = append(errs, errors.New("listen.tls: cert_file and key_file go together"))
	}

	if c.MCP.On() && !c.Listen.HTTPEnabled() && c.MCP.Enabled != nil {
		errs = append(errs, errors.New("mcp.enabled needs the HTTP listener; listen.http is off"))
	}
	for _, o := range c.MCP.AllowedOrigins {
		u, err := url.Parse(o)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || (u.Path != "" && u.Path != "/") || u.RawQuery != "" {
			errs = append(errs, fmt.Errorf("mcp.allowed_origins: %q is not an origin like https://app.example.com", o))
		}
	}
	if strings.TrimSpace(c.MCP.MemoryNamespace) != c.MCP.MemoryNamespace {
		errs = append(errs, errors.New("mcp.memory_namespace has surrounding spaces"))
	}

	r := c.Recall
	b := r.Budget
	for _, f := range []struct {
		name     string
		v, limit int
	}{
		{"max_items", b.MaxItems, 100},
		{"max_tokens", b.MaxTokens, 32000},
		{"semantic_k", b.SemanticK, 100},
		{"graph_depth", b.GraphDepth, 2},
		{"graph_nodes", b.GraphNodes, 100},
		{"episodic_events", b.EpisodicEvents, 100},
		{"max_item_tokens", b.MaxItemTokens, 32000},
	} {
		if f.v < 0 || f.v > f.limit {
			errs = append(errs, fmt.Errorf("recall.budget.%s must be between 0 and %d", f.name, f.limit))
		}
	}
	if r.LaneTimeout < 0 {
		errs = append(errs, errors.New("recall.lane_timeout must not be negative"))
	}
	for lane, w := range r.Weights {
		switch lane {
		case "semantic", "graph", "episodic", "kv":
		default:
			errs = append(errs, fmt.Errorf("recall.weights: unknown lane %q (semantic, graph, episodic, kv)", lane))
		}
		if w < 0 {
			errs = append(errs, fmt.Errorf("recall.weights.%s must not be negative", lane))
		}
	}
	if r.RRFK < 0 || r.MaxPerDocument < 0 {
		errs = append(errs, errors.New("recall.rrf_k and recall.max_per_document must not be negative"))
	}
	switch r.SemanticMode {
	case "", "hybrid", "dense", "sparse":
	default:
		errs = append(errs, fmt.Errorf("recall.semantic_mode must be hybrid, dense or sparse, got %q", r.SemanticMode))
	}
	n := len(r.Scopes.Semantic) + len(r.Scopes.Graph) + len(r.Scopes.Episodic) + len(r.Scopes.KV)
	if n > 16 {
		errs = append(errs, fmt.Errorf("recall.scopes name %d namespaces; at most 16", n))
	}
	for _, ns := range append(append(append([]string{}, r.Scopes.Semantic...), r.Scopes.Graph...), r.Scopes.Episodic...) {
		if strings.TrimSpace(ns) == "" {
			errs = append(errs, errors.New("recall.scopes: a namespace is empty"))
		}
	}
	for i, k := range r.Scopes.KV {
		if k.Namespace == "" || len(k.Keys) == 0 {
			errs = append(errs, fmt.Errorf("recall.scopes.kv[%d] needs a namespace and keys", i))
		}
	}
	return errors.Join(errs...)
}
