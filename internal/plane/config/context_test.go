package config

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const validContext = `
mindd:
  addr: "dns:///mindd:7777"
  tls: { insecure: true }
  timeout: 10s
listen:
  grpc: "0.0.0.0:7780"
recall:
  scopes:
    semantic: [docs, memory]
    graph: [knowledge]
    episodic: [sessions]
    kv:
      - { namespace: profile, keys: [lang, style] }
  budget: { max_items: 30, max_tokens: 6000 }
  lane_timeout: 1500ms
  weights: { episodic: 0.5 }
  semantic_mode: dense
mcp:
  allowed_origins: ["https://app.example.com"]
  memory_namespace: memory
observability:
  metrics: { addr: ":9093" }
`

func TestLoadContext(t *testing.T) {
	c, err := LoadContext(write(t, validContext))
	require.NoError(t, err)
	assert.Equal(t, "0.0.0.0:7780", c.Listen.GRPC)
	assert.Equal(t, DefaultContextHTTP, c.Listen.HTTP, "default")
	assert.True(t, c.Listen.HTTPEnabled())
	assert.Equal(t, []string{"docs", "memory"}, c.Recall.Scopes.Semantic)
	assert.Equal(t, []KVKeys{{Namespace: "profile", Keys: []string{"lang", "style"}}}, c.Recall.Scopes.KV)
	assert.Equal(t, 30, c.Recall.Budget.MaxItems)
	assert.Equal(t, 1500*time.Millisecond, time.Duration(c.Recall.LaneTimeout))
	assert.InDelta(t, 0.5, c.Recall.Weights["episodic"], 1e-9)
	assert.True(t, c.MCP.On(), "default")
	assert.Equal(t, []string{"https://app.example.com"}, c.MCP.AllowedOrigins)
	assert.Equal(t, "memory", c.MCP.MemoryNamespace)

	opts, err := c.Mindd.Options()
	require.NoError(t, err)
	assert.Len(t, opts, 2, "transport and timeout, and no token source")

	c, err = LoadContext(write(t, strings.Replace(validContext, `grpc: "0.0.0.0:7780"`, `http: "off"`, 1)))
	require.NoError(t, err)
	assert.Equal(t, DefaultContextGRPC, c.Listen.GRPC)
	assert.False(t, c.Listen.HTTPEnabled())

	// Turning MCP on explicitly without the HTTP listener is a mistake; left
	// at its default it is simply not served.
	_, err = LoadContext(write(t, strings.Replace(strings.Replace(validContext, `grpc: "0.0.0.0:7780"`, `http: "off"`, 1),
		"memory_namespace: memory", "memory_namespace: memory\n  enabled: true", 1)))
	require.ErrorContains(t, err, "mcp.enabled needs the HTTP listener")
}

func TestLoadContext_Rejects(t *testing.T) {
	for name, c := range map[string]struct{ old, new, want string }{
		"own token":     {"timeout: 10s", "timeout: 10s\n  token_env: X", "holds none"},
		"no addr":       {`addr: "dns:///mindd:7777"`, `addr: ""`, "mindd.addr is required"},
		"same ports":    {`grpc: "0.0.0.0:7780"`, `grpc: "a:1"` + "\n  http: \"a:1\"", "must differ"},
		"half tls":      {`grpc: "0.0.0.0:7780"`, `grpc: "0.0.0.0:7780"` + "\n  tls: { cert_file: c.pem }", "go together"},
		"budget cap":    {"max_items: 30", "max_items: 500", "max_items must be between"},
		"unknown lane":  {"episodic: 0.5", "planner: 1", `unknown lane "planner"`},
		"negative":      {"episodic: 0.5", "episodic: -1", "must not be negative"},
		"mode":          {"semantic_mode: dense", "semantic_mode: fuzzy", "semantic_mode"},
		"kv no keys":    {"keys: [lang, style]", "keys: []", "needs a namespace and keys"},
		"bad origin":    {`"https://app.example.com"`, `"app.example.com/x"`, "is not an origin"},
		"unknown field": {"lane_timeout: 1500ms", "lane_timeout: 1500ms\n  fusion: rrf", "field fusion not found"},
	} {
		t.Run(name, func(t *testing.T) {
			body := strings.Replace(validContext, c.old, c.new, 1)
			require.NotEqual(t, validContext, body, "the case changes the file")
			_, err := LoadContext(write(t, body))
			require.Error(t, err)
			assert.Contains(t, err.Error(), c.want)
		})
	}
}
