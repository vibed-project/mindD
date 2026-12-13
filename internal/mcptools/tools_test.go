package mcptools_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	graphv1 "github.com/vibed-project/mindD/gen/mindd/graph/v1"
	"github.com/vibed-project/mindD/internal/auth"
	"github.com/vibed-project/mindD/internal/mcptools"
	"github.com/vibed-project/mindD/internal/testenv"
	"github.com/vibed-project/mindD/pkg/client"
)

// session serves the tools over an in-memory transport and returns a client
// session connected to it.
func session(t *testing.T, c *client.Client, o mcptools.Options, more ...func(*mcp.Server)) *mcp.ClientSession {
	t.Helper()
	ctx := context.Background()
	srv := mcp.NewServer(&mcp.Implementation{Name: "mindd", Version: "test"}, nil)
	mcptools.Register(srv, c, o)
	for _, f := range more {
		f(srv)
	}
	st, ct := mcp.NewInMemoryTransports()
	ss, err := srv.Connect(ctx, st, nil)
	require.NoError(t, err)
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "test"}, nil).Connect(ctx, ct, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cs.Close(); _ = ss.Wait() })
	return cs
}

// call calls a tool and decodes its structured content into out. It checks
// that the text content carries the same JSON, for clients that read only text.
func call(t *testing.T, cs *mcp.ClientSession, name string, args map[string]any, out any) {
	t.Helper()
	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: name, Arguments: args})
	require.NoError(t, err)
	require.False(t, res.IsError, "%s: %s", name, text(res))
	raw, err := json.Marshal(res.StructuredContent)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, out), name)
	assert.JSONEq(t, string(raw), text(res), name)
}

// callErr calls a tool that must fail and returns the error text.
func callErr(t *testing.T, cs *mcp.ClientSession, name string, args map[string]any) string {
	t.Helper()
	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: name, Arguments: args})
	require.NoError(t, err)
	require.True(t, res.IsError, "%s should fail", name)
	assert.Nil(t, res.StructuredContent)
	return text(res)
}

func text(res *mcp.CallToolResult) string {
	if len(res.Content) == 0 {
		return ""
	}
	if tc, ok := res.Content[0].(*mcp.TextContent); ok {
		return tc.Text
	}
	return ""
}

func TestToolList(t *testing.T) {
	env := testenv.New(t)
	cs := session(t, env.Client(testenv.AdminScope()), mcptools.Options{})
	res, err := cs.ListTools(context.Background(), nil)
	require.NoError(t, err)
	var names []string
	for _, tool := range res.Tools {
		names = append(names, tool.Name)
		assert.NotNil(t, tool.InputSchema, tool.Name)
		assert.NotNil(t, tool.OutputSchema, "%s has no output schema", tool.Name)
	}
	assert.ElementsMatch(t, mcptools.Names, names)
}

func TestTools(t *testing.T) {
	env := testenv.New(t)
	admin := env.Client(testenv.AdminScope())
	cs := session(t, admin, mcptools.Options{})

	var get mcptools.KVGetOutput
	call(t, cs, "kv_get", map[string]any{"namespace": testenv.State, "key": "k"}, &get)
	assert.Equal(t, mcptools.KVGetOutput{}, get)

	var put mcptools.KVPutOutput
	call(t, cs, "kv_put", map[string]any{"namespace": testenv.State, "key": "k", "value": "v", "ttl_seconds": 60}, &put)
	assert.NotZero(t, put.Version)
	call(t, cs, "kv_get", map[string]any{"namespace": testenv.State, "key": "k"}, &get)
	assert.Equal(t, mcptools.KVGetOutput{Found: true, Value: "v", Version: put.Version}, get)

	var up mcptools.SemanticUpsertOutput
	call(t, cs, "semantic_upsert", map[string]any{"namespace": testenv.Memory, "id": "r1", "content": "keys rotate every 90 days"}, &up)
	assert.Equal(t, []string{"r1"}, up.IDs)
	var hits mcptools.SemanticSearchOutput
	call(t, cs, "semantic_search", map[string]any{"namespace": testenv.Memory, "query": "keys rotate every 90 days", "top_k": 3}, &hits)
	require.NotEmpty(t, hits.Hits)
	assert.Equal(t, "r1", hits.Hits[0].ID)
	assert.Equal(t, "keys rotate every 90 days", hits.Hits[0].Content)

	var empty mcptools.EpisodicRangeOutput
	call(t, cs, "episodic_range", map[string]any{"namespace": testenv.Sessions}, &empty)
	assert.NotNil(t, empty.Events, "an empty range is [], not null")
	assert.Empty(t, empty.Events)
	var app mcptools.EpisodicAppendOutput
	call(t, cs, "episodic_append", map[string]any{"namespace": testenv.Sessions, "type": "message", "role": "user", "session_id": "s1", "payload": "hi"}, &app)
	assert.NotZero(t, app.Cursor)
	var events mcptools.EpisodicRangeOutput
	call(t, cs, "episodic_range", map[string]any{"namespace": testenv.Sessions, "session_id": "s1"}, &events)
	assert.Equal(t, []mcptools.Event{{Cursor: app.Cursor, Type: "message", Role: "user", SessionID: "s1", Payload: "hi"}}, events.Events)

	ctx := context.Background()
	_, err := admin.Graph().UpsertNodes(ctx, &graphv1.UpsertNodesRequest{Namespace: testenv.Graph, Nodes: []*graphv1.Node{
		{Id: "alice", Labels: []string{"Person"}}, {Id: "platform", Labels: []string{"Team"}},
	}})
	require.NoError(t, err)
	_, err = admin.Graph().UpsertEdges(ctx, &graphv1.UpsertEdgesRequest{Namespace: testenv.Graph, Edges: []*graphv1.Edge{
		{Id: "e1", Type: "leads", From: "alice", To: "platform"},
	}})
	require.NoError(t, err)
	var nb mcptools.Subgraph
	call(t, cs, "graph_neighbors", map[string]any{"namespace": testenv.Graph, "node_id": "alice"}, &nb)
	assert.Equal(t, []mcptools.Edge{{ID: "e1", Type: "leads", From: "alice", To: "platform"}}, nb.Edges)
	var tr mcptools.Subgraph
	call(t, cs, "graph_traverse", map[string]any{"namespace": testenv.Graph, "start_id": "alice", "depth": 1}, &tr)
	assert.Len(t, tr.Nodes, 2)
	assert.Equal(t, mcptools.Node{ID: "alice", Labels: []string{"Person"}}, tr.Nodes[0])

	// A failed call is a tool error the model can read, with no structured
	// content.
	msg := callErr(t, cs, "kv_get", map[string]any{"namespace": "nope", "key": "k"})
	assert.Contains(t, msg, "NotFound")
}

// TestPerCallToken is how mindd-context serves the tools: the client holds no
// token, and each call carries the one Options.Token returns.
func TestPerCallToken(t *testing.T) {
	env := testenv.New(t)
	c, err := client.Dial(context.Background(), env.Addr, client.WithInsecure())
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	reader := env.Token(auth.Scope{
		Tenant: "acme", Agent: "reader",
		NamespacePattern: []string{"kv/" + testenv.State}, AllowedOps: []string{"kv.get"},
	})
	var calls int
	cs := session(t, c, mcptools.Options{Token: func(_ context.Context, req *mcp.CallToolRequest) (string, error) {
		calls++
		require.NotNil(t, req)
		return reader, nil
	}})
	var get mcptools.KVGetOutput
	call(t, cs, "kv_get", map[string]any{"namespace": testenv.State, "key": "k"}, &get)
	assert.False(t, get.Found)
	assert.Contains(t, callErr(t, cs, "kv_put", map[string]any{"namespace": testenv.State, "key": "k", "value": "v"}), "PermissionDenied")
	assert.Equal(t, 2, calls)

	// No token at all: mindd refuses the call.
	none := session(t, c, mcptools.Options{Token: func(context.Context, *mcp.CallToolRequest) (string, error) { return "", nil }})
	assert.Contains(t, callErr(t, none, "kv_get", map[string]any{"namespace": testenv.State, "key": "k"}), "Unauthenticated")

	// The provider's error fails the call before anything reaches mindd.
	bad := session(t, c, mcptools.Options{Token: func(context.Context, *mcp.CallToolRequest) (string, error) {
		return "", errors.New("no token on this request")
	}})
	assert.Contains(t, callErr(t, bad, "kv_get", map[string]any{"namespace": testenv.State, "key": "k"}), "no token on this request")
}

func TestCallTimeout(t *testing.T) {
	env := testenv.New(t)
	cs := session(t, env.Client(testenv.AdminScope()), mcptools.Options{CallTimeout: time.Nanosecond})
	assert.Contains(t, callErr(t, cs, "kv_get", map[string]any{"namespace": testenv.State, "key": "k"}), "DeadlineExceeded")
}
