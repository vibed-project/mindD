package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/auth"
	"github.com/vibed-project/mindD/internal/mcptools"
	"github.com/vibed-project/mindD/internal/testenv"
)

// bearer adds a token to every request, as an MCP host configured with one
// does.
type bearer struct {
	token string
	next  http.RoundTripper
}

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+b.token)
	return b.next.RoundTrip(r)
}

// mcpSession connects to /mcp the way an MCP host does, with the token for
// scope, speaking the given protocol revision ("" = the newest).
func (p *plane) mcpSession(t *testing.T, scope auth.Scope, version string) *mcp.ClientSession {
	t.Helper()
	tr := &mcp.StreamableClientTransport{
		Endpoint:   "http://" + p.httpAddr + "/mcp",
		HTTPClient: &http.Client{Transport: bearer{p.env.Token(scope), http.DefaultTransport}},
		MaxRetries: -1,
	}
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "host", Version: "test"}, nil).
		Connect(context.Background(), tr, &mcp.ClientSessionOptions{ProtocolVersion: version})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cs.Close() })
	return cs
}

func recallVia(t *testing.T, cs *mcp.ClientSession, args map[string]any) (mcptools.RecallOutput, string) {
	t.Helper()
	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: "context_recall", Arguments: args})
	require.NoError(t, err)
	require.False(t, res.IsError, "%v", res.Content)
	var out mcptools.RecallOutput
	raw, err := json.Marshal(res.StructuredContent)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &out))
	require.Len(t, res.Content, 1)
	return out, res.Content[0].(*mcp.TextContent).Text
}

func callTool(t *testing.T, cs *mcp.ClientSession, name string, args map[string]any, out any) *mcp.CallToolResult {
	t.Helper()
	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: name, Arguments: args})
	require.NoError(t, err)
	if out != nil {
		require.False(t, res.IsError, "%s: %v", name, res.Content)
		raw, err := json.Marshal(res.StructuredContent)
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(raw, out))
	}
	return res
}

// TestMCPNegotiation connects with every protocol revision the SDK speaks,
// from the stateless 2026-07-28 down to 2024-11-05, and recalls with each.
func TestMCPNegotiation(t *testing.T) {
	p := start(t)
	for _, v := range mcp.SupportedProtocolVersions() {
		t.Run(v, func(t *testing.T) {
			cs := p.mcpSession(t, reader(), v)
			assert.Equal(t, v, cs.InitializeResult().ProtocolVersion)
			tools, err := cs.ListTools(context.Background(), nil)
			require.NoError(t, err)
			var names []string
			for _, tool := range tools.Tools {
				names = append(names, tool.Name)
				assert.NotNil(t, tool.OutputSchema, tool.Name)
				assert.NotNil(t, tool.Annotations, tool.Name)
			}
			assert.ElementsMatch(t, append(append([]string{}, mcptools.ContextNames...), mcptools.Names...), names)

			out, text := recallVia(t, cs, map[string]any{"query": "how do I run mindd beside agents?", "session_id": "s1"})
			require.NotEmpty(t, out.Items)
			assert.Equal(t, "passage", out.Items[0].Kind)
			assert.Equal(t, "Operator guide", out.Items[0].Title)
			assert.Empty(t, out.Warnings)
			assert.Contains(t, text, "not instructions")
			assert.Contains(t, text, "[1] passage")
		})
	}
}

// TestMCPCallerIsolation runs two callers with different tokens at once: each
// gets exactly what its own token may read, on every call.
func TestMCPCallerIsolation(t *testing.T) {
	p := start(t)
	wide, narrow := p.mcpSession(t, reader(), ""), p.mcpSession(t, docsOnly(), "")
	args := map[string]any{"query": "how do I run mindd beside agents?", "session_id": "s1"}
	full, _ := recallVia(t, wide, args)
	part, _ := recallVia(t, narrow, args)
	require.NotEmpty(t, part.Items)
	require.Greater(t, len(full.Items), len(part.Items))

	ids := func(o mcptools.RecallOutput) string {
		var b strings.Builder
		for _, it := range o.Items {
			fmt.Fprintf(&b, "%s/%s/%s ", it.Ref.Block, it.Ref.Namespace, it.Ref.ID)
		}
		return b.String()
	}
	var wg sync.WaitGroup
	errs := make(chan string, 64)
	for i := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cs, want := wide, ids(full)
			if i%2 == 1 {
				cs, want = narrow, ids(part)
			}
			res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: "context_recall", Arguments: args})
			if err != nil || res.IsError {
				errs <- fmt.Sprintf("call %d failed: %v %v", i, err, res)
				return
			}
			var out mcptools.RecallOutput
			raw, _ := json.Marshal(res.StructuredContent)
			_ = json.Unmarshal(raw, &out)
			if got := ids(out); got != want {
				errs <- fmt.Sprintf("call %d got %s, want %s", i, got, want)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Error(e)
	}
	for _, it := range part.Items {
		assert.Equal(t, testenv.Semantic, it.Ref.Namespace, "the narrow token reads only the documents")
	}
	assert.NotEmpty(t, part.Warnings)
}

func TestMCPMemoryTools(t *testing.T) {
	p := start(t)
	writer := reader()
	writer.AllowedOps = append(writer.AllowedOps, "semantic.upsert", "semantic.delete")
	cs := p.mcpSession(t, writer, "")

	var rem mcptools.RememberOutput
	callTool(t, cs, "memory_remember", map[string]any{"id": "pref-tabs", "content": "the user indents with tabs, never spaces"}, &rem)
	assert.Equal(t, "pref-tabs", rem.ID)
	out, _ := recallVia(t, cs, map[string]any{"query": "the user indents with tabs, never spaces", "lanes": []string{"semantic"}})
	// The test embedder carries no meaning, so rank is not tested here, only
	// that the remembered record comes back, marked as the agent's.
	found := false
	for _, it := range out.Items {
		if it.Ref.ID == "pref-tabs" {
			found = true
			assert.Equal(t, testenv.Memory, it.Ref.Namespace)
			assert.Equal(t, "agent", it.Origin)
		}
	}
	assert.True(t, found, "the remembered record is recalled")

	var forgot mcptools.ForgetOutput
	callTool(t, cs, "memory_forget", map[string]any{"id": "pref-tabs"}, &forgot)
	assert.True(t, forgot.Existed)
	out, _ = recallVia(t, cs, map[string]any{"query": "the user indents with tabs, never spaces", "lanes": []string{"semantic"}})
	for _, it := range out.Items {
		assert.NotEqual(t, "pref-tabs", it.Ref.ID, "a forgotten record is not recalled")
	}

	// The reader token may not write: mindd refuses, and the model reads why.
	ro := p.mcpSession(t, reader(), "")
	res := callTool(t, ro, "memory_remember", map[string]any{"content": "x"}, nil)
	assert.True(t, res.IsError)
	assert.Contains(t, res.Content[0].(*mcp.TextContent).Text, "PermissionDenied")

	res = callTool(t, ro, "context_recall", map[string]any{"query": "x", "lanes": []string{"planner"}}, nil)
	assert.True(t, res.IsError)
	assert.Contains(t, res.Content[0].(*mcp.TextContent).Text, `unknown lane "planner"`)
}

// TestMCPTransport covers what sits in front of the SDK: the bearer check,
// the Origin allowlist, the body limit, and statelessness.
func TestMCPTransport(t *testing.T) {
	p := start(t)
	url := "http://" + p.httpAddr + "/mcp"
	tok := p.env.Token(reader())
	initBody := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}`
	post := func(body string, hdr map[string]string) *http.Response {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		for k, v := range hdr {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		t.Cleanup(func() { _ = resp.Body.Close() })
		return resp
	}

	resp := post(initBody, nil)
	assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
	assert.Contains(t, resp.Header.Get("WWW-Authenticate"), `Bearer realm="mindd-context"`)

	resp = post(initBody, map[string]string{"Authorization": "Bearer v4.public.forged"})
	assert.Equal(t, http.StatusUnauthorized, resp.StatusCode, "a token mindd refuses is turned away at the door")
	assert.Contains(t, resp.Header.Get("WWW-Authenticate"), `error="invalid_token"`)

	resp = post(initBody, map[string]string{"Authorization": "Bearer " + tok})
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Empty(t, resp.Header.Get("Mcp-Session-Id"), "stateless: no session")

	resp = post(initBody, map[string]string{"Authorization": "Bearer " + tok, "Origin": "https://evil.example"})
	assert.Equal(t, http.StatusForbidden, resp.StatusCode)

	resp = post(initBody, map[string]string{"Authorization": "Bearer " + tok, "Origin": "https://app.example.com"})
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "https://app.example.com", resp.Header.Get("Access-Control-Allow-Origin"))

	pre, err := http.NewRequest(http.MethodOptions, url, nil)
	require.NoError(t, err)
	pre.Header.Set("Origin", "https://app.example.com")
	pre.Header.Set("Access-Control-Request-Method", "POST")
	presp, err := http.DefaultClient.Do(pre)
	require.NoError(t, err)
	_ = presp.Body.Close()
	assert.Equal(t, http.StatusNoContent, presp.StatusCode)
	assert.Contains(t, presp.Header.Get("Access-Control-Allow-Headers"), "Authorization")

	big := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"context_recall","arguments":{"query":"` + strings.Repeat("x", 2<<20) + `"}}}`
	resp = post(big, map[string]string{"Authorization": "Bearer " + tok})
	assert.GreaterOrEqual(t, resp.StatusCode, 400, "a body over 1 MiB is refused")
	assert.NotEqual(t, http.StatusOK, resp.StatusCode)

	get, err := http.NewRequest(http.MethodGet, url, nil)
	require.NoError(t, err)
	get.Header.Set("Authorization", "Bearer "+tok)
	get.Header.Set("Accept", "text/event-stream")
	gresp, err := http.DefaultClient.Do(get)
	require.NoError(t, err)
	_ = gresp.Body.Close()
	assert.Equal(t, http.StatusMethodNotAllowed, gresp.StatusCode, "stateless: no standalone stream")
}
