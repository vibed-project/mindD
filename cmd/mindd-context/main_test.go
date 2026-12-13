package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	contextv1 "github.com/vibed-project/mindD/gen/mindd/context/v1"
	episodicv1 "github.com/vibed-project/mindD/gen/mindd/episodic/v1"
	graphv1 "github.com/vibed-project/mindD/gen/mindd/graph/v1"
	kvv1 "github.com/vibed-project/mindD/gen/mindd/kv/v1"
	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
	"github.com/vibed-project/mindD/internal/auth"
	"github.com/vibed-project/mindD/internal/ingest"
	_ "github.com/vibed-project/mindD/internal/ingest/builtin" // the fs connector and text pipeline
	planecfg "github.com/vibed-project/mindD/internal/plane/config"
	"github.com/vibed-project/mindD/internal/testenv"
)

const guideLead = "# Running mindd\n\nmindd is a memory sidecar. It runs beside one or more agents and keeps\ntheir memory in pluggable backends."

// reader is a read-only token for every namespace recall reads.
func reader() auth.Scope {
	return auth.Scope{
		Tenant: "acme", Agent: "assistant",
		NamespacePattern: []string{
			"semantic/" + testenv.Semantic, "semantic/" + testenv.Memory, "graph/" + testenv.Graph,
			"episodic/" + testenv.Sessions, "kv/" + testenv.Profile,
		},
		AllowedOps: []string{"semantic.search", "graph.query", "episodic.range", "kv.get"},
	}
}

// docsOnly may search the ingested documents and nothing else.
func docsOnly() auth.Scope {
	return auth.Scope{
		Tenant: "acme", Agent: "narrow",
		NamespacePattern: []string{"semantic/" + testenv.Semantic}, AllowedOps: []string{"semantic.search"},
	}
}

type plane struct {
	env      *testenv.Env
	grpcAddr string
	httpAddr string
	client   contextv1.ContextClient
	root     string
}

// start fills mindd with an ingested document and an agent's memory, and
// serves mindd-context over it.
func start(t *testing.T) *plane {
	t.Helper()
	env := testenv.New(t)
	ctx := context.Background()

	// The F2 fixture through the real pipeline.
	root := t.TempDir()
	src, err := os.ReadFile("../../internal/ingest/builtin/testdata/golden/guide.md")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(root, "guide.md"), src, 0o600))
	eng, err := (&ingest.Service{Client: env.Client(testenv.IngestScope())}).Engine(ctx, ingest.Spec{
		Config: ingest.Config{
			Source: "docs", Artifact: testenv.Artifact, Semantic: testenv.Semantic, Graph: testenv.Graph,
			State: testenv.State, Lease: testenv.Lease, Audit: testenv.Audit, LeaseTTL: time.Second,
		},
		Connector: "fs", ConnectorOptions: map[string]any{"root": root}, Pipeline: "text",
	})
	require.NoError(t, err)
	res, err := eng.Sync(ctx, ingest.SyncOptions{})
	require.NoError(t, err)
	require.Equal(t, 1, res.Indexed)

	// What an agent remembered.
	admin := env.Client(testenv.AdminScope())
	_, err = admin.Semantic().Upsert(ctx, &semanticv1.UpsertRequest{Namespace: testenv.Memory, Records: []*semanticv1.Record{
		{Id: "pref-1", Content: "The user prefers short answers."},
	}})
	require.NoError(t, err)
	_, err = admin.Graph().UpsertNodes(ctx, &graphv1.UpsertNodesRequest{Namespace: testenv.Graph, Nodes: []*graphv1.Node{
		{Id: "alice", Labels: []string{"Person"}, Props: map[string]string{"name": "Alice"}},
		{Id: "platform", Labels: []string{"Team"}},
	}})
	require.NoError(t, err)
	_, err = admin.Graph().UpsertEdges(ctx, &graphv1.UpsertEdgesRequest{Namespace: testenv.Graph, Edges: []*graphv1.Edge{
		{Id: "leads", Type: "LEADS", From: "alice", To: "platform"},
	}})
	require.NoError(t, err)
	for _, text := range []string{"how do I run mindd?", "and with TLS?"} {
		_, err = admin.Episodic().Append(ctx, &episodicv1.AppendRequest{
			Namespace: testenv.Sessions, SessionId: "s1", Role: "user", Type: "message", Payload: []byte(text),
		})
		require.NoError(t, err)
	}
	_, err = admin.KV().Put(ctx, &kvv1.PutRequest{Namespace: testenv.Profile, Key: "lang", Value: []byte("en")})
	require.NoError(t, err)

	cfg := fmt.Sprintf(`
mindd: { addr: %q, tls: { insecure: true } }
listen: { grpc: "127.0.0.1:0", http: "127.0.0.1:0" }
recall:
  scopes:
    semantic: [%s, %s]
    graph: [%s]
    episodic: [%s]
    kv: [{ namespace: %s, keys: [lang] }]
mcp: { memory_namespace: %s, allowed_origins: ["https://app.example.com"] }
observability: { logging: { level: error } }
`, env.Addr, testenv.Semantic, testenv.Memory, testenv.Graph, testenv.Sessions, testenv.Profile, testenv.Memory)
	path := filepath.Join(t.TempDir(), "context.yaml")
	require.NoError(t, os.WriteFile(path, []byte(cfg), 0o600))

	sctx, cancel := context.WithCancel(ctx)
	p := &plane{env: env, root: root}
	up := make(chan struct{})
	done := make(chan int, 1)
	var stderr bytes.Buffer
	go func() {
		done <- run(sctx, []string{"--config", path, "serve"}, io.Discard, &stderr, func(g, h string) {
			p.grpcAddr, p.httpAddr = g, h
			close(up)
		})
	}()
	select {
	case <-up:
	case code := <-done:
		t.Fatalf("serve exited with %d: %s", code, stderr.String())
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not start")
	}
	t.Cleanup(func() {
		cancel()
		assert.Equal(t, 0, <-done, "a stopped server exits cleanly: %s", stderr.String())
	})
	conn, err := grpc.NewClient(p.grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	p.client = contextv1.NewContextClient(conn)
	return p
}

func (p *plane) recall(t *testing.T, scope auth.Scope, req *contextv1.RecallRequest) (*contextv1.RecallResponse, error) {
	t.Helper()
	ctx := metadata.AppendToOutgoingContext(context.Background(), "x-mindd-capability", "Bearer "+p.env.Token(scope))
	return p.client.Recall(ctx, req)
}

func refsOf(resp *contextv1.RecallResponse) []string {
	var out []string
	for _, it := range resp.GetItems() {
		r := it.GetRef()
		out = append(out, r.GetBlock()+"/"+r.GetNamespace()+"/"+r.GetId())
	}
	return out
}

func TestRecallEndToEnd(t *testing.T) {
	p := start(t)
	big := &contextv1.Budget{MaxItems: 100, MaxTokens: 32000}
	full, err := p.recall(t, reader(), &contextv1.RecallRequest{
		Query: guideLead, SessionId: "s1", Budget: big, Hints: &contextv1.Hints{Entities: []string{"alice"}},
	})
	require.NoError(t, err)
	assert.Empty(t, full.GetWarnings())

	// The passage whose text is the query comes first, with its source.
	require.NotEmpty(t, full.GetItems())
	top := full.GetItems()[0]
	assert.Equal(t, guideLead, top.GetText())
	assert.Equal(t, contextv1.Item_KIND_PASSAGE, top.GetKind())
	assert.Equal(t, "Operator guide", top.GetTitle())
	assert.Equal(t, "file://"+filepath.ToSlash(p.root)+"/guide.md", top.GetUri())
	assert.Equal(t, "source", top.GetOrigin())
	assert.Equal(t, "lines=6-9", top.GetMetadata()["locator"])
	assert.NotEmpty(t, top.GetDocId())
	require.Len(t, top.GetDerivedFrom(), 1)
	assert.Equal(t, "artifact", top.GetDerivedFrom()[0].GetBlock())
	assert.Contains(t, top.GetLanes(), contextv1.Lane_LANE_SEMANTIC)

	refs := refsOf(full)
	for _, want := range []string{
		"semantic/memory/pref-1", "graph/knowledge/alice", "graph/knowledge/platform",
		"graph/knowledge/leads", "kv/profile/lang",
	} {
		assert.Contains(t, refs, want)
	}
	events := 0
	for _, it := range full.GetItems() {
		if it.GetKind() == contextv1.Item_KIND_EVENT {
			events++
			assert.Contains(t, it.GetText(), "user message")
		}
	}
	assert.Equal(t, 2, events)
	perDoc := map[string]int{}
	for _, it := range full.GetItems() {
		if it.GetDocId() != "" {
			perDoc[it.GetDocId()]++
		}
	}
	for doc, n := range perDoc {
		assert.LessOrEqual(t, n, 3, "at most three passages of %s", doc)
	}

	// The acceptance test: the same call under a narrower token returns the
	// part of the bundle that token may read, and says what it could not.
	narrow, err := p.recall(t, docsOnly(), &contextv1.RecallRequest{
		Query: guideLead, SessionId: "s1", Budget: big, Hints: &contextv1.Hints{Entities: []string{"alice"}},
	})
	require.NoError(t, err)
	var allowed []string
	for _, r := range refs {
		if strings.HasPrefix(r, "semantic/"+testenv.Semantic+"/") {
			allowed = append(allowed, r)
		}
	}
	require.NotEmpty(t, allowed)
	assert.Equal(t, allowed, refsOf(narrow), "exactly the readable part, in the same order")
	denied := map[string]string{}
	for _, w := range narrow.GetWarnings() {
		denied[w.GetNamespace()] = w.GetCode()
	}
	assert.Equal(t, map[string]string{
		testenv.Memory: "PERMISSION_DENIED", testenv.Graph: "PERMISSION_DENIED",
		testenv.Sessions: "PERMISSION_DENIED", testenv.Profile: "PERMISSION_DENIED",
	}, denied)
	assert.NotEqual(t, full.GetBundleId(), narrow.GetBundleId())

	// Asked again, the same bundle.
	again, err := p.recall(t, reader(), &contextv1.RecallRequest{
		Query: guideLead, SessionId: "s1", Budget: big, Hints: &contextv1.Hints{Entities: []string{"alice"}},
	})
	require.NoError(t, err)
	assert.Equal(t, full.GetBundleId(), again.GetBundleId())
	assert.Equal(t, refs, refsOf(again))
}

func TestRecallEndToEnd_Failures(t *testing.T) {
	p := start(t)

	// No token: refused before anything is read.
	_, err := p.client.Recall(context.Background(), &contextv1.RecallRequest{Query: "q"})
	assert.Equal(t, codes.Unauthenticated, status.Code(err))

	// A token mindd does not accept.
	ctx := metadata.AppendToOutgoingContext(context.Background(), "x-mindd-capability", "Bearer v4.public.garbage")
	_, err = p.client.Recall(ctx, &contextv1.RecallRequest{Query: "q"})
	assert.Equal(t, codes.Unauthenticated, status.Code(err))

	// A graph namespace that does not exist is a warning, not an empty lane.
	resp, err := p.recall(t, auth.Scope{Tenant: "acme", NamespacePattern: []string{"*"}, AllowedOps: []string{"*"}},
		&contextv1.RecallRequest{
			Lanes: []contextv1.Lane{contextv1.Lane_LANE_GRAPH}, Scopes: &contextv1.Scopes{Graph: []string{"nope"}},
			Hints: &contextv1.Hints{Entities: []string{"alice"}},
		})
	require.NoError(t, err)
	require.Len(t, resp.GetWarnings(), 1)
	assert.Equal(t, "NOT_FOUND", resp.GetWarnings()[0].GetCode())

	// A hint that is no node is no warning.
	resp, err = p.recall(t, reader(), &contextv1.RecallRequest{
		Lanes: []contextv1.Lane{contextv1.Lane_LANE_GRAPH}, Hints: &contextv1.Hints{Entities: []string{"nobody"}},
	})
	require.NoError(t, err)
	assert.Empty(t, resp.GetWarnings())
	assert.Empty(t, resp.GetItems())

	// Bad requests.
	_, err = p.recall(t, reader(), &contextv1.RecallRequest{Lanes: []contextv1.Lane{contextv1.Lane_LANE_EPISODIC}})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestHTTPMirror(t *testing.T) {
	p := start(t)
	post := func(body, token string) (*http.Response, map[string]any) {
		req, err := http.NewRequest(http.MethodPost, "http://"+p.httpAddr+"/mindd.context.v1.Context/Recall", strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()
		var out map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return resp, out
	}

	resp, out := post(`{"lanes":["LANE_KV"]}`, p.env.Token(reader()))
	require.Equal(t, http.StatusOK, resp.StatusCode, "%v", out)
	items, _ := out["items"].([]any)
	require.Len(t, items, 1)
	item, _ := items[0].(map[string]any)
	assert.Equal(t, "lang: en", item["text"])
	assert.Equal(t, "KIND_PROFILE", item["kind"])

	resp, _ = post(`{"query":"q"}`, "")
	assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)

	resp, _ = post(`{"query":`+strings.Repeat(" ", maxHTTPBody)+`"q"}`, p.env.Token(reader()))
	assert.NotEqual(t, http.StatusOK, resp.StatusCode, "an oversized body is refused")

	health, err := http.Get("http://" + p.httpAddr + "/healthz")
	require.NoError(t, err)
	_ = health.Body.Close()
	assert.Equal(t, http.StatusOK, health.StatusCode)
}

func TestGRPCHealth(t *testing.T) {
	p := start(t)
	conn, err := grpc.NewClient(p.grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	resp, err := healthpb.NewHealthClient(conn).Check(context.Background(), &healthpb.HealthCheckRequest{Service: "mindd.context.v1.Context"})
	require.NoError(t, err)
	assert.Equal(t, healthpb.HealthCheckResponse_SERVING, resp.GetStatus())
}

func TestCommands(t *testing.T) {
	var out, errb bytes.Buffer
	assert.Equal(t, 0, run(context.Background(), []string{"--version"}, &out, &errb, nil))
	assert.Contains(t, out.String(), "mindd-context")

	assert.Equal(t, 2, run(context.Background(), nil, &out, &errb, nil))
	assert.Equal(t, 2, run(context.Background(), []string{"serve"}, &out, &errb, nil), "--config is required")
	assert.Equal(t, 2, run(context.Background(), []string{"--config", "x", "dance"}, &out, &errb, nil))

	good := filepath.Join(t.TempDir(), "context.yaml")
	require.NoError(t, os.WriteFile(good, []byte("mindd: { addr: \"localhost:7777\", tls: { insecure: true } }\n"), 0o600))
	out.Reset()
	assert.Equal(t, 0, run(context.Background(), []string{"--config", good, "validate"}, &out, &errb, nil))
	assert.Equal(t, "ok\n", out.String())

	bad := filepath.Join(t.TempDir(), "context.yaml")
	require.NoError(t, os.WriteFile(bad, []byte("mindd: { addr: \"x\", token_env: TOKEN }\n"), 0o600))
	errb.Reset()
	assert.Equal(t, 1, run(context.Background(), []string{"--config", bad, "validate"}, &out, &errb, nil))
	assert.Contains(t, errb.String(), "holds none")
}

func TestRecallConfig(t *testing.T) {
	c, err := os.CreateTemp(t.TempDir(), "*.yaml")
	require.NoError(t, err)
	_, _ = c.WriteString(`
mindd: { addr: "x:1", tls: { insecure: true } }
recall:
  scopes: { semantic: [a], kv: [{ namespace: p, keys: [k] }] }
  weights: { episodic: 0.25, kv: 2 }
  semantic_mode: sparse
  budget: { max_items: 7 }
`)
	_ = c.Close()
	var out bytes.Buffer
	require.Equal(t, 0, run(context.Background(), []string{"--config", c.Name(), "validate"}, &out, io.Discard, nil))
	cfg := mustLoad(t, c.Name())
	rc := recallConfig(cfg.Recall)
	assert.InDelta(t, 0.25, rc.Weights[contextv1.Lane_LANE_EPISODIC], 1e-9)
	assert.InDelta(t, 2, rc.Weights[contextv1.Lane_LANE_KV], 1e-9)
	assert.Equal(t, semanticv1.SearchMode_SEARCH_MODE_SPARSE, rc.SemanticMode)
	assert.Equal(t, 7, rc.Budget.MaxItems)
	assert.Equal(t, "p", rc.Scopes.KV[0].Namespace)
	assert.True(t, slices.Equal([]string{"a"}, rc.Scopes.Semantic))
}

func mustLoad(t *testing.T, path string) *planecfg.Context {
	t.Helper()
	c, err := planecfg.LoadContext(path)
	require.NoError(t, err)
	return c
}
