// Package mcptools is mindD's curated MCP tool set: eight tools over the kv,
// semantic, episodic and graph blocks. Every tool proxies one call to the
// public gRPC API, so the capability check and policy engine run in mindd
// unchanged.
//
// It is shared by `mindctl mcp`, which serves stdio under one token held by the
// client, and by mindd-context, which serves HTTP under the token of each
// request: Options.Token supplies that per-call token.
package mcptools

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"google.golang.org/protobuf/types/known/durationpb"

	episodicv1 "github.com/vibed-project/mindD/gen/mindd/episodic/v1"
	graphv1 "github.com/vibed-project/mindD/gen/mindd/graph/v1"
	kvv1 "github.com/vibed-project/mindD/gen/mindd/kv/v1"
	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
	"github.com/vibed-project/mindD/pkg/client"
)

// DefaultCallTimeout bounds one proxied call when Options.CallTimeout is zero.
const DefaultCallTimeout = 20 * time.Second

// TokenFunc returns the capability token to send for one tool call. An empty
// token sends none of its own, leaving the client's token source to apply; an
// error fails the call.
type TokenFunc func(ctx context.Context, req *mcp.CallToolRequest) (string, error)

// Options configures Register.
type Options struct {
	// Token supplies a per-call token. Nil means the client's own token source
	// authorizes every call.
	Token TokenFunc
	// CallTimeout bounds each proxied call. Zero means DefaultCallTimeout.
	CallTimeout time.Duration
}

// Names lists the tools Register adds, in registration order.
var Names = []string{
	"kv_get", "kv_put",
	"semantic_search", "semantic_upsert",
	"episodic_append", "episodic_range",
	"graph_neighbors", "graph_traverse",
}

// Register adds the tool set to s. Artifacts, leases and admin calls are
// deliberately left out: blobs do not fit the tool model, and a lock held by a
// model that may stop mid-turn is never released on time.
func Register(s *mcp.Server, c *client.Client, o Options) {
	kv, sem, ep, gr := c.KV(), c.Semantic(), c.Episodic(), c.Graph()

	add(s, o, &mcp.Tool{Name: "kv_get", Description: "Fetch a value from the key-value store."},
		func(ctx context.Context, in KVGetInput) (KVGetOutput, error) {
			resp, err := kv.Get(ctx, &kvv1.GetRequest{Namespace: in.Namespace, Key: in.Key})
			if err != nil || !resp.GetFound() {
				return KVGetOutput{}, err
			}
			return KVGetOutput{Found: true, Value: string(resp.GetValue()), Version: resp.GetVersion()}, nil
		})

	add(s, o, &mcp.Tool{Name: "kv_put", Description: "Store a value in the key-value store, optionally with a TTL."},
		func(ctx context.Context, in KVPutInput) (KVPutOutput, error) {
			req := &kvv1.PutRequest{Namespace: in.Namespace, Key: in.Key, Value: []byte(in.Value)}
			if in.TTLSeconds > 0 {
				req.Ttl = durationpb.New(time.Duration(in.TTLSeconds) * time.Second)
			}
			resp, err := kv.Put(ctx, req)
			if err != nil {
				return KVPutOutput{}, err
			}
			return KVPutOutput{Version: resp.GetVersion()}, nil
		})

	add(s, o, &mcp.Tool{Name: "semantic_search", Description: "Semantic (vector) search over stored records; returns matching ids, scores and content."},
		func(ctx context.Context, in SemanticSearchInput) (SemanticSearchOutput, error) {
			resp, err := sem.Search(ctx, &semanticv1.SearchRequest{
				Namespace: in.Namespace, QueryText: in.Query, TopK: uint32(in.TopK), IncludePayload: true, //nolint:gosec // the server caps top_k
			})
			if err != nil {
				return SemanticSearchOutput{}, err
			}
			out := SemanticSearchOutput{Hits: make([]Hit, 0, len(resp.GetHits()))}
			for _, h := range resp.GetHits() {
				out.Hits = append(out.Hits, Hit{ID: h.GetRecord().GetId(), Score: h.GetScore(), Content: h.GetRecord().GetContent()})
			}
			return out, nil
		})

	add(s, o, &mcp.Tool{Name: "semantic_upsert", Description: "Store (embed) a text record for later semantic recall."},
		func(ctx context.Context, in SemanticUpsertInput) (SemanticUpsertOutput, error) {
			resp, err := sem.Upsert(ctx, &semanticv1.UpsertRequest{
				Namespace: in.Namespace,
				Records:   []*semanticv1.Record{{Id: in.ID, Content: in.Content}},
			})
			if err != nil {
				return SemanticUpsertOutput{}, err
			}
			return SemanticUpsertOutput{IDs: append([]string{}, resp.GetIds()...)}, nil
		})

	add(s, o, &mcp.Tool{Name: "episodic_append", Description: "Append an event to the episodic log."},
		func(ctx context.Context, in EpisodicAppendInput) (EpisodicAppendOutput, error) {
			resp, err := ep.Append(ctx, &episodicv1.AppendRequest{
				Namespace: in.Namespace, Type: in.Type, Payload: []byte(in.Payload),
				Role: in.Role, SessionId: in.SessionID,
			})
			if err != nil {
				return EpisodicAppendOutput{}, err
			}
			return EpisodicAppendOutput{Cursor: resp.GetEvent().GetCursor()}, nil
		})

	add(s, o, &mcp.Tool{Name: "episodic_range", Description: "Replay episodic events by cursor, optionally filtered by session/role/type."},
		func(ctx context.Context, in EpisodicRangeInput) (EpisodicRangeOutput, error) {
			stream, err := ep.Range(ctx, &episodicv1.RangeRequest{
				Namespace: in.Namespace, AfterCursor: in.AfterCursor, Limit: uint32(in.Limit), //nolint:gosec // the server caps limit
				SessionId: in.SessionID, Role: in.Role, Type: in.Type,
			})
			if err != nil {
				return EpisodicRangeOutput{}, err
			}
			events, err := drain(stream.Recv)
			if err != nil {
				return EpisodicRangeOutput{}, err
			}
			return EpisodicRangeOutput{Events: events}, nil
		})

	add(s, o, &mcp.Tool{Name: "graph_neighbors", Description: "One-hop neighbors of a graph node."},
		func(ctx context.Context, in GraphNeighborsInput) (Subgraph, error) {
			resp, err := gr.Neighbors(ctx, &graphv1.NeighborsRequest{
				Namespace: in.Namespace, NodeId: in.NodeID, EdgeTypes: in.EdgeTypes, Limit: uint32(in.Limit), //nolint:gosec // the server caps limit
			})
			if err != nil {
				return Subgraph{}, err
			}
			return subgraph(resp.GetNodes(), resp.GetEdges()), nil
		})

	add(s, o, &mcp.Tool{Name: "graph_traverse", Description: "Bounded multi-hop traversal from a graph node."},
		func(ctx context.Context, in GraphTraverseInput) (Subgraph, error) {
			resp, err := gr.Traverse(ctx, &graphv1.TraverseRequest{
				Namespace: in.Namespace, StartId: in.StartID, Depth: uint32(in.Depth), MaxNodes: uint32(in.MaxNodes), //nolint:gosec // the server caps both
			})
			if err != nil {
				return Subgraph{}, err
			}
			return subgraph(resp.GetNodes(), resp.GetEdges()), nil
		})
}

// add registers one typed tool. The call runs under the request's context, so
// a cancelled request cancels the proxied call, bounded by the call timeout and
// carrying the per-call token. The output becomes the result's structured
// content, and the SDK adds the same JSON as text for clients that read only
// text. An error becomes a tool error the model can see.
func add[In, Out any](s *mcp.Server, o Options, t *mcp.Tool, call func(context.Context, In) (Out, error)) {
	timeout := o.CallTimeout
	if timeout <= 0 {
		timeout = DefaultCallTimeout
	}
	mcp.AddTool(s, t, func(ctx context.Context, req *mcp.CallToolRequest, in In) (*mcp.CallToolResult, Out, error) {
		var zero Out
		if o.Token != nil {
			tok, err := o.Token(ctx, req)
			if err != nil {
				return nil, zero, err
			}
			if tok != "" {
				ctx = client.WithCallToken(ctx, tok)
			}
		}
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		out, err := call(ctx, in)
		if err != nil {
			return nil, zero, err
		}
		return nil, out, nil
	})
}

// drain reads a Range stream to its end. An error part-way fails the whole
// call: a partial log presented as complete would mislead the model.
func drain(recv func() (*episodicv1.Event, error)) ([]Event, error) {
	events := []Event{}
	for {
		ev, err := recv()
		if errors.Is(err, io.EOF) {
			return events, nil
		}
		if err != nil {
			return nil, err
		}
		events = append(events, Event{
			Cursor: ev.GetCursor(), Type: ev.GetType(), Role: ev.GetRole(),
			SessionID: ev.GetSessionId(), Payload: string(ev.GetPayload()),
		})
	}
}

func subgraph(nodes []*graphv1.Node, edges []*graphv1.Edge) Subgraph {
	out := Subgraph{Nodes: make([]Node, 0, len(nodes)), Edges: make([]Edge, 0, len(edges))}
	for _, n := range nodes {
		out.Nodes = append(out.Nodes, Node{ID: n.GetId(), Labels: n.GetLabels()})
	}
	for _, e := range edges {
		out.Edges = append(out.Edges, Edge{ID: e.GetId(), Type: e.GetType(), From: e.GetFrom(), To: e.GetTo()})
	}
	return out
}
