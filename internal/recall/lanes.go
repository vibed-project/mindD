package recall

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/vibed-project/mindD/gen/mindd/common/v1"
	contextv1 "github.com/vibed-project/mindD/gen/mindd/context/v1"
	episodicv1 "github.com/vibed-project/mindD/gen/mindd/episodic/v1"
	graphv1 "github.com/vibed-project/mindD/gen/mindd/graph/v1"
	kvv1 "github.com/vibed-project/mindD/gen/mindd/kv/v1"
	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
	"github.com/vibed-project/mindD/pkg/client"
)

// Backend is the part of mindd's API recall reads. Every call's context
// carries the caller's token.
type Backend interface {
	Search(ctx context.Context, req *semanticv1.SearchRequest) (*semanticv1.SearchResponse, error)
	Traverse(ctx context.Context, req *graphv1.TraverseRequest) (*graphv1.Subgraph, error)
	// RecentEvents returns a Range's events, in the order the stream gives.
	RecentEvents(ctx context.Context, req *episodicv1.RangeRequest) ([]*episodicv1.Event, error)
	MultiGet(ctx context.Context, req *kvv1.MultiGetRequest) (*kvv1.MultiGetResponse, error)
}

// ClientBackend reads through a mindd client. The client must have no token
// source of its own: each call sends the token on its context.
type ClientBackend struct{ Client *client.Client }

// Search implements Backend.
func (b ClientBackend) Search(ctx context.Context, req *semanticv1.SearchRequest) (*semanticv1.SearchResponse, error) {
	return b.Client.Semantic().Search(ctx, req)
}

// Traverse implements Backend.
func (b ClientBackend) Traverse(ctx context.Context, req *graphv1.TraverseRequest) (*graphv1.Subgraph, error) {
	return b.Client.Graph().Traverse(ctx, req)
}

// RecentEvents implements Backend.
func (b ClientBackend) RecentEvents(ctx context.Context, req *episodicv1.RangeRequest) ([]*episodicv1.Event, error) {
	var out []*episodicv1.Event
	for ev, err := range b.Client.RangeEvents(ctx, req) {
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, nil
}

// MultiGet implements Backend.
func (b ClientBackend) MultiGet(ctx context.Context, req *kvv1.MultiGetRequest) (*kvv1.MultiGetResponse, error) {
	return b.Client.KV().MultiGet(ctx, req)
}

// candidate is an item some lane found, before fusion.
type candidate struct {
	key  string // see itemKey: the same thing found twice is one item
	item *contextv1.Item
	raw  float64 // the lane's own score, for explain
	// Passages only: the document and revision, to keep the newest.
	docKey, docRev string
}

// list is one lane's ranking in one namespace.
type list struct {
	lane      contextv1.Lane
	namespace string
	cands     []*candidate
	latency   time.Duration
	err       error
}

// itemKey identifies what an item is. The kind is part of it because a graph
// node and a graph edge may share an id.
func itemKey(it *contextv1.Item) string {
	r := it.GetRef()
	return r.GetBlock() + "\x00" + r.GetNamespace() + "\x00" + it.GetKind().String() + "\x00" + r.GetId()
}

func newCandidate(it *contextv1.Item, raw float64) *candidate {
	it.ApproxTokens = uint32(approxTokens(it.GetText())) //nolint:gosec // bounded by the text length
	return &candidate{key: itemKey(it), item: it, raw: raw}
}

// origin is who wrote a record: its "origin" metadata, else an agent, since
// only ingest and model steps mark what they write.
func origin(meta map[string]string) string {
	if o := meta["origin"]; o != "" {
		return o
	}
	return "agent"
}

func version(v uint64) string {
	if v == 0 {
		return ""
	}
	return strconv.FormatUint(v, 10)
}

// run times fn under the lane deadline and records what it returned.
func run(ctx context.Context, timeout time.Duration, lane contextv1.Lane, ns string, fn func(context.Context) ([]*candidate, error)) list {
	start := time.Now()
	lctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cands, err := fn(lctx)
	return list{lane: lane, namespace: ns, cands: cands, err: err, latency: time.Since(start)}
}

type plan struct {
	query    string
	session  string
	asOf     *timestamppb.Timestamp
	filter   map[string]string
	hints    []string
	budget   Budget
	scopes   Scopes
	semantic bool
	graph    bool
	episodic bool
	kv       bool
}

func (s *Service) semanticLane(ctx context.Context, p plan, ns string) list {
	return run(ctx, s.Config.laneTimeout(), contextv1.Lane_LANE_SEMANTIC, ns, func(ctx context.Context) ([]*candidate, error) {
		resp, err := s.Backend.Search(ctx, &semanticv1.SearchRequest{
			Namespace: ns, QueryText: p.query, TopK: uint32(p.budget.SemanticK), //nolint:gosec // capped
			Filter: p.filter, IncludePayload: true, AsOf: p.asOf, Mode: s.Config.semanticMode(),
		})
		if err != nil {
			return nil, err
		}
		out := make([]*candidate, 0, len(resp.GetHits()))
		for _, h := range resp.GetHits() {
			r := h.GetRecord()
			meta := r.GetMetadata()
			c := newCandidate(&contextv1.Item{
				Ref:  &commonv1.Ref{Block: "semantic", Namespace: ns, Id: r.GetId(), Version: version(r.GetVersion())},
				Kind: contextv1.Item_KIND_PASSAGE, Text: r.GetContent(), Payload: r.GetPayload(), Metadata: meta,
				ValidFrom: r.GetValidFrom(), ValidTo: r.GetValidTo(), CreatedAt: r.GetCreatedAt(),
				DerivedFrom: r.GetDerivedFrom(), DocId: r.GetDocId(), Uri: r.GetUri(), Title: meta["title"],
				Origin: origin(meta),
			}, float64(h.GetScore()))
			if r.GetDocId() != "" {
				c.docKey, c.docRev = ns+"\x00"+r.GetDocId(), meta["doc_rev"]
			}
			out = append(out, c)
		}
		return out, nil
	})
}

// graphLane starts from the hinted ids and the semantic hits whose ids are
// node ids, and returns each seed's neighborhood: hinted seeds first, then
// seeds in semantic rank order, each node before the edges around it.
func (s *Service) graphLane(ctx context.Context, p plan, ns string, semanticIDs []string) list {
	return run(ctx, s.Config.laneTimeout(), contextv1.Lane_LANE_GRAPH, ns, func(ctx context.Context) ([]*candidate, error) {
		seeds := make([]string, 0, MaxSeeds)
		seen := map[string]bool{}
		for _, id := range append(append([]string{}, p.hints...), semanticIDs...) {
			if id != "" && !seen[id] && len(seeds) < MaxSeeds {
				seen[id] = true
				seeds = append(seeds, id)
			}
		}
		subs := make([]*graphv1.Subgraph, len(seeds))
		errs := make([]error, len(seeds))
		var wg sync.WaitGroup
		for i, id := range seeds {
			wg.Go(func() {
				subs[i], errs[i] = s.Backend.Traverse(ctx, &graphv1.TraverseRequest{
					Namespace: ns, StartId: id, Depth: uint32(p.budget.GraphDepth), //nolint:gosec // capped
					MaxNodes: uint32(p.budget.GraphNodes), AsOf: p.asOf, //nolint:gosec // capped
				})
			})
		}
		wg.Wait()
		var out []*candidate
		nodes, edges := 0, 0
		have := map[string]bool{}
		for i := range seeds {
			switch {
			case errs[i] == nil:
			case notANode(errs[i]):
				continue // most semantic ids are not nodes
			default:
				return nil, errs[i]
			}
			for _, n := range subs[i].GetNodes() {
				c := newCandidate(&contextv1.Item{
					Ref:  &commonv1.Ref{Block: "graph", Namespace: ns, Id: n.GetId()},
					Kind: contextv1.Item_KIND_ENTITY, Text: nodeText(n), Metadata: n.GetProps(),
					CreatedAt: n.GetCreatedAt(), DerivedFrom: n.GetDerivedFrom(), Origin: origin(n.GetProps()),
				}, 0)
				if !have[c.key] && nodes < p.budget.GraphNodes {
					have[c.key] = true
					nodes++
					out = append(out, c)
				}
			}
			for _, e := range subs[i].GetEdges() {
				c := newCandidate(&contextv1.Item{
					// A graph ref names a node by convention; the kind says this
					// one is an edge.
					Ref:  &commonv1.Ref{Block: "graph", Namespace: ns, Id: e.GetId()},
					Kind: contextv1.Item_KIND_RELATION, Text: edgeText(e), Metadata: e.GetProps(),
					ValidFrom: e.GetValidFrom(), ValidTo: e.GetValidTo(), CreatedAt: e.GetCreatedAt(),
					DerivedFrom: e.GetDerivedFrom(), Origin: origin(e.GetProps()),
				}, 0)
				if !have[c.key] && edges < p.budget.GraphNodes {
					have[c.key] = true
					edges++
					out = append(out, c)
				}
			}
		}
		return out, nil
	})
}

// notANode tells a seed that is no node from a namespace that does not
// exist: mindd answers NotFound to both, and names the namespace in the
// second.
func notANode(err error) bool {
	st := status.Convert(err)
	return st.Code() == codes.NotFound && !strings.HasPrefix(st.Message(), "namespace ")
}

// episodicLane returns the session's latest events, newest first.
func (s *Service) episodicLane(ctx context.Context, p plan, ns string) list {
	return run(ctx, s.Config.laneTimeout(), contextv1.Lane_LANE_EPISODIC, ns, func(ctx context.Context) ([]*candidate, error) {
		evs, err := s.Backend.RecentEvents(ctx, &episodicv1.RangeRequest{
			Namespace: ns, SessionId: p.session, Reverse: true, Limit: uint32(p.budget.EpisodicEvents), //nolint:gosec // capped
			BeforeTime: p.asOf,
		})
		if err != nil {
			return nil, err
		}
		out := make([]*candidate, 0, len(evs))
		for _, e := range evs {
			out = append(out, newCandidate(&contextv1.Item{
				Ref:  &commonv1.Ref{Block: "episodic", Namespace: ns, Id: e.GetId(), Version: version(e.GetCursor())},
				Kind: contextv1.Item_KIND_EVENT, Text: eventText(e), Payload: e.GetPayload(), Metadata: e.GetMetadata(),
				CreatedAt: e.GetTimestamp(), DerivedFrom: e.GetDerivedFrom(), Origin: origin(e.GetMetadata()),
			}, 0))
		}
		return out, nil
	})
}

// kvLane returns the named keys that exist, in the order they were named.
func (s *Service) kvLane(ctx context.Context, keys KVKeys) list {
	return run(ctx, s.Config.laneTimeout(), contextv1.Lane_LANE_KV, keys.Namespace, func(ctx context.Context) ([]*candidate, error) {
		resp, err := s.Backend.MultiGet(ctx, &kvv1.MultiGetRequest{Namespace: keys.Namespace, Keys: keys.Keys})
		if err != nil {
			return nil, err
		}
		byKey := map[string]*kvv1.KVItem{}
		for _, it := range resp.GetItems() {
			byKey[it.GetKey()] = it
		}
		var out []*candidate
		for _, k := range keys.Keys {
			it, ok := byKey[k]
			if !ok {
				continue
			}
			delete(byKey, k) // a key named twice is one item
			out = append(out, newCandidate(&contextv1.Item{
				Ref:  &commonv1.Ref{Block: "kv", Namespace: keys.Namespace, Id: k, Version: version(it.GetVersion())},
				Kind: contextv1.Item_KIND_PROFILE, Text: kvText(it), Payload: it.GetValue(), Metadata: it.GetMetadata(),
				CreatedAt: it.GetCreatedAt(), Origin: origin(it.GetMetadata()),
			}, 0))
		}
		return out, nil
	})
}
