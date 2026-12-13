package recall

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	contextv1 "github.com/vibed-project/mindD/gen/mindd/context/v1"
	episodicv1 "github.com/vibed-project/mindD/gen/mindd/episodic/v1"
	graphv1 "github.com/vibed-project/mindD/gen/mindd/graph/v1"
	kvv1 "github.com/vibed-project/mindD/gen/mindd/kv/v1"
	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
)

// fake is a Backend over fixed data. fail maps a namespace to the error
// every read of it returns; slow namespaces block until their deadline.
type fake struct {
	mu       sync.Mutex
	records  map[string][]*semanticv1.Record // namespace → hits in rank order
	graphs   map[string]map[string]*graphv1.Subgraph
	events   map[string][]*episodicv1.Event // newest first
	values   map[string][]*kvv1.KVItem
	fail     map[string]error
	slow     map[string]bool
	searches []*semanticv1.SearchRequest
}

func (f *fake) check(ctx context.Context, ns string) error {
	if f.slow[ns] {
		<-ctx.Done()
		return status.FromContextError(ctx.Err()).Err()
	}
	return f.fail[ns]
}

func (f *fake) Search(ctx context.Context, req *semanticv1.SearchRequest) (*semanticv1.SearchResponse, error) {
	f.mu.Lock()
	f.searches = append(f.searches, req)
	f.mu.Unlock()
	if err := f.check(ctx, req.GetNamespace()); err != nil {
		return nil, err
	}
	resp := &semanticv1.SearchResponse{}
	for i, r := range f.records[req.GetNamespace()] {
		if i == int(req.GetTopK()) {
			break
		}
		resp.Hits = append(resp.Hits, &semanticv1.Hit{Record: r, Score: 1 - float32(i)/10})
	}
	return resp, nil
}

func (f *fake) Traverse(ctx context.Context, req *graphv1.TraverseRequest) (*graphv1.Subgraph, error) {
	if err := f.check(ctx, req.GetNamespace()); err != nil {
		return nil, err
	}
	sub, ok := f.graphs[req.GetNamespace()][req.GetStartId()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "node %q not found", req.GetStartId())
	}
	return sub, nil
}

func (f *fake) RecentEvents(ctx context.Context, req *episodicv1.RangeRequest) ([]*episodicv1.Event, error) {
	if err := f.check(ctx, req.GetNamespace()); err != nil {
		return nil, err
	}
	var out []*episodicv1.Event
	for _, e := range f.events[req.GetNamespace()] {
		if e.GetSessionId() == req.GetSessionId() && len(out) < int(req.GetLimit()) {
			out = append(out, e)
		}
	}
	return out, nil
}

func (f *fake) MultiGet(ctx context.Context, req *kvv1.MultiGetRequest) (*kvv1.MultiGetResponse, error) {
	if err := f.check(ctx, req.GetNamespace()); err != nil {
		return nil, err
	}
	resp := &kvv1.MultiGetResponse{}
	for _, it := range f.values[req.GetNamespace()] {
		for _, k := range req.GetKeys() {
			if it.GetKey() == k {
				resp.Items = append(resp.Items, it)
				break
			}
		}
	}
	return resp, nil
}

func rec(id, text string) *semanticv1.Record {
	return &semanticv1.Record{
		Id: id, Content: text, Version: 1, CreatedAt: timestamppb.New(t0),
		Metadata: map[string]string{"title": "T " + id},
	}
}

func newFake() *fake {
	return &fake{
		records: map[string][]*semanticv1.Record{
			"docs":   {rec("alice", "Alice leads the platform team."), rec("d1", "The platform runs on Kubernetes.")},
			"memory": {rec("m1", "The user prefers short answers.")},
		},
		graphs: map[string]map[string]*graphv1.Subgraph{
			"kg": {"alice": {
				Nodes: []*graphv1.Node{
					{Id: "alice", Labels: []string{"Person"}, Props: map[string]string{"name": "Alice"}},
					{Id: "platform", Labels: []string{"Team"}},
				},
				Edges: []*graphv1.Edge{{Id: "e1", Type: "LEADS", From: "alice", To: "platform"}},
			}},
		},
		events: map[string][]*episodicv1.Event{"sessions": {
			{Id: "ev2", Cursor: 2, SessionId: "s1", Role: "user", Type: "message", Payload: []byte("and the team?"), Timestamp: timestamppb.New(t0.Add(time.Minute))},
			{Id: "ev1", Cursor: 1, SessionId: "s1", Role: "user", Type: "message", Payload: []byte("who leads platform?"), Timestamp: timestamppb.New(t0)},
			{Id: "other", Cursor: 3, SessionId: "s2", Payload: []byte("not this session")},
		}},
		values: map[string][]*kvv1.KVItem{"profile": {{Key: "lang", Value: []byte("de"), Version: 3}}},
		fail:   map[string]error{},
		slow:   map[string]bool{},
	}
}

func newService(f *fake) *Service {
	return &Service{Backend: f, Config: Config{
		Scopes: Scopes{
			Semantic: []string{"docs", "memory"}, Graph: []string{"kg"}, Episodic: []string{"sessions"},
			KV: []KVKeys{{Namespace: "profile", Keys: []string{"lang", "missing"}}},
		},
		LaneTimeout: 200 * time.Millisecond,
	}}
}

func withToken(token string) context.Context {
	return metadata.NewIncomingContext(context.Background(), metadata.Pairs("x-mindd-capability", "Bearer "+token))
}

func refs(resp *contextv1.RecallResponse) []string {
	out := make([]string, len(resp.GetItems()))
	for i, it := range resp.GetItems() {
		r := it.GetRef()
		out[i] = fmt.Sprintf("%s/%s/%s", r.GetBlock(), r.GetNamespace(), r.GetId())
	}
	return out
}

func TestRecallAllLanes(t *testing.T) {
	s := newService(newFake())
	resp, err := s.Recall(withToken("t"), &contextv1.RecallRequest{Query: "who leads platform", SessionId: "s1", Explain: true})
	require.NoError(t, err)
	assert.Empty(t, resp.GetWarnings())
	assert.ElementsMatch(t, []string{
		"semantic/docs/alice", "semantic/docs/d1", "semantic/memory/m1",
		"graph/kg/alice", "graph/kg/platform", "graph/kg/e1",
		"episodic/sessions/ev2", "episodic/sessions/ev1", "kv/profile/lang",
	}, refs(resp))

	byRef := map[string]*contextv1.Item{}
	for i, it := range resp.GetItems() {
		byRef[refs(resp)[i]] = it
		if i > 0 {
			assert.GreaterOrEqual(t, resp.GetItems()[i-1].GetScore(), it.GetScore(), "ranked best first")
		}
	}
	p := byRef["semantic/docs/alice"]
	assert.Equal(t, contextv1.Item_KIND_PASSAGE, p.GetKind())
	assert.Equal(t, "T alice", p.GetTitle())
	assert.Equal(t, "agent", p.GetOrigin(), "unmarked records were written by an agent")
	assert.Equal(t, "1", p.GetRef().GetVersion())
	assert.Equal(t, "Person alice\nname: Alice", byRef["graph/kg/alice"].GetText())
	assert.Equal(t, contextv1.Item_KIND_ENTITY, byRef["graph/kg/alice"].GetKind())
	assert.Equal(t, "alice LEADS platform", byRef["graph/kg/e1"].GetText())
	assert.Equal(t, contextv1.Item_KIND_RELATION, byRef["graph/kg/e1"].GetKind())
	assert.Equal(t, "[2026-12-01T00:01:00Z] user message\nand the team?", byRef["episodic/sessions/ev2"].GetText())
	assert.Equal(t, "2", byRef["episodic/sessions/ev2"].GetRef().GetVersion(), "an event's version is its cursor")
	assert.Equal(t, "lang: de", byRef["kv/profile/lang"].GetText())
	assert.Equal(t, contextv1.Item_KIND_PROFILE, byRef["kv/profile/lang"].GetKind())

	// The graph seed "alice" is both a passage and a node: two items, and
	// the passage was found by the semantic lane only.
	assert.Equal(t, []contextv1.Lane{contextv1.Lane_LANE_SEMANTIC}, p.GetLanes())

	require.NotNil(t, resp.GetExplain())
	assert.Len(t, resp.GetExplain().GetItems(), len(resp.GetItems()))
	assert.Len(t, resp.GetExplain().GetLanes(), 5, "two semantic namespaces, graph, episodic, kv")
	for _, l := range resp.GetExplain().GetLanes() {
		assert.Equal(t, "OK", l.GetCode())
	}
	var tokens uint32
	for _, it := range resp.GetItems() {
		tokens += it.GetApproxTokens()
	}
	assert.Equal(t, tokens, resp.GetApproxTokens())
}

func TestRecallSemanticRequest(t *testing.T) {
	f := newFake()
	s := newService(f)
	asOf := timestamppb.New(t0)
	_, err := s.Recall(withToken("t"), &contextv1.RecallRequest{
		Query: "q", Lanes: []contextv1.Lane{contextv1.Lane_LANE_SEMANTIC}, AsOf: asOf,
		Filter: map[string]string{"source": "wiki"}, Budget: &contextv1.Budget{SemanticK: 500},
		Scopes: &contextv1.Scopes{Semantic: []string{"docs"}},
	})
	require.NoError(t, err)
	require.Len(t, f.searches, 1)
	got := f.searches[0]
	assert.Equal(t, "docs", got.GetNamespace())
	assert.Equal(t, uint32(CapSemanticK), got.GetTopK(), "capped")
	assert.Equal(t, semanticv1.SearchMode_SEARCH_MODE_HYBRID, got.GetMode())
	assert.Equal(t, map[string]string{"source": "wiki"}, got.GetFilter())
	assert.True(t, got.GetAsOf().AsTime().Equal(t0))
	assert.True(t, got.GetIncludePayload())
}

// A lane that fails, in one namespace or all, leaves a warning and the rest
// of the bundle; a token the server refuses fails the call.
func TestRecallLaneFailures(t *testing.T) {
	cases := []struct {
		name      string
		setup     func(f *fake)
		code      codes.Code // of the call
		warnings  map[string]string
		missing   []string
		mustExist []string
	}{
		{
			name:      "one semantic namespace denied",
			setup:     func(f *fake) { f.fail["memory"] = status.Error(codes.PermissionDenied, "no access to memory") },
			warnings:  map[string]string{"memory": "PERMISSION_DENIED"},
			missing:   []string{"semantic/memory/m1"},
			mustExist: []string{"semantic/docs/alice", "graph/kg/alice", "kv/profile/lang"},
		},
		{
			name:      "graph namespace unknown",
			setup:     func(f *fake) { f.fail["kg"] = status.Error(codes.NotFound, `namespace "kg" not configured`) },
			warnings:  map[string]string{"kg": "NOT_FOUND"},
			missing:   []string{"graph/kg/alice"},
			mustExist: []string{"semantic/docs/alice"},
		},
		{
			name:      "episodic too slow",
			setup:     func(f *fake) { f.slow["sessions"] = true },
			warnings:  map[string]string{"sessions": "DEADLINE_EXCEEDED"},
			missing:   []string{"episodic/sessions/ev1"},
			mustExist: []string{"semantic/docs/alice", "kv/profile/lang"},
		},
		{
			name: "every lane fails: an empty bundle with warnings",
			setup: func(f *fake) {
				for _, ns := range []string{"docs", "memory", "kg", "sessions", "profile"} {
					f.fail[ns] = status.Error(codes.Unavailable, "down")
				}
			},
			warnings: map[string]string{"docs": "UNAVAILABLE", "memory": "UNAVAILABLE", "sessions": "UNAVAILABLE", "profile": "UNAVAILABLE"},
		},
		{
			name:  "the caller's token is refused",
			setup: func(f *fake) { f.fail["docs"] = status.Error(codes.Unauthenticated, "token expired") },
			code:  codes.Unauthenticated,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFake()
			c.setup(f)
			resp, err := newService(f).Recall(withToken("t"), &contextv1.RecallRequest{Query: "q", SessionId: "s1"})
			if c.code != codes.OK {
				require.Error(t, err)
				assert.Equal(t, c.code, status.Code(err))
				return
			}
			require.NoError(t, err)
			got := map[string]string{}
			for _, w := range resp.GetWarnings() {
				got[w.GetNamespace()] = w.GetCode()
				assert.NotEmpty(t, w.GetMessage())
			}
			assert.Equal(t, c.warnings, got)
			for _, r := range c.missing {
				assert.NotContains(t, refs(resp), r)
			}
			for _, r := range c.mustExist {
				assert.Contains(t, refs(resp), r)
			}
		})
	}
}

func TestRecallNeedsToken(t *testing.T) {
	s := newService(newFake())
	_, err := s.Recall(context.Background(), &contextv1.RecallRequest{Query: "q"})
	assert.Equal(t, codes.Unauthenticated, status.Code(err))

	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer abc"))
	_, err = s.Recall(ctx, &contextv1.RecallRequest{Query: "q"})
	require.NoError(t, err, "an Authorization header works too")

	for _, v := range []string{"Bearer ", "bearer", "  "} {
		ctx = metadata.NewIncomingContext(context.Background(), metadata.Pairs("x-mindd-capability", v))
		_, err = s.Recall(ctx, &contextv1.RecallRequest{Query: "q"})
		assert.Equal(t, codes.Unauthenticated, status.Code(err), "%q", v)
	}
}

func TestRecallInvalid(t *testing.T) {
	s := newService(newFake())
	s.Config.Scopes.KV = nil // else the default kv keys make an empty request valid
	many := make([]string, CapNamespaces+1)
	for i := range many {
		many[i] = fmt.Sprintf("ns%d", i)
	}
	for name, req := range map[string]*contextv1.RecallRequest{
		"nothing to recall":        {},
		"episodic without session": {Lanes: []contextv1.Lane{contextv1.Lane_LANE_EPISODIC}},
		"semantic without query":   {Lanes: []contextv1.Lane{contextv1.Lane_LANE_SEMANTIC}},
		"unspecified lane":         {Query: "q", Lanes: []contextv1.Lane{contextv1.Lane_LANE_UNSPECIFIED}},
		"too many namespaces":      {Query: "q", Scopes: &contextv1.Scopes{Semantic: many}},
		"empty namespace":          {Query: "q", Scopes: &contextv1.Scopes{Semantic: []string{""}}},
		"kv entry without keys":    {Lanes: []contextv1.Lane{contextv1.Lane_LANE_KV}, Scopes: &contextv1.Scopes{Kv: []*contextv1.KVKeys{{Namespace: "profile"}}}},
		"too many hints":           {Hints: &contextv1.Hints{Entities: many[:MaxSeeds+1]}},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := s.Recall(withToken("t"), req)
			assert.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
		})
	}

	// Without a query, the lanes that need none still run.
	s = newService(newFake())
	resp, err := s.Recall(withToken("t"), &contextv1.RecallRequest{SessionId: "s1"})
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"episodic/sessions/ev2", "episodic/sessions/ev1", "kv/profile/lang"}, refs(resp))

	// Hints alone start the graph lane.
	resp, err = s.Recall(withToken("t"), &contextv1.RecallRequest{
		Lanes: []contextv1.Lane{contextv1.Lane_LANE_GRAPH}, Hints: &contextv1.Hints{Entities: []string{"alice"}},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"graph/kg/alice", "graph/kg/platform", "graph/kg/e1"}, refs(resp))
}

func TestRecallBudget(t *testing.T) {
	s := newService(newFake())
	resp, err := s.Recall(withToken("t"), &contextv1.RecallRequest{Query: "q", SessionId: "s1", Budget: &contextv1.Budget{MaxItems: 3}})
	require.NoError(t, err)
	assert.Len(t, resp.GetItems(), 3)
	assert.Equal(t, uint32(6), resp.GetDropped())

	resp, err = s.Recall(withToken("t"), &contextv1.RecallRequest{Query: "q", Budget: &contextv1.Budget{MaxTokens: 12}})
	require.NoError(t, err)
	assert.LessOrEqual(t, resp.GetApproxTokens(), uint32(12))
	assert.NotZero(t, resp.GetDropped())
}

// The same request against the same memory returns the same bundle, id
// included; another request gets another id.
func TestRecallDeterministic(t *testing.T) {
	s := newService(newFake())
	req := &contextv1.RecallRequest{Query: "who leads platform", SessionId: "s1"}
	first, err := s.Recall(withToken("t"), req)
	require.NoError(t, err)
	for range 20 {
		again, err := s.Recall(withToken("t"), req)
		require.NoError(t, err)
		assert.Equal(t, first.GetBundleId(), again.GetBundleId())
		assert.Equal(t, refs(first), refs(again))
	}
	assert.Regexp(t, `^rb_[0-9a-f]{32}$`, first.GetBundleId())
	other, err := s.Recall(withToken("t"), &contextv1.RecallRequest{Query: "who leads platform", SessionId: "s1", Budget: &contextv1.Budget{MaxItems: 2}})
	require.NoError(t, err)
	assert.NotEqual(t, first.GetBundleId(), other.GetBundleId())
}

type recorder struct {
	mu    sync.Mutex
	lanes []string
	kinds map[string]int
}

func (r *recorder) Lane(lane string, _ time.Duration, code string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lanes = append(r.lanes, lane+":"+code)
}

func (r *recorder) Recall(_ time.Duration, kinds map[string]int, _ int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.kinds = kinds
}

func TestRecallRecords(t *testing.T) {
	f := newFake()
	f.fail["memory"] = status.Error(codes.PermissionDenied, "no")
	r := &recorder{}
	s := newService(f)
	s.Recorder = r
	_, err := s.Recall(withToken("t"), &contextv1.RecallRequest{Query: "q", SessionId: "s1"})
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"semantic:OK", "semantic:PERMISSION_DENIED", "graph:OK", "episodic:OK", "kv:OK"}, r.lanes)
	assert.Equal(t, map[string]int{"passage": 2, "entity": 2, "relation": 1, "event": 2, "profile": 1}, r.kinds)
}
