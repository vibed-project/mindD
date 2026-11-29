package graph_test

import (
	"context"
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	commonv1 "github.com/vibed-project/mindD/gen/mindd/common/v1"
	graphv1 "github.com/vibed-project/mindD/gen/mindd/graph/v1"
	"github.com/vibed-project/mindD/internal/auth"
	"github.com/vibed-project/mindD/internal/graph"
	memdrv "github.com/vibed-project/mindD/internal/graph/drivers/memory"
	"github.com/vibed-project/mindD/internal/lineage"
)

func newTestServer(t *testing.T, cap *auth.Capability) graphv1.GraphClient {
	t.Helper()
	reg := graph.NewRegistry()
	require.NoError(t, reg.Bind("knowledge", memdrv.New(memdrv.Options{})))
	t.Cleanup(func() { _ = reg.Close() })
	return serve(t, graph.NewService(reg, false), cap)
}

// serve runs svc behind a connection whose every call carries cap.
func serve(t *testing.T, svc *graph.Service, cap *auth.Capability) graphv1.GraphClient {
	t.Helper()
	inject := func(ctx context.Context) context.Context {
		if cap == nil {
			return ctx
		}
		return auth.WithCapability(ctx, cap)
	}
	srv := grpc.NewServer(grpc.UnaryInterceptor(
		func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
			return h(inject(ctx), req)
		},
	))
	graphv1.RegisterGraphServer(srv, svc)

	lis := bufconn.Listen(1 << 16)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.GracefulStop()
	})

	conn, err := grpc.NewClient(
		"passthrough:bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return graphv1.NewGraphClient(conn)
}

func fullScope() *auth.Capability {
	return &auth.Capability{Scope: auth.Scope{
		Tenant:           "acme",
		NamespacePattern: []string{"graph/knowledge"},
		AllowedOps:       []string{"*"},
	}}
}

func TestGraph_UpsertTraverseDelete(t *testing.T) {
	c := newTestServer(t, fullScope())
	ctx := context.Background()

	_, err := c.UpsertNodes(ctx, &graphv1.UpsertNodesRequest{Namespace: "knowledge", Nodes: []*graphv1.Node{
		{Id: "a", Labels: []string{"Person"}},
		{Id: "b", Labels: []string{"Person"}},
	}})
	require.NoError(t, err)
	_, err = c.UpsertEdges(ctx, &graphv1.UpsertEdgesRequest{Namespace: "knowledge", Edges: []*graphv1.Edge{
		{Id: "e1", Type: "KNOWS", From: "a", To: "b"},
	}})
	require.NoError(t, err)

	n, err := c.GetNode(ctx, &graphv1.GetNodeRequest{Namespace: "knowledge", Id: "a"})
	require.NoError(t, err)
	assert.Equal(t, "a", n.GetId())

	sub, err := c.Traverse(ctx, &graphv1.TraverseRequest{
		Namespace: "knowledge", StartId: "a", Direction: graphv1.Direction_DIRECTION_OUT, Depth: 2, MaxNodes: 100,
	})
	require.NoError(t, err)
	assert.Len(t, sub.GetNodes(), 2)

	del, err := c.DeleteNode(ctx, &graphv1.DeleteNodeRequest{Namespace: "knowledge", Id: "a", Cascade: true})
	require.NoError(t, err)
	assert.True(t, del.GetExisted())
}

func TestGraph_InvalidArgs(t *testing.T) {
	c := newTestServer(t, fullScope())
	ctx := context.Background()

	_, err := c.UpsertNodes(ctx, &graphv1.UpsertNodesRequest{Namespace: "knowledge", Nodes: []*graphv1.Node{{Id: ""}}})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))

	_, err = c.UpsertEdges(ctx, &graphv1.UpsertEdgesRequest{Namespace: "knowledge", Edges: []*graphv1.Edge{
		{Id: "e", Type: "KNOWS", From: "a"}, // missing To
	}})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestGraph_DepthClampedServerSide(t *testing.T) {
	c := newTestServer(t, fullScope())
	ctx := context.Background()

	// Chain n0 -> n1 -> ... -> n7 (8 nodes).
	nodes := make([]*graphv1.Node, 8)
	edges := make([]*graphv1.Edge, 7)
	for i := 0; i < 8; i++ {
		nodes[i] = &graphv1.Node{Id: id(i)}
	}
	for i := 0; i < 7; i++ {
		edges[i] = &graphv1.Edge{Id: "e" + id(i), Type: "NEXT", From: id(i), To: id(i + 1)}
	}
	_, err := c.UpsertNodes(ctx, &graphv1.UpsertNodesRequest{Namespace: "knowledge", Nodes: nodes})
	require.NoError(t, err)
	_, err = c.UpsertEdges(ctx, &graphv1.UpsertEdgesRequest{Namespace: "knowledge", Edges: edges})
	require.NoError(t, err)

	// Requesting depth 100 is clamped to the server max (5), so only n0..n5.
	sub, err := c.Traverse(ctx, &graphv1.TraverseRequest{
		Namespace: "knowledge", StartId: "n0", Direction: graphv1.Direction_DIRECTION_OUT, Depth: 100, MaxNodes: 1000,
	})
	require.NoError(t, err)
	assert.Len(t, sub.GetNodes(), 6, "depth clamped to 5 hops → 6 nodes")
}

func TestGraph_AuthDenied(t *testing.T) {
	// Capability scoped to a different namespace.
	cap := &auth.Capability{Scope: auth.Scope{
		Tenant: "acme", NamespacePattern: []string{"graph/other"}, AllowedOps: []string{"*"},
	}}
	c := newTestServer(t, cap)
	_, err := c.GetNode(context.Background(), &graphv1.GetNodeRequest{Namespace: "knowledge", Id: "a"})
	assert.Equal(t, codes.PermissionDenied, status.Code(err))
}

func id(i int) string { return "n" + string(rune('0'+i)) }

func artifactRef() *commonv1.Ref {
	return &commonv1.Ref{Block: "artifact", Namespace: "knowledge", Id: "report"}
}

// listAllDerived follows page tokens and returns what each page held.
func listAllDerived(t *testing.T, c graphv1.GraphClient, limit uint32) (nodes, edges []string) {
	t.Helper()
	token := ""
	for page := 0; ; page++ {
		require.Less(t, page, 20, "paging does not terminate")
		resp, err := c.ListDerived(context.Background(), &graphv1.ListDerivedRequest{
			Namespace: "knowledge", Ref: artifactRef(), Limit: limit, PageToken: token,
		})
		require.NoError(t, err)
		n := len(resp.GetNodeIds()) + len(resp.GetEdgeIds())
		if limit > 0 {
			require.LessOrEqual(t, n, int(limit), "limit bounds nodes and edges together")
		}
		if token = resp.GetNextPageToken(); token == "" {
			return append(nodes, resp.GetNodeIds()...), append(edges, resp.GetEdgeIds()...)
		}
		require.Equal(t, int(limit), n, "only the last page may be short")
		nodes = append(nodes, resp.GetNodeIds()...)
		edges = append(edges, resp.GetEdgeIds()...)
	}
}

// Every page size is tried for several mixes of nodes and edges, so that a page
// boundary falls before, on and after the change from nodes to edges.
func TestGraph_ListDerived_Paging(t *testing.T) {
	for _, mix := range []struct{ nodes, edges int }{{0, 0}, {3, 0}, {0, 3}, {3, 3}, {1, 4}, {4, 1}} {
		c := newTestServer(t, fullScope())
		ctx := context.Background()
		var wantNodes, wantEdges []string
		var nodes []*graphv1.Node
		var edges []*graphv1.Edge
		for i := range mix.nodes {
			wantNodes = append(wantNodes, id(i))
			nodes = append(nodes, &graphv1.Node{Id: id(i), DerivedFrom: []*commonv1.Ref{artifactRef()}})
		}
		for i := range mix.edges {
			wantEdges = append(wantEdges, "e"+id(i))
			edges = append(edges, &graphv1.Edge{
				Id: "e" + id(i), Type: "T", From: "a", To: "b", DerivedFrom: []*commonv1.Ref{artifactRef()},
			})
		}
		_, err := c.UpsertNodes(ctx, &graphv1.UpsertNodesRequest{Namespace: "knowledge", Nodes: nodes})
		require.NoError(t, err)
		_, err = c.UpsertEdges(ctx, &graphv1.UpsertEdgesRequest{Namespace: "knowledge", Edges: edges})
		require.NoError(t, err)

		for limit := uint32(0); limit <= uint32(mix.nodes+mix.edges)+1; limit++ {
			gotNodes, gotEdges := listAllDerived(t, c, limit)
			assert.Equal(t, wantNodes, gotNodes, "%+v limit %d", mix, limit)
			assert.Equal(t, wantEdges, gotEdges, "%+v limit %d", mix, limit)
		}
	}
}

func TestGraph_ListDerived(t *testing.T) {
	c := newTestServer(t, fullScope())
	ctx := context.Background()
	ref := artifactRef()
	ref.Version, ref.Fragment = "sha", "page=1"
	_, err := c.UpsertNodes(ctx, &graphv1.UpsertNodesRequest{Namespace: "knowledge", Nodes: []*graphv1.Node{
		{Id: "a", DerivedFrom: []*commonv1.Ref{ref}}, {Id: "b"},
	}})
	require.NoError(t, err)
	_, err = c.UpsertEdges(ctx, &graphv1.UpsertEdgesRequest{Namespace: "knowledge", Edges: []*graphv1.Edge{
		{Id: "e", Type: "T", From: "a", To: "b", DerivedFrom: []*commonv1.Ref{ref}},
	}})
	require.NoError(t, err)

	resp, err := c.ListDerived(ctx, &graphv1.ListDerivedRequest{Namespace: "knowledge", Ref: artifactRef()})
	require.NoError(t, err)
	assert.Equal(t, []string{"a"}, resp.GetNodeIds())
	assert.Equal(t, []string{"e"}, resp.GetEdgeIds())
	assert.Empty(t, resp.GetNodes(), "records only when asked for")
	assert.Empty(t, resp.GetEdges())

	resp, err = c.ListDerived(ctx, &graphv1.ListDerivedRequest{
		Namespace: "knowledge", Ref: artifactRef(), IncludeRecords: true,
	})
	require.NoError(t, err)
	require.Len(t, resp.GetNodes(), 1)
	require.Len(t, resp.GetEdges(), 1)
	for _, got := range [][]*commonv1.Ref{resp.GetNodes()[0].GetDerivedFrom(), resp.GetEdges()[0].GetDerivedFrom()} {
		require.Len(t, got, 1)
		assert.Equal(t, "sha", got[0].GetVersion())
		assert.Equal(t, "page=1", got[0].GetFragment())
	}

	for name, req := range map[string]*graphv1.ListDerivedRequest{
		"no ref":          {Namespace: "knowledge"},
		"incomplete ref":  {Namespace: "knowledge", Ref: &commonv1.Ref{Block: "artifact", Id: "x"}},
		"bad token":       {Namespace: "knowledge", Ref: artifactRef(), PageToken: "!"},
		"foreign section": {Namespace: "knowledge", Ref: artifactRef(), PageToken: lineage.PageToken('r', "a")},
	} {
		_, err := c.ListDerived(ctx, req)
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "%s: %v", name, err)
	}
}

// A bad reference rejects the whole upsert.
func TestGraph_InvalidLineage(t *testing.T) {
	c := newTestServer(t, fullScope())
	ctx := context.Background()
	many := make([]*commonv1.Ref, lineage.MaxRefs+1)
	for i := range many {
		many[i] = artifactRef()
	}
	for name, refs := range map[string][]*commonv1.Ref{
		"too many": many,
		"no block": {{Namespace: "n", Id: "i"}},
	} {
		_, err := c.UpsertNodes(ctx, &graphv1.UpsertNodesRequest{Namespace: "knowledge", Nodes: []*graphv1.Node{
			{Id: "plain"}, {Id: "derived", DerivedFrom: refs},
		}})
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "%s: %v", name, err)
		_, err = c.GetNode(ctx, &graphv1.GetNodeRequest{Namespace: "knowledge", Id: "plain"})
		assert.Equal(t, codes.NotFound, status.Code(err), "the valid node must not be written either")
		_, err = c.UpsertEdges(ctx, &graphv1.UpsertEdgesRequest{Namespace: "knowledge", Edges: []*graphv1.Edge{
			{Id: "e", Type: "T", From: "a", To: "b", DerivedFrom: refs},
		}})
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "%s: %v", name, err)
	}
}

func TestGraph_ListDerived_NeedsQueryOp(t *testing.T) {
	for op, want := range map[auth.Op]codes.Code{
		auth.OpGraphQuery: codes.OK,
		auth.OpGraphGet:   codes.PermissionDenied,
	} {
		cap := fullScope()
		cap.Scope.AllowedOps = []string{string(op)}
		c := newTestServer(t, cap)
		_, err := c.ListDerived(context.Background(),
			&graphv1.ListDerivedRequest{Namespace: "knowledge", Ref: artifactRef()})
		assert.Equal(t, want, status.Code(err), "%s: %v", op, err)
	}
}

// Graph tenants are separated by namespace, which the lookup must respect.
func TestGraph_ListDerived_TenantIsolation(t *testing.T) {
	reg := graph.NewRegistry()
	require.NoError(t, reg.Bind("knowledge", memdrv.New(memdrv.Options{})))
	t.Cleanup(func() { _ = reg.Close() })
	svc := graph.NewService(reg, true)
	tenant := func(name string) graphv1.GraphClient {
		cap := fullScope()
		cap.Scope.Tenant = name
		return serve(t, svc, cap)
	}
	acme, beta := tenant("acme"), tenant("beta")
	ctx := context.Background()
	for name, c := range map[string]graphv1.GraphClient{"acme": acme, "beta": beta} {
		_, err := c.UpsertNodes(ctx, &graphv1.UpsertNodesRequest{Namespace: "knowledge", Nodes: []*graphv1.Node{
			{Id: name, DerivedFrom: []*commonv1.Ref{artifactRef()}},
		}})
		require.NoError(t, err)
	}
	for name, c := range map[string]graphv1.GraphClient{"acme": acme, "beta": beta} {
		nodes, edges := listAllDerived(t, c, 10)
		assert.Equal(t, []string{name}, nodes)
		assert.Empty(t, edges)
	}
}
