package graphtest

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/graph"
	"github.com/vibed-project/mindD/internal/lineage"
)

var source = lineage.Ref{Block: "artifact", Namespace: "blobs", ID: "report"}

// orderedNodeIDs and orderedEdgeIDs keep the driver's order, unlike nodeIDs and
// edgeIDs, which sort.
func orderedNodeIDs(nodes []graph.Node) []string {
	var out []string
	for _, n := range nodes {
		out = append(out, n.ID)
	}
	return out
}

func orderedEdgeIDs(edges []graph.Edge) []string {
	var out []string
	for _, e := range edges {
		out = append(out, e.ID)
	}
	return out
}

func derivedIDs(t *testing.T, d graph.Driver, namespace string, opts graph.DerivedOptions) (nodes, edges []string) {
	t.Helper()
	ctx := context.Background()
	n, err := d.DerivedNodes(ctx, namespace, opts)
	require.NoError(t, err)
	e, err := d.DerivedEdges(ctx, namespace, opts)
	require.NoError(t, err)
	return orderedNodeIDs(n), orderedEdgeIDs(e)
}

// testLineageRoundTrip checks that references on nodes and edges come back from
// every read path, and that a later write replaces them.
func testLineageRoundTrip(t *testing.T, h Harness) {
	d := h.New(t)
	ctx := context.Background()
	nodeRefs := []lineage.Ref{
		{Block: "artifact", Namespace: "blobs", ID: "report", Version: "abc", Fragment: "page=2"},
		{Block: "kv", Namespace: "n/s", ID: `quote " back \ slash`, Fragment: "ünï"},
	}
	edgeRefs := []lineage.Ref{{Block: "semantic", Namespace: "notes", ID: "chunk-1", Version: "3"}}
	require.NoError(t, d.UpsertNodes(ctx, ns, []graph.Node{
		{ID: "a", DerivedFrom: nodeRefs}, {ID: "b", DerivedFrom: nodeRefs}, {ID: "plain"},
	}))
	require.NoError(t, d.UpsertEdges(ctx, ns, []graph.Edge{
		{ID: "e", Type: "T", From: "a", To: "b", DerivedFrom: edgeRefs},
	}))

	n, err := d.GetNode(ctx, ns, "a")
	require.NoError(t, err)
	assert.Equal(t, nodeRefs, n.DerivedFrom)
	n, err = d.GetNode(ctx, ns, "plain")
	require.NoError(t, err)
	assert.Nil(t, n.DerivedFrom)

	nodes, edges, err := d.Neighbors(ctx, ns, graph.NeighborOptions{NodeID: "a"})
	require.NoError(t, err)
	require.Len(t, nodes, 1)
	require.Len(t, edges, 1)
	assert.Equal(t, nodeRefs, nodes[0].DerivedFrom, "neighbor node")
	assert.Equal(t, edgeRefs, edges[0].DerivedFrom, "neighbor edge")

	sub, err := d.Traverse(ctx, ns, graph.TraverseOptions{StartID: "a", MaxDepth: 1, MaxNodes: 10})
	require.NoError(t, err)
	require.Len(t, sub.Nodes, 2)
	require.Len(t, sub.Edges, 1)
	for _, node := range sub.Nodes {
		assert.Equal(t, nodeRefs, node.DerivedFrom, "traverse node %s", node.ID)
	}
	assert.Equal(t, edgeRefs, sub.Edges[0].DerivedFrom, "traverse edge")

	derivedNodes, err := d.DerivedNodes(ctx, ns, graph.DerivedOptions{Ref: source})
	require.NoError(t, err)
	require.Len(t, derivedNodes, 2)
	assert.Equal(t, nodeRefs, derivedNodes[0].DerivedFrom)
	derivedEdges, err := d.DerivedEdges(ctx, ns, graph.DerivedOptions{Ref: edgeRefs[0]})
	require.NoError(t, err)
	require.Len(t, derivedEdges, 1)
	assert.Equal(t, edgeRefs, derivedEdges[0].DerivedFrom)
	assert.Equal(t, "a", derivedEdges[0].From)

	require.NoError(t, d.UpsertNodes(ctx, ns, []graph.Node{{ID: "a"}}))
	require.NoError(t, d.UpsertEdges(ctx, ns, []graph.Edge{{ID: "e", Type: "T", From: "a", To: "b"}}))
	nodeList, _ := derivedIDs(t, d, ns, graph.DerivedOptions{Ref: source})
	assert.Equal(t, []string{"b"}, nodeList)
	_, edgeList := derivedIDs(t, d, ns, graph.DerivedOptions{Ref: edgeRefs[0]})
	assert.Empty(t, edgeList)
}

func testDerivedMatch(t *testing.T, h Harness) {
	d := h.New(t)
	ctx := context.Background()
	ref := func(block, namespace, id string) lineage.Ref {
		return lineage.Ref{Block: block, Namespace: namespace, ID: id}
	}
	versioned := source
	versioned.Version, versioned.Fragment = "v7", "row=118"
	sets := map[string][]lineage.Ref{
		"exact":           {source},
		"versioned":       {ref("kv", "x", "y"), versioned},
		"other-block":     {ref("kv", "blobs", "report")},
		"other-namespace": {ref("artifact", "other", "report")},
		"other-id":        {ref("artifact", "blobs", "report-2")},
		"split":           {ref("artifact", "blobs", "x"), ref("artifact", "other", "report")},
		"none":            nil,
	}
	for id, refs := range sets {
		require.NoError(t, d.UpsertNodes(ctx, ns, []graph.Node{{ID: id, DerivedFrom: refs}}))
		require.NoError(t, d.UpsertEdges(ctx, ns, []graph.Edge{
			{ID: id, Type: "T", From: "p", To: "q", DerivedFrom: refs},
		}))
	}
	nodes, edges := derivedIDs(t, d, ns, graph.DerivedOptions{Ref: versioned})
	assert.Equal(t, []string{"exact", "versioned"}, nodes)
	assert.Equal(t, []string{"exact", "versioned"}, edges)
	nodes, edges = derivedIDs(t, d, ns, graph.DerivedOptions{Ref: ref("artifact", "blobs", "absent")})
	assert.Empty(t, nodes)
	assert.Empty(t, edges)
}

func testDerivedPaging(t *testing.T, h Harness) {
	d := h.New(t)
	ctx := context.Background()
	for _, id := range []string{"b", "a#2", "_x", "A", "a#10", "a-1", "a", "B"} {
		require.NoError(t, d.UpsertNodes(ctx, ns, []graph.Node{{ID: id, DerivedFrom: []lineage.Ref{source}}}))
		require.NoError(t, d.UpsertEdges(ctx, ns, []graph.Edge{
			{ID: id, Type: "T", From: "p", To: "q", DerivedFrom: []lineage.Ref{source}},
		}))
	}
	want := []string{"A", "B", "_x", "a", "a#10", "a#2", "a-1", "b"}
	nodes, edges := derivedIDs(t, d, ns, graph.DerivedOptions{Ref: source})
	assert.Equal(t, want, nodes)
	assert.Equal(t, want, edges)

	var pagedNodes, pagedEdges []string
	var nodeCursor, edgeCursor string
	for range len(want) {
		n, _ := derivedIDs(t, d, ns, graph.DerivedOptions{Ref: source, StartAfter: nodeCursor, Limit: 3})
		_, e := derivedIDs(t, d, ns, graph.DerivedOptions{Ref: source, StartAfter: edgeCursor, Limit: 3})
		require.LessOrEqual(t, len(n), 3)
		require.LessOrEqual(t, len(e), 3)
		pagedNodes, pagedEdges = append(pagedNodes, n...), append(pagedEdges, e...)
		if len(n) > 0 {
			nodeCursor = n[len(n)-1]
		}
		if len(e) > 0 {
			edgeCursor = e[len(e)-1]
		}
		if len(n) == 0 && len(e) == 0 {
			break
		}
	}
	assert.Equal(t, want, pagedNodes)
	assert.Equal(t, want, pagedEdges)
}

func testDerivedEdgeValidity(t *testing.T, h Harness) {
	d := h.New(t)
	ctx := context.Background()
	now := time.Now()
	refs := []lineage.Ref{source}
	require.NoError(t, d.UpsertNodes(ctx, ns, []graph.Node{{ID: "n", DerivedFrom: refs}}))
	require.NoError(t, d.UpsertEdges(ctx, ns, []graph.Edge{
		{ID: "expired", Type: "T", From: "n", To: "n", DerivedFrom: refs,
			ValidFrom: now.Add(-3 * time.Hour), ValidTo: now.Add(-time.Hour)},
		{ID: "future", Type: "T", From: "n", To: "n", DerivedFrom: refs, ValidFrom: now.Add(time.Hour)},
		{ID: "open", Type: "T", From: "n", To: "n", DerivedFrom: refs},
	}))
	for _, tc := range []struct {
		name    string
		asOf    time.Time
		include bool
		want    []string
	}{
		{name: "now", want: []string{"open"}},
		{name: "past", asOf: now.Add(-2 * time.Hour), want: []string{"expired", "open"}},
		{name: "future", asOf: now.Add(2 * time.Hour), want: []string{"future", "open"}},
		{name: "include invalidated", include: true, want: []string{"expired", "future", "open"}},
	} {
		nodes, edges := derivedIDs(t, d, ns,
			graph.DerivedOptions{Ref: source, AsOf: tc.asOf, IncludeInvalidated: tc.include})
		assert.Equal(t, tc.want, edges, tc.name)
		assert.Equal(t, []string{"n"}, nodes, "nodes have no validity: %s", tc.name)
	}
}

// testDerivedNamespaceIsolation matters because the service isolates graph
// tenants by namespace.
func testDerivedNamespaceIsolation(t *testing.T, h Harness) {
	d := h.New(t)
	ctx := context.Background()
	for _, namespace := range []string{"one", "two"} {
		require.NoError(t, d.UpsertNodes(ctx, namespace, []graph.Node{
			{ID: "shared", Labels: []string{namespace}, DerivedFrom: []lineage.Ref{source}},
			{ID: namespace + "-only", DerivedFrom: []lineage.Ref{source}},
		}))
		require.NoError(t, d.UpsertEdges(ctx, namespace, []graph.Edge{
			{ID: "shared", Type: namespace, From: "shared", To: "shared", DerivedFrom: []lineage.Ref{source}},
		}))
	}
	nodes, err := d.DerivedNodes(ctx, "one", graph.DerivedOptions{Ref: source})
	require.NoError(t, err)
	require.Equal(t, []string{"one-only", "shared"}, orderedNodeIDs(nodes))
	assert.Equal(t, []string{"one"}, nodes[1].Labels)
	edges, err := d.DerivedEdges(ctx, "one", graph.DerivedOptions{Ref: source})
	require.NoError(t, err)
	require.Len(t, edges, 1)
	assert.Equal(t, "one", edges[0].Type)

	nodeList, edgeList := derivedIDs(t, d, "absent", graph.DerivedOptions{Ref: source})
	assert.Empty(t, nodeList)
	assert.Empty(t, edgeList)
}
