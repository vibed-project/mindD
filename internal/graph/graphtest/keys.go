package graphtest

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/graph"
	"github.com/vibed-project/mindD/internal/lineage"
)

// testKeyPrefixes checks the key_prefixes options. A node is in scope when its
// id is under a prefix; an edge when its id and both endpoints are. Reads
// never return or follow anything else, limits count only what is in scope,
// and deletes never touch it.
func testKeyPrefixes(t *testing.T, h Harness) {
	d := h.New(t)
	ctx := context.Background()
	src := lineage.Ref{Block: "artifact", Namespace: "blobs", ID: "doc"}
	from := []lineage.Ref{src}

	//	a -e1-> b -e2-> c       a -e3-> x(43) -e6-> d       b -e4(43)-> c       f -e7-> b
	require.NoError(t, d.UpsertNodes(ctx, ns, []graph.Node{
		{ID: "run/42/a", DerivedFrom: from},
		{ID: "run/42/b"},
		{ID: "run/42/c"},
		{ID: "run/42/d"},
		{ID: "run/42/f"},
		{ID: "run/43/x", DerivedFrom: from},
	}))
	edge := func(id, a, b string, refs ...lineage.Ref) graph.Edge {
		return graph.Edge{ID: id, Type: "LINK", From: a, To: b, DerivedFrom: refs}
	}
	require.NoError(t, d.UpsertEdges(ctx, ns, []graph.Edge{
		edge("run/42/e1", "run/42/a", "run/42/b", src),
		edge("run/42/e2", "run/42/b", "run/42/c"),
		edge("run/42/e3", "run/42/a", "run/43/x", src),
		edge("run/43/e4", "run/42/b", "run/42/c", src),
		edge("run/42/e6", "run/43/x", "run/42/d"),
		edge("run/42/e7", "run/42/f", "run/42/b"),
	}))
	only42 := []string{"run/42/"}

	nodes, edges, err := d.Neighbors(ctx, ns, graph.NeighborOptions{NodeID: "run/42/a", Limit: 10, KeyPrefixes: only42})
	require.NoError(t, err)
	assert.Equal(t, []string{"run/42/b"}, nodeIDs(nodes))
	assert.Equal(t, []string{"run/42/e1"}, edgeIDs(edges))
	nodes, _, err = d.Neighbors(ctx, ns, graph.NeighborOptions{NodeID: "run/42/a", Limit: 1, KeyPrefixes: only42})
	require.NoError(t, err)
	assert.Equal(t, []string{"run/42/b"}, nodeIDs(nodes), "the limit counts only nodes in scope")
	nodes, _, err = d.Neighbors(ctx, ns, graph.NeighborOptions{NodeID: "run/42/a", Limit: 10})
	require.NoError(t, err)
	assert.Equal(t, []string{"run/42/b", "run/43/x"}, nodeIDs(nodes), "no prefixes: everything")

	sub, err := d.Traverse(ctx, ns, graph.TraverseOptions{StartID: "run/42/a", MaxDepth: 5, MaxNodes: 100, KeyPrefixes: only42})
	require.NoError(t, err)
	assert.Equal(t, []string{"run/42/a", "run/42/b", "run/42/c", "run/42/f"}, nodeIDs(sub.Nodes),
		"d is reachable only through x: the walk does not pass through it")
	assert.Equal(t, []string{"run/42/e1", "run/42/e2", "run/42/e7"}, edgeIDs(sub.Edges))
	sub, err = d.Traverse(ctx, ns, graph.TraverseOptions{StartID: "run/42/a", MaxDepth: 5, MaxNodes: 2, KeyPrefixes: only42})
	require.NoError(t, err)
	assert.Equal(t, []string{"run/42/a", "run/42/b"}, nodeIDs(sub.Nodes))
	sub, err = d.Traverse(ctx, ns, graph.TraverseOptions{StartID: "run/42/a", MaxDepth: 5, MaxNodes: 100})
	require.NoError(t, err)
	assert.Contains(t, nodeIDs(sub.Nodes), "run/42/d")

	dn, err := d.DerivedNodes(ctx, ns, graph.DerivedOptions{Ref: src, KeyPrefixes: only42})
	require.NoError(t, err)
	assert.Equal(t, []string{"run/42/a"}, nodeIDs(dn))
	de, err := d.DerivedEdges(ctx, ns, graph.DerivedOptions{Ref: src, KeyPrefixes: only42})
	require.NoError(t, err)
	assert.Equal(t, []string{"run/42/e1"}, edgeIDs(de))
	de, err = d.DerivedEdges(ctx, ns, graph.DerivedOptions{Ref: src, KeyPrefixes: only42, Limit: 1, StartAfter: "run/42/e0"})
	require.NoError(t, err)
	assert.Equal(t, []string{"run/42/e1"}, edgeIDs(de))

	scoped := graph.DeleteOptions{KeyPrefixes: only42}
	existed, err := d.DeleteEdge(ctx, ns, "run/42/e3", scoped)
	require.NoError(t, err)
	assert.False(t, existed, "an edge to a node outside the prefixes is left alone")
	_, err = d.DeleteNode(ctx, ns, "run/42/a", graph.DeleteOptions{Cascade: true, KeyPrefixes: only42})
	assert.ErrorIs(t, err, graph.ErrEdgesOutOfScope, "a has e3, which reaches outside")
	_, err = d.DeleteNode(ctx, ns, "run/42/c", graph.DeleteOptions{Cascade: true, KeyPrefixes: only42})
	assert.ErrorIs(t, err, graph.ErrEdgesOutOfScope, "c has e4, whose id is outside")
	_, err = d.DeleteNode(ctx, ns, "run/42/f", scoped)
	assert.ErrorIs(t, err, graph.ErrEdgesExist, "in scope, but no cascade")
	existed, err = d.DeleteNode(ctx, ns, "run/42/f", graph.DeleteOptions{Cascade: true, KeyPrefixes: only42})
	require.NoError(t, err)
	assert.True(t, existed)
	existed, err = d.DeleteEdge(ctx, ns, "run/42/e1", scoped)
	require.NoError(t, err)
	assert.True(t, existed)

	_, edges, err = d.Neighbors(ctx, ns, graph.NeighborOptions{NodeID: "run/42/b", Limit: 10})
	require.NoError(t, err)
	assert.Equal(t, []string{"run/42/e2", "run/43/e4"}, edgeIDs(edges), "e1 and e7 are gone, e4 stays")
	_, edges, err = d.Neighbors(ctx, ns, graph.NeighborOptions{NodeID: "run/42/a", Limit: 10})
	require.NoError(t, err)
	assert.Equal(t, []string{"run/42/e3"}, edgeIDs(edges), "e3 stays")
}
