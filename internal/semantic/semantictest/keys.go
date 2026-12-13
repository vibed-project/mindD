package semantictest

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/lineage"
	"github.com/vibed-project/mindD/internal/semantic"
)

// testIDPrefixes checks the key_prefixes filter: every search mode, Scan and
// ListDerived see only records whose id starts with one of IDPrefixes, and the
// filter applies before top_k and limit, so a nearer record outside the
// prefixes never takes a place.
func testIDPrefixes(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ctx := context.Background()
	src := lineage.Ref{Block: "artifact", Namespace: "blobs", ID: "doc"}
	mix := func(axes ...int) []float32 {
		v := make([]float32, Dim)
		for _, a := range axes {
			v[a] = 1
		}
		return v
	}
	// Distance from the axis-0 query: run/43/a < run/42/a < run/420/x < run/42/b.
	require.NoError(t, d.Upsert(ctx, []semantic.Record{
		{ID: "run/43/a", Vector: mix(0), Content: "zzqq marker", DerivedFrom: []lineage.Ref{src}},
		{ID: "run/42/a", Vector: mix(0, 1), Content: "plain words", DerivedFrom: []lineage.Ref{src}},
		{ID: "run/420/x", Vector: mix(0, 2, 3), Content: "plain words"},
		{ID: "run/42/b", Vector: mix(5), Content: "zzqq marker", DerivedFrom: []lineage.Ref{src}},
	}))
	only42 := []string{"run/42/"}
	ids := func(opts semantic.SearchOptions) []string {
		hits, err := d.Search(ctx, opts)
		require.NoError(t, err)
		out := make([]string, len(hits))
		for i, hh := range hits {
			out[i] = hh.Record.ID
		}
		return out
	}

	assert.Equal(t, []string{"run/42/a"},
		ids(semantic.SearchOptions{Mode: semantic.ModeDense, QueryVector: mix(0), TopK: 1, IDPrefixes: only42}),
		"top_k is filled from inside the prefixes")
	assert.Equal(t, []string{"run/42/a", "run/42/b"},
		ids(semantic.SearchOptions{Mode: semantic.ModeDense, QueryVector: mix(0), TopK: 10, IDPrefixes: only42}))
	assert.Equal(t, []string{"run/43/a", "run/42/a", "run/420/x"},
		ids(semantic.SearchOptions{Mode: semantic.ModeDense, QueryVector: mix(0), TopK: 3}), "no prefixes: every record")
	assert.Equal(t, []string{"run/42/a", "run/420/x"},
		ids(semantic.SearchOptions{Mode: semantic.ModeDense, QueryVector: mix(0), TopK: 2, IDPrefixes: []string{"run/42"}}),
		"a plain string prefix")
	assert.Equal(t, []string{"run/42/b"},
		ids(semantic.SearchOptions{Mode: semantic.ModeSparse, QueryText: "zzqq", TopK: 10, IDPrefixes: only42}))
	assert.ElementsMatch(t, []string{"run/42/a", "run/42/b"},
		ids(semantic.SearchOptions{Mode: semantic.ModeHybrid, QueryVector: mix(0), QueryText: "zzqq", TopK: 10, IDPrefixes: only42}))

	assert.Equal(t, []string{"run/42/a", "run/42/b"}, recordIDs(scanAll(t, d, semantic.ScanOptions{IDPrefixes: only42})))
	assert.Equal(t, []string{"run/42/b"}, recordIDs(scanAll(t, d, semantic.ScanOptions{IDPrefixes: only42, StartAfter: "run/42/a"})))
	assert.Equal(t, []string{"run/42/a"}, recordIDs(scanAll(t, d, semantic.ScanOptions{IDPrefixes: only42, Limit: 1})))
	assert.Equal(t, []string{"run/42/a", "run/42/b", "run/43/a"},
		recordIDs(scanAll(t, d, semantic.ScanOptions{IDPrefixes: []string{"run/42/", "run/43/"}})))

	assert.Equal(t, []string{"run/42/a", "run/42/b"}, recordIDs(derived(t, d, semantic.ListDerivedOptions{Ref: src, IDPrefixes: only42})))
	assert.Equal(t, []string{"run/42/b"}, recordIDs(derived(t, d, semantic.ListDerivedOptions{Ref: src, IDPrefixes: only42, StartAfter: "run/42/a"})))
	assert.Equal(t, []string{"run/42/a"}, recordIDs(derived(t, d, semantic.ListDerivedOptions{Ref: src, IDPrefixes: only42, Limit: 1})))
	assert.Equal(t, []string{"run/42/a"}, recordIDs(derived(t, d, semantic.ListDerivedOptions{Ref: src, IDPrefixes: only42, Limit: 1, IDsOnly: true})))
}
