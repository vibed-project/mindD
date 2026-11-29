package semantictest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/lineage"
	"github.com/vibed-project/mindD/internal/semantic"
)

// source is the artifact most cases derive from.
var source = lineage.Ref{Block: "artifact", Namespace: "blobs", ID: "report"}

func derived(t *testing.T, d semantic.Driver, opts semantic.ListDerivedOptions) []semantic.Record {
	t.Helper()
	got, err := d.ListDerived(context.Background(), opts)
	require.NoError(t, err)
	return got
}

// testLineageRoundTrip checks that references come back unchanged and in order
// from every read path, and that a later write replaces them.
func testLineageRoundTrip(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ctx := context.Background()
	refs := []lineage.Ref{
		{Block: "artifact", Namespace: "blobs", ID: "report", Version: "abc123", Fragment: "page=2"},
		{Block: "artifact", Namespace: "blobs", ID: "report", Version: "abc123", Fragment: "page=1"},
		{Block: "kv", Namespace: "n/s", ID: `quote " back \ slash {"id":1}`, Fragment: "ünï"},
	}
	for len(refs) < lineage.MaxRefs {
		refs = append(refs, lineage.Ref{Block: "episodic", Namespace: "events", ID: fmt.Sprint(len(refs))})
	}
	require.NoError(t, d.Upsert(ctx, []semantic.Record{
		{ID: "a", Vector: axisVector(0), Content: "needle", DerivedFrom: refs},
		{ID: "plain", Vector: axisVector(1)},
	}))

	for _, mode := range []semantic.SearchMode{semantic.ModeDense, semantic.ModeSparse, semantic.ModeHybrid} {
		hits, err := d.Search(ctx, semantic.SearchOptions{
			Mode: mode, QueryVector: axisVector(0), QueryText: "needle", TopK: 1,
		})
		require.NoError(t, err)
		require.Len(t, hits, 1)
		assert.Equal(t, refs, hits[0].Record.DerivedFrom, "search mode %v", mode)
	}
	got, err := d.Get(ctx, []string{"a", "plain"}, semantic.GetOptions{})
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, refs, got[0].DerivedFrom, "get")
	assert.Nil(t, got[1].DerivedFrom)
	scanned := scanAll(t, d, semantic.ScanOptions{})
	require.Len(t, scanned, 2)
	assert.Equal(t, refs, scanned[0].DerivedFrom, "scan")
	listed := derived(t, d, semantic.ListDerivedOptions{Ref: source})
	require.Len(t, listed, 1)
	assert.Equal(t, refs, listed[0].DerivedFrom, "list derived")
	assert.Equal(t, "needle", listed[0].Content)

	require.NoError(t, d.Upsert(ctx, []semantic.Record{{ID: "a", Vector: axisVector(0)}}))
	got, err = d.Get(ctx, []string{"a"}, semantic.GetOptions{})
	require.NoError(t, err)
	assert.Nil(t, got[0].DerivedFrom)
	assert.Empty(t, derived(t, d, semantic.ListDerivedOptions{Ref: source}))
}

// testListDerivedMatch checks that a lookup matches block, namespace and id
// together, within one reference, and ignores version and fragment.
func testListDerivedMatch(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ref := func(block, ns, id string) lineage.Ref { return lineage.Ref{Block: block, Namespace: ns, ID: id} }
	rec := func(id string, refs ...lineage.Ref) semantic.Record {
		return semantic.Record{ID: id, Vector: axisVector(0), DerivedFrom: refs, Payload: []byte("p")}
	}
	versioned := source
	versioned.Version, versioned.Fragment = "v7", "row=118"
	require.NoError(t, d.Upsert(context.Background(), []semantic.Record{
		rec("exact", source),
		rec("versioned", versioned),
		rec("second", ref("kv", "x", "y"), source),
		rec("twice", source, versioned), // listed once
		rec("other-block", ref("kv", "blobs", "report")),
		rec("other-namespace", ref("artifact", "other", "report")),
		rec("other-id", ref("artifact", "blobs", "report-2")),
		// The three parts of the target, spread over two references.
		rec("split", ref("artifact", "blobs", "x"), ref("artifact", "other", "report")),
		rec("none"),
	}))
	want := []string{"exact", "second", "twice", "versioned"}

	assert.Equal(t, want, recordIDs(derived(t, d, semantic.ListDerivedOptions{Ref: source})))
	other := source
	other.Version, other.Fragment = "another", "page=99"
	assert.Equal(t, want, recordIDs(derived(t, d, semantic.ListDerivedOptions{Ref: other})),
		"the lookup ignores version and fragment")
	assert.Empty(t, derived(t, d, semantic.ListDerivedOptions{Ref: ref("artifact", "blobs", "absent")}))

	bare := derived(t, d, semantic.ListDerivedOptions{Ref: source})
	assert.Nil(t, bare[0].Payload)
	assert.Nil(t, bare[0].Vector)
	full := derived(t, d, semantic.ListDerivedOptions{Ref: source, IncludePayload: true, IncludeVector: true})
	assert.Equal(t, []byte("p"), full[0].Payload)
	assert.Len(t, full[0].Vector, Dim)

	idsOnly := derived(t, d, semantic.ListDerivedOptions{Ref: source, IDsOnly: true, IncludePayload: true})
	assert.Equal(t, want, recordIDs(idsOnly))
	assert.Equal(t, semantic.Record{ID: "exact"}, idsOnly[0])
}

func testListDerivedPaging(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	for _, id := range []string{"b", "a#2", "_x", "A", "a#10", "a-1", "a", "B"} {
		require.NoError(t, d.Upsert(context.Background(), []semantic.Record{
			{ID: id, Vector: axisVector(0), DerivedFrom: []lineage.Ref{source}},
		}))
	}
	want := []string{"A", "B", "_x", "a", "a#10", "a#2", "a-1", "b"}
	assert.Equal(t, want, recordIDs(derived(t, d, semantic.ListDerivedOptions{Ref: source})))

	for _, idsOnly := range []bool{true, false} {
		var paged []string
		cursor := ""
		for range len(want) + 1 {
			page := derived(t, d, semantic.ListDerivedOptions{
				Ref: source, StartAfter: cursor, Limit: 3, IDsOnly: idsOnly,
			})
			if len(page) == 0 {
				break
			}
			require.LessOrEqual(t, len(page), 3)
			paged = append(paged, recordIDs(page)...)
			cursor = page[len(page)-1].ID
		}
		assert.Equal(t, want, paged, "ids only: %v", idsOnly)
	}
}

// testListDerivedLifecycle checks that references survive invalidation and soft
// deletion, and that the lookup sees what the other reads see.
func testListDerivedLifecycle(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ctx := context.Background()
	long := time.Now().Add(-3 * time.Hour)
	var recs []semantic.Record
	for _, id := range []string{"invalidated", "live", "retracted"} {
		recs = append(recs, semantic.Record{
			ID: id, Vector: axisVector(0), ValidFrom: long, DocID: id, DerivedFrom: []lineage.Ref{source},
		})
	}
	require.NoError(t, d.Upsert(ctx, recs))
	past := time.Now().Add(-time.Hour)
	_, err := d.Expire(ctx, semantic.ExpireOptions{DocID: "invalidated", Action: semantic.ExpireInvalidate, MaxRows: 1})
	require.NoError(t, err)
	_, err = d.Delete(ctx, "retracted", semantic.DeleteOptions{})
	require.NoError(t, err)

	assert.Equal(t, []string{"live"}, recordIDs(derived(t, d, semantic.ListDerivedOptions{Ref: source})))
	all := derived(t, d, semantic.ListDerivedOptions{Ref: source, IncludeInvalidated: true})
	require.Equal(t, []string{"invalidated", "live", "retracted"}, recordIDs(all))
	for _, r := range all {
		assert.Equal(t, []lineage.Ref{source}, r.DerivedFrom, r.ID)
	}
	// An hour ago nothing had been invalidated. A soft delete hides a record at
	// every instant.
	assert.Equal(t, []string{"invalidated", "live"},
		recordIDs(derived(t, d, semantic.ListDerivedOptions{Ref: source, AsOf: past})))

	_, err = d.Delete(ctx, "live", semantic.DeleteOptions{Hard: true})
	require.NoError(t, err)
	assert.Empty(t, derived(t, d, semantic.ListDerivedOptions{Ref: source}))
}

func testListDerivedTenantIsolation(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	rec := func(tenant, id string) semantic.Record {
		return semantic.Record{
			Tenant: tenant, ID: id, Vector: axisVector(0), Content: tenant, DerivedFrom: []lineage.Ref{source},
		}
	}
	require.NoError(t, d.Upsert(context.Background(), []semantic.Record{
		rec("acme", "x"), rec("beta", "x"), rec("beta", "y"),
	}))

	for _, opts := range []semantic.ListDerivedOptions{
		{Tenant: "acme", Ref: source},
		{Tenant: "acme", Ref: source, IncludeInvalidated: true},
	} {
		got := derived(t, d, opts)
		require.Equal(t, []string{"x"}, recordIDs(got))
		assert.Equal(t, "acme", got[0].Content)
	}
	assert.Equal(t, []string{"x"},
		recordIDs(derived(t, d, semantic.ListDerivedOptions{Tenant: "acme", Ref: source, IDsOnly: true})))
	// The empty tenant is a partition of its own, not a wildcard.
	assert.Empty(t, derived(t, d, semantic.ListDerivedOptions{Ref: source}))
}
