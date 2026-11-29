package semantictest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/semantic"
)

func recordIDs(rs []semantic.Record) []string {
	ids := make([]string, len(rs))
	for i, r := range rs {
		ids[i] = r.ID
	}
	return ids
}

func scanAll(t *testing.T, d semantic.Driver, opts semantic.ScanOptions) []semantic.Record {
	t.Helper()
	var out []semantic.Record
	require.NoError(t, d.Scan(context.Background(), opts, func(r semantic.Record) error {
		out = append(out, r)
		return nil
	}))
	return out
}

func searchIDs(t *testing.T, d semantic.Driver, opts semantic.SearchOptions) []string {
	t.Helper()
	opts.QueryVector = axisVector(0)
	opts.TopK = 100
	hits, err := d.Search(context.Background(), opts)
	require.NoError(t, err)
	ids := make([]string, len(hits))
	for i, h := range hits {
		ids[i] = h.Record.ID
	}
	return ids
}

// testDocumentFields checks that the document fields survive every read path,
// are replaced by a later write, and that an unset modality reads as text.
func testDocumentFields(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ctx := context.Background()
	in := semantic.Record{
		ID: "a", Vector: axisVector(0), Content: "page one",
		DocID: "doc-1", ChunkIndex: 4_000_000_000, URI: "s3://bucket/key.pdf",
		ContentType: "application/pdf", Modality: semantic.ModalityImage,
	}
	require.NoError(t, d.Upsert(ctx, []semantic.Record{in, {ID: "plain", Vector: axisVector(1)}}))

	check := func(path string, got semantic.Record) {
		t.Helper()
		assert.Equal(t, in.DocID, got.DocID, path)
		assert.Equal(t, in.ChunkIndex, got.ChunkIndex, path)
		assert.Equal(t, in.URI, got.URI, path)
		assert.Equal(t, in.ContentType, got.ContentType, path)
		assert.Equal(t, in.Modality, got.Modality, path)
	}
	for _, mode := range []semantic.SearchMode{semantic.ModeDense, semantic.ModeSparse, semantic.ModeHybrid} {
		hits, err := d.Search(ctx, semantic.SearchOptions{
			Mode: mode, QueryVector: axisVector(0), QueryText: "page", TopK: 1,
		})
		require.NoError(t, err)
		require.Len(t, hits, 1)
		check("search", hits[0].Record)
	}
	got, err := d.Get(ctx, []string{"a"}, semantic.GetOptions{})
	require.NoError(t, err)
	require.Len(t, got, 1)
	check("get", got[0])
	scanned := scanAll(t, d, semantic.ScanOptions{})
	require.Equal(t, []string{"a", "plain"}, recordIDs(scanned))
	check("scan", scanned[0])

	assert.Empty(t, scanned[1].DocID)
	assert.Equal(t, semantic.ModalityText, scanned[1].Modality, "unset modality is text")

	// A later write replaces the fields, including with nothing.
	require.NoError(t, d.Upsert(ctx, []semantic.Record{{ID: "a", Vector: axisVector(0)}}))
	got, err = d.Get(ctx, []string{"a"}, semantic.GetOptions{})
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Empty(t, got[0].DocID)
	assert.Zero(t, got[0].ChunkIndex)
	assert.Empty(t, got[0].URI)
	assert.Empty(t, got[0].ContentType)
	assert.Equal(t, semantic.ModalityText, got[0].Modality)
}

func testUpsertKeepsCreatedAt(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ctx := context.Background()
	first := []semantic.Record{{ID: "a", Vector: axisVector(0)}}
	require.NoError(t, d.Upsert(ctx, first))
	require.False(t, first[0].CreatedAt.IsZero())

	time.Sleep(3 * time.Millisecond)
	require.NoError(t, d.Upsert(ctx, []semantic.Record{{ID: "a", Vector: axisVector(0), Content: "again"}}))
	got, err := d.Get(ctx, []string{"a"}, semantic.GetOptions{})
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "again", got[0].Content)
	assert.True(t, got[0].CreatedAt.Equal(first[0].CreatedAt),
		"created_at changed from %v to %v", first[0].CreatedAt, got[0].CreatedAt)
}

func testGet(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ctx := context.Background()
	require.NoError(t, d.Upsert(ctx, []semantic.Record{
		{ID: "a", Vector: axisVector(0), Content: "ca", Payload: []byte("pa"), Metadata: map[string]string{"k": "v"}},
		{ID: "b", Vector: axisVector(1), Content: "cb"},
		{ID: "c", Vector: axisVector(2), Content: "cc"},
	}))

	// Request order, missing ids omitted, a repeated id returned once.
	got, err := d.Get(ctx, []string{"c", "missing", "a", "c"}, semantic.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, []string{"c", "a"}, recordIDs(got))
	assert.Equal(t, "ca", got[1].Content)
	assert.Equal(t, map[string]string{"k": "v"}, got[1].Metadata)
	assert.Equal(t, uint64(1), got[1].Version)
	assert.Nil(t, got[1].Payload)
	assert.Nil(t, got[1].Vector)

	got, err = d.Get(ctx, []string{"a"}, semantic.GetOptions{IncludePayload: true, IncludeVector: true})
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, []byte("pa"), got[0].Payload)
	assert.Len(t, got[0].Vector, Dim)

	for _, ids := range [][]string{nil, {"missing"}} {
		got, err = d.Get(ctx, ids, semantic.GetOptions{})
		require.NoError(t, err)
		assert.Empty(t, got)
	}
}

// testScanOrderAndPaging uses ids whose byte order differs from the order a
// locale-aware collation would give them.
func testScanOrderAndPaging(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ctx := context.Background()
	for _, id := range []string{"b", "a#2", "_x", "A", "a#10", "a-1", "a", "B"} {
		require.NoError(t, d.Upsert(ctx, []semantic.Record{
			{ID: id, Vector: axisVector(0), Payload: []byte("p")},
		}))
	}
	want := []string{"A", "B", "_x", "a", "a#10", "a#2", "a-1", "b"}

	all := scanAll(t, d, semantic.ScanOptions{})
	assert.Equal(t, want, recordIDs(all))
	assert.Nil(t, all[0].Payload)
	assert.Nil(t, all[0].Vector)

	full := scanAll(t, d, semantic.ScanOptions{Limit: 1, IncludePayload: true, IncludeVector: true})
	require.Len(t, full, 1)
	assert.Equal(t, []byte("p"), full[0].Payload)
	assert.Len(t, full[0].Vector, Dim)

	// Paging with the last id as the cursor visits every record exactly once.
	var paged []string
	cursor := ""
	for range len(want) + 1 {
		page := scanAll(t, d, semantic.ScanOptions{StartAfter: cursor, Limit: 3})
		if len(page) == 0 {
			break
		}
		require.LessOrEqual(t, len(page), 3)
		paged = append(paged, recordIDs(page)...)
		cursor = page[len(page)-1].ID
	}
	assert.Equal(t, want, paged)

	// The cursor is a bound, not an id that has to exist.
	assert.Equal(t, []string{"a-1", "b"}, recordIDs(scanAll(t, d, semantic.ScanOptions{StartAfter: "a#3"})))

	// An error from the callback ends the scan and is returned.
	stop := errors.New("stop")
	calls := 0
	err := d.Scan(ctx, semantic.ScanOptions{}, func(semantic.Record) error {
		calls++
		return stop
	})
	require.ErrorIs(t, err, stop)
	assert.Equal(t, 1, calls)
}

// testReadsLifecycle checks that Get and Scan see exactly what Search sees: by
// default, at a past instant, and with include_invalidated.
func testReadsLifecycle(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ctx := context.Background()
	now := time.Now()
	long := now.Add(-3 * time.Hour)
	require.NoError(t, d.Upsert(ctx, []semantic.Record{
		{ID: "expired", Vector: axisVector(0), ValidFrom: long, ValidTo: now.Add(-time.Hour)},
		{ID: "future", Vector: axisVector(0), ValidFrom: now.Add(time.Hour)},
		{ID: "live", Vector: axisVector(0), ValidFrom: long},
		{ID: "retracted", Vector: axisVector(0), ValidFrom: long},
	}))
	_, err := d.Delete(ctx, "retracted", semantic.DeleteOptions{})
	require.NoError(t, err)
	ids := []string{"expired", "future", "live", "retracted"}

	for _, tc := range []struct {
		name    string
		asOf    time.Time
		include bool
		want    []string
	}{
		{name: "now", want: []string{"live"}},
		{name: "as of the past", asOf: now.Add(-2 * time.Hour), want: []string{"expired", "live"}},
		{name: "as of the future", asOf: now.Add(2 * time.Hour), want: []string{"future", "live"}},
		{name: "include invalidated", include: true, want: ids},
	} {
		got, err := d.Get(ctx, ids, semantic.GetOptions{AsOf: tc.asOf, IncludeInvalidated: tc.include})
		require.NoError(t, err)
		assert.Equal(t, tc.want, recordIDs(got), "get: %s", tc.name)

		scanned := scanAll(t, d, semantic.ScanOptions{AsOf: tc.asOf, IncludeInvalidated: tc.include})
		assert.Equal(t, tc.want, recordIDs(scanned), "scan: %s", tc.name)

		assert.ElementsMatch(t, tc.want,
			searchIDs(t, d, semantic.SearchOptions{AsOf: tc.asOf, IncludeInvalidated: tc.include}),
			"search: %s", tc.name)
	}

	got, err := d.Get(ctx, []string{"retracted"}, semantic.GetOptions{IncludeInvalidated: true})
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.False(t, got[0].DeletedAt.IsZero(), "tombstone timestamp must be surfaced")
}

// testReadsTenantIsolation gives two tenants colliding ids and document ids,
// and checks that no read or document-scoped write crosses between them.
func testReadsTenantIsolation(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ctx := context.Background()
	require.NoError(t, d.Upsert(ctx, []semantic.Record{
		{Tenant: "acme", ID: "x", DocID: "doc", Vector: axisVector(0), Content: "acme"},
		{Tenant: "beta", ID: "x", DocID: "doc", Vector: axisVector(0), Content: "beta"},
		{Tenant: "beta", ID: "y", DocID: "doc", Vector: axisVector(0), Content: "beta only"},
	}))

	for _, opts := range []semantic.GetOptions{{Tenant: "acme"}, {Tenant: "acme", IncludeInvalidated: true}} {
		got, err := d.Get(ctx, []string{"x", "y"}, opts)
		require.NoError(t, err)
		require.Equal(t, []string{"x"}, recordIDs(got))
		assert.Equal(t, "acme", got[0].Content)
	}
	for _, opts := range []semantic.ScanOptions{
		{Tenant: "acme"},
		{Tenant: "acme", DocID: "doc"},
		{Tenant: "acme", IncludeInvalidated: true},
	} {
		got := scanAll(t, d, opts)
		require.Equal(t, []string{"x"}, recordIDs(got))
		assert.Equal(t, "acme", got[0].Content)
	}
	// The empty tenant is a partition of its own, not a wildcard.
	got, err := d.Get(ctx, []string{"x", "y"}, semantic.GetOptions{})
	require.NoError(t, err)
	assert.Empty(t, got)
	assert.Empty(t, scanAll(t, d, semantic.ScanOptions{}))

	assert.Equal(t, []string{"x"}, searchIDs(t, d, semantic.SearchOptions{Tenant: "acme", DocID: "doc"}))

	affected, err := d.Expire(ctx, semantic.ExpireOptions{
		Tenant: "acme", DocID: "doc", Action: semantic.ExpireHardDelete, MaxRows: 10,
	})
	require.NoError(t, err)
	assert.Equal(t, uint64(1), affected)
	assert.Equal(t, []string{"x", "y"},
		recordIDs(scanAll(t, d, semantic.ScanOptions{Tenant: "beta", DocID: "doc"})))
}

func testSearchDocumentAndModality(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	require.NoError(t, d.Upsert(context.Background(), []semantic.Record{
		{ID: "a", Vector: axisVector(0), Content: "needle", DocID: "one", Metadata: map[string]string{"k": "v"}},
		{ID: "b", Vector: axisVector(0), Content: "needle", DocID: "one", Modality: semantic.ModalityImage},
		{ID: "c", Vector: axisVector(0), Content: "needle", DocID: "two", Modality: semantic.ModalityAudio},
		{ID: "e", Vector: axisVector(0), Content: "needle", Modality: semantic.ModalityStructured},
	}))

	for _, mode := range []semantic.SearchMode{semantic.ModeDense, semantic.ModeSparse, semantic.ModeHybrid} {
		search := func(opts semantic.SearchOptions) []string {
			opts.Mode, opts.QueryText = mode, "needle"
			return searchIDs(t, d, opts)
		}
		assert.ElementsMatch(t, []string{"a", "b", "c", "e"}, search(semantic.SearchOptions{}), "mode %v", mode)
		assert.ElementsMatch(t, []string{"a", "b"}, search(semantic.SearchOptions{DocID: "one"}), "mode %v", mode)
		assert.Empty(t, search(semantic.SearchOptions{DocID: "none"}), "mode %v", mode)
		// A record written without a modality matches a search for text.
		assert.ElementsMatch(t, []string{"a"},
			search(semantic.SearchOptions{Modalities: []semantic.Modality{semantic.ModalityText}}), "mode %v", mode)
		assert.ElementsMatch(t, []string{"b", "c"}, search(semantic.SearchOptions{
			Modalities: []semantic.Modality{semantic.ModalityImage, semantic.ModalityAudio},
		}), "mode %v", mode)
		// Both restrictions apply together, and with the metadata filter.
		assert.ElementsMatch(t, []string{"b"}, search(semantic.SearchOptions{
			DocID: "one", Modalities: []semantic.Modality{semantic.ModalityImage},
		}), "mode %v", mode)
		assert.ElementsMatch(t, []string{"a"}, search(semantic.SearchOptions{
			DocID: "one", Filter: map[string]string{"k": "v"},
		}), "mode %v", mode)
	}
}

// testExpireByDocument walks the re-ingest convention: write a new revision of
// a document, then retire the old one with a single bounded call.
func testExpireByDocument(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ctx := context.Background()
	chunk := func(doc, rev string, i uint32) semantic.Record {
		return semantic.Record{
			ID: doc + "#" + rev + "#" + string(rune('0'+i)), DocID: doc, ChunkIndex: i, Vector: axisVector(0),
			Metadata: map[string]string{"doc_id": doc, "doc_rev": rev},
		}
	}
	require.NoError(t, d.Upsert(ctx, []semantic.Record{
		chunk("d1", "r1", 0), chunk("d1", "r1", 1),
		chunk("d2", "r1", 0), // the same revision label in another document
		{ID: "d3#bare", DocID: "d3", Vector: axisVector(0)}, // no metadata
		{ID: "loose", Vector: axisVector(0), Metadata: map[string]string{"doc_rev": "r1"}},
	}))
	time.Sleep(20 * time.Millisecond)
	second := []semantic.Record{chunk("d1", "r2", 0), chunk("d1", "r2", 1)}
	require.NoError(t, d.Upsert(ctx, second))
	// An instant between the two writes, by the driver's own clock.
	before := second[0].CreatedAt.Add(-10 * time.Millisecond)

	affected, err := d.Expire(ctx, semantic.ExpireOptions{
		DocID: "d1", Filter: map[string]string{"doc_rev": "r1"}, Action: semantic.ExpireInvalidate, MaxRows: 100,
	})
	require.NoError(t, err)
	assert.Equal(t, uint64(2), affected)

	assert.Equal(t, []string{"d1#r2#0", "d1#r2#1"},
		recordIDs(scanAll(t, d, semantic.ScanOptions{DocID: "d1"})))
	assert.Equal(t, []string{"d1#r1#0", "d1#r1#1", "d2#r1#0", "d3#bare", "loose"},
		recordIDs(scanAll(t, d, semantic.ScanOptions{AsOf: before})),
		"a point-in-time read still sees the old revision")
	assert.Equal(t, []string{"d1#r1#0", "d1#r1#1", "d1#r2#0", "d1#r2#1"},
		recordIDs(scanAll(t, d, semantic.ScanOptions{DocID: "d1", IncludeInvalidated: true})))

	// doc_id alone selects the whole document, and max_rows still caps it.
	for _, want := range []uint64{3, 1} {
		affected, err = d.Expire(ctx, semantic.ExpireOptions{DocID: "d1", Action: semantic.ExpireHardDelete, MaxRows: 3})
		require.NoError(t, err)
		assert.Equal(t, want, affected)
	}
	assert.Equal(t, []string{"d2#r1#0", "d3#bare", "loose"},
		recordIDs(scanAll(t, d, semantic.ScanOptions{IncludeInvalidated: true})))

	// The same holds for a soft delete, with or without metadata on the chunks.
	for _, doc := range []string{"d2", "d3"} {
		affected, err = d.Expire(ctx, semantic.ExpireOptions{DocID: doc, Action: semantic.ExpireSoftDelete, MaxRows: 10})
		require.NoError(t, err)
		assert.Equal(t, uint64(1), affected, doc)
	}
	assert.Equal(t, []string{"loose"}, recordIDs(scanAll(t, d, semantic.ScanOptions{})))
}
