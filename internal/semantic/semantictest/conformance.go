// Package semantictest provides a driver-agnostic conformance suite that
// every semantic.Driver implementation must pass.
package semantictest

import (
	"context"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/semantic"
)

// Dim is the vector dimension every conformance harness must support. Picked
// large enough to discriminate top-K ordering and to match common test
// fixtures across drivers.
const Dim = 8

// Harness adapts a concrete driver to the conformance suite.
//
// New must return a freshly isolated driver configured for dim-dimensional
// vectors. The suite calls it once per subtest.
type Harness interface {
	New(t *testing.T, dim int) semantic.Driver
}

// RunConformance runs the full conformance battery against the driver
// produced by h.
func RunConformance(t *testing.T, h Harness) {
	t.Helper()
	cases := []struct {
		name string
		fn   func(*testing.T, Harness)
	}{
		{"Upsert_AssignsID", testUpsertAssignsID},
		{"Search_TopKOrdering", testSearchTopKOrdering},
		{"Search_FilterMetadata", testSearchFilterMetadata},
		{"Search_IncludeFlags", testSearchIncludeFlags},
		{"Search_IDsOnly", testSearchIDsOnly},
		{"Search_Predicates", testSearchPredicates},
		{"Search_TimeWindow", testSearchTimeWindow},
		{"Search_Hybrid", testSearchHybrid},
		{"Delete", testDelete},
		{"Lifecycle_ValidityWindow", testLifecycleValidityWindow},
		{"Lifecycle_SoftDeleteVisibility", testLifecycleSoftDeleteVisibility},
		{"Lifecycle_UpsertResurrects", testLifecycleUpsertResurrects},
		{"Supersedes_Invalidates", testSupersedesInvalidates},
		{"Expire_ByFilter", testExpireByFilter},
		{"Expire_EmptyFilter", testExpireEmptyFilter},
		{"Versioning", testVersioning},
		{"TenantIsolation", testTenantIsolation},
		{"DocumentFields", testDocumentFields},
		{"Upsert_KeepsCreatedAt", testUpsertKeepsCreatedAt},
		{"Get", testGet},
		{"Scan_OrderAndPaging", testScanOrderAndPaging},
		{"Reads_Lifecycle", testReadsLifecycle},
		{"Reads_TenantIsolation", testReadsTenantIsolation},
		{"Search_DocumentAndModality", testSearchDocumentAndModality},
		{"Expire_ByDocument", testExpireByDocument},
		{"Lineage_RoundTrip", testLineageRoundTrip},
		{"ListDerived_Match", testListDerivedMatch},
		{"ListDerived_OrderAndPaging", testListDerivedPaging},
		{"ListDerived_Lifecycle", testListDerivedLifecycle},
		{"ListDerived_TenantIsolation", testListDerivedTenantIsolation},
		{"IDPrefixes", testIDPrefixes},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) { tc.fn(t, h) })
	}
}

// axisVector returns a unit vector along axis i in Dim dimensions.
func axisVector(i int) []float32 {
	v := make([]float32, Dim)
	v[i] = 1
	return v
}

// testTenantIsolation checks that records are scoped by Tenant: two tenants can
// reuse the same id, each sees only its own on Search, and Delete is
// tenant-scoped. (Records with an empty Tenant — the default — are the
// single-tenant case exercised by every other test.)
func testTenantIsolation(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ctx := context.Background()

	require.NoError(t, d.Upsert(ctx, []semantic.Record{
		{Tenant: "acme", ID: "x", Vector: axisVector(0), Content: "acme-doc"},
	}))
	require.NoError(t, d.Upsert(ctx, []semantic.Record{
		{Tenant: "beta", ID: "x", Vector: axisVector(1), Content: "beta-doc"},
	}))

	// Each tenant's search returns only its own record — even querying the
	// other tenant's vector.
	for _, tc := range []struct{ tenant, want string }{{"acme", "acme-doc"}, {"beta", "beta-doc"}} {
		hits, err := d.Search(ctx, semantic.SearchOptions{Tenant: tc.tenant, QueryVector: axisVector(1), TopK: 10})
		require.NoError(t, err)
		require.Len(t, hits, 1, "tenant %s", tc.tenant)
		assert.Equal(t, "x", hits[0].Record.ID)
		assert.Equal(t, tc.want, hits[0].Record.Content)
	}

	// Delete is tenant-scoped: acme deleting "x" leaves beta's "x" intact.
	existed, err := d.Delete(ctx, "x", semantic.DeleteOptions{Tenant: "acme", Hard: true})
	require.NoError(t, err)
	assert.True(t, existed)

	acme, err := d.Search(ctx, semantic.SearchOptions{Tenant: "acme", QueryVector: axisVector(0), TopK: 10})
	require.NoError(t, err)
	assert.Empty(t, acme, "acme's record is gone")

	beta, err := d.Search(ctx, semantic.SearchOptions{Tenant: "beta", QueryVector: axisVector(1), TopK: 10})
	require.NoError(t, err)
	require.Len(t, beta, 1, "beta's record survives")
	assert.Equal(t, "beta-doc", beta[0].Record.Content)
}

func testUpsertAssignsID(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	recs := []semantic.Record{{Vector: axisVector(0), Content: "x"}}
	require.NoError(t, d.Upsert(context.Background(), recs))
	assert.NotEmpty(t, recs[0].ID)
}

func testSearchTopKOrdering(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ctx := context.Background()

	require.NoError(t, d.Upsert(ctx, []semantic.Record{
		{ID: "a", Vector: axisVector(0), Content: "a"},
		{ID: "b", Vector: axisVector(1), Content: "b"},
		{ID: "c", Vector: axisVector(2), Content: "c"},
	}))

	hits, err := d.Search(ctx, semantic.SearchOptions{
		QueryVector: axisVector(0),
		TopK:        2,
	})
	require.NoError(t, err)
	require.Len(t, hits, 2)
	assert.Equal(t, "a", hits[0].Record.ID)
	assert.InDelta(t, 1.0, hits[0].Score, 1e-4)
}

func testSearchFilterMetadata(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ctx := context.Background()
	require.NoError(t, d.Upsert(ctx, []semantic.Record{
		{ID: "a", Vector: axisVector(0), Metadata: map[string]string{"tenant": "acme"}},
		{ID: "b", Vector: axisVector(0), Metadata: map[string]string{"tenant": "other"}},
	}))
	hits, err := d.Search(ctx, semantic.SearchOptions{
		QueryVector: axisVector(0),
		Filter:      map[string]string{"tenant": "acme"},
	})
	require.NoError(t, err)
	require.Len(t, hits, 1)
	assert.Equal(t, "a", hits[0].Record.ID)
}

func testSearchIncludeFlags(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ctx := context.Background()
	require.NoError(t, d.Upsert(ctx, []semantic.Record{
		{ID: "a", Vector: axisVector(0), Payload: []byte("p"), Content: "c"},
	}))

	bare, err := d.Search(ctx, semantic.SearchOptions{QueryVector: axisVector(0)})
	require.NoError(t, err)
	require.Len(t, bare, 1)
	assert.Nil(t, bare[0].Record.Payload)
	assert.Nil(t, bare[0].Record.Vector)
	assert.Equal(t, "c", bare[0].Record.Content) // content always returned

	full, err := d.Search(ctx, semantic.SearchOptions{
		QueryVector:    axisVector(0),
		IncludePayload: true,
		IncludeVector:  true,
	})
	require.NoError(t, err)
	require.Len(t, full, 1)
	assert.Equal(t, []byte("p"), full[0].Record.Payload)
	assert.Len(t, full[0].Record.Vector, Dim)
}

// testSearchIDsOnly checks that IDsOnly returns just id + score — stripping
// content/payload/vector/metadata even when the include flags are set — while
// preserving the exact ordering and scores of a full search (plan Q5).
func testSearchIDsOnly(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ctx := context.Background()
	require.NoError(t, d.Upsert(ctx, []semantic.Record{
		{ID: "a", Vector: axisVector(0), Content: "ca", Payload: []byte("pa"), Metadata: map[string]string{"k": "v"}},
		{ID: "b", Vector: axisVector(1), Content: "cb", Payload: []byte("pb")},
	}))

	full, err := d.Search(ctx, semantic.SearchOptions{QueryVector: axisVector(0), TopK: 2})
	require.NoError(t, err)
	require.Len(t, full, 2)

	ids, err := d.Search(ctx, semantic.SearchOptions{
		QueryVector:    axisVector(0),
		TopK:           2,
		IDsOnly:        true,
		IncludePayload: true, // overridden by IDsOnly
		IncludeVector:  true, // overridden by IDsOnly
	})
	require.NoError(t, err)
	require.Len(t, ids, 2)

	for i, hit := range ids {
		assert.Equal(t, full[i].Record.ID, hit.Record.ID)
		assert.InDelta(t, full[i].Score, hit.Score, 1e-4)
		assert.Empty(t, hit.Record.Content)
		assert.Nil(t, hit.Record.Payload)
		assert.Nil(t, hit.Record.Vector)
		assert.Nil(t, hit.Record.Metadata)
	}
}

// testSearchPredicates checks the structured metadata predicates (Q3): each
// operator, numeric vs string comparison, AND with the exact-match Filter map,
// and that a numeric op against a non-numeric stored value simply excludes the
// record instead of erroring. All records share one vector, so results are
// order-independent and compared as sorted id sets.
func testSearchPredicates(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ctx := context.Background()
	require.NoError(t, d.Upsert(ctx, []semantic.Record{
		{ID: "a", Vector: axisVector(0), Metadata: map[string]string{"status": "open", "priority": "5"}},
		{ID: "b", Vector: axisVector(0), Metadata: map[string]string{"status": "closed", "priority": "2"}},
		{ID: "c", Vector: axisVector(0), Metadata: map[string]string{"status": "open", "priority": "8", "note": "abc"}},
	}))

	ids := func(opts semantic.SearchOptions) []string {
		opts.QueryVector = axisVector(0)
		opts.TopK = 10
		hits, err := d.Search(ctx, opts)
		require.NoError(t, err)
		got := make([]string, 0, len(hits))
		for _, hh := range hits {
			got = append(got, hh.Record.ID)
		}
		sort.Strings(got)
		return got
	}
	pred := func(key string, op semantic.PredicateOp, vals ...string) semantic.FieldPredicate {
		return semantic.FieldPredicate{Key: key, Op: op, Values: vals}
	}

	assert.Equal(t, []string{"a", "c"},
		ids(semantic.SearchOptions{Predicates: []semantic.FieldPredicate{pred("status", semantic.PredEQ, "open")}}))
	assert.Equal(t, []string{"a", "c"},
		ids(semantic.SearchOptions{Predicates: []semantic.FieldPredicate{pred("status", semantic.PredNEQ, "closed")}}))
	assert.Equal(t, []string{"a", "c"},
		ids(semantic.SearchOptions{Predicates: []semantic.FieldPredicate{pred("priority", semantic.PredGT, "2")}}))
	// Numeric window 3..7 → only a (priority 5).
	assert.Equal(t, []string{"a"}, ids(semantic.SearchOptions{Predicates: []semantic.FieldPredicate{
		pred("priority", semantic.PredGTE, "3"), pred("priority", semantic.PredLTE, "7"),
	}}))
	assert.Equal(t, []string{"b"},
		ids(semantic.SearchOptions{Predicates: []semantic.FieldPredicate{pred("status", semantic.PredIN, "closed", "archived")}}))
	// AND with the exact-match Filter map: open AND priority>5 → c.
	assert.Equal(t, []string{"c"}, ids(semantic.SearchOptions{
		Filter:     map[string]string{"status": "open"},
		Predicates: []semantic.FieldPredicate{pred("priority", semantic.PredGT, "5")},
	}))
	// Numeric op against a non-numeric stored value ("note":"abc") excludes the
	// record cleanly; missing-key records are excluded too → empty.
	assert.Empty(t, ids(semantic.SearchOptions{Predicates: []semantic.FieldPredicate{pred("note", semantic.PredGT, "1")}}))
}

// testSearchTimeWindow checks the exclusive created_after / created_before
// bounds (Q2). Upserts are spaced so each record gets a distinct created_at on
// both drivers (memory honours a provided timestamp, Postgres stamps its own),
// and the actual timestamps are read back before windowing.
func testSearchTimeWindow(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ctx := context.Background()

	ids := []string{"a", "b", "c"}
	for i, id := range ids {
		require.NoError(t, d.Upsert(ctx, []semantic.Record{{ID: id, Vector: axisVector(i)}}))
		time.Sleep(3 * time.Millisecond)
	}
	// Capture each record's created_at via a targeted (distinct-vector) search.
	ts := make(map[string]time.Time, len(ids))
	for i, id := range ids {
		hits, err := d.Search(ctx, semantic.SearchOptions{QueryVector: axisVector(i), TopK: 1})
		require.NoError(t, err)
		require.Len(t, hits, 1)
		require.Equal(t, id, hits[0].Record.ID)
		ts[id] = hits[0].Record.CreatedAt
	}

	inWindow := func(after, before time.Time) []string {
		opts := semantic.SearchOptions{QueryVector: axisVector(0), TopK: 10, CreatedAfter: after, CreatedBefore: before}
		hits, err := d.Search(ctx, opts)
		require.NoError(t, err)
		got := make([]string, 0, len(hits))
		for _, hh := range hits {
			got = append(got, hh.Record.ID)
		}
		sort.Strings(got)
		return got
	}

	assert.Equal(t, []string{"b", "c"}, inWindow(ts["a"], time.Time{})) // after excludes a
	assert.Equal(t, []string{"a", "b"}, inWindow(time.Time{}, ts["c"])) // before excludes c
	assert.Equal(t, []string{"b"}, inWindow(ts["a"], ts["c"]))          // open window → only b
}

// testSearchHybrid checks the Q4 modes: SPARSE finds a lexical-only match,
// DENSE (vector-only) misses a doc that is far in vector space, and HYBRID
// surfaces it via RRF — deterministically.
func testSearchHybrid(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ctx := context.Background()
	// near1 (axis 0) is closest to the query; near2 (axis 0 + axis 1) is the next
	// closest; target (axis 5) is vector-far — but only target carries the query
	// term. The cosines are distinct (1 > ~0.71 > 0) so the DENSE ranking is
	// unambiguous (no tie for the top-K boundary to resolve non-deterministically).
	near2 := make([]float32, Dim)
	near2[0], near2[1] = 1, 1
	require.NoError(t, d.Upsert(ctx, []semantic.Record{
		{ID: "near1", Vector: axisVector(0), Content: "common shared filler words here"},
		{ID: "near2", Vector: near2, Content: "common shared filler words there"},
		{ID: "target", Vector: axisVector(5), Content: "obscure zzqq marker token"},
	}))

	ids := func(opts semantic.SearchOptions) []string {
		hits, err := d.Search(ctx, opts)
		require.NoError(t, err)
		out := make([]string, len(hits))
		for i, hh := range hits {
			out[i] = hh.Record.ID
		}
		return out
	}

	qVec := axisVector(0) // near1 (cos 1) > near2 (cos ~0.71) > target (cos 0)
	qText := "zzqq"       // appears only in target

	// DENSE top-2 is vector-only: the two nearest, target (far) excluded.
	assert.ElementsMatch(t, []string{"near1", "near2"},
		ids(semantic.SearchOptions{Mode: semantic.ModeDense, QueryVector: qVec, TopK: 2}))

	// SPARSE is lexical-only: only target contains "zzqq".
	assert.Equal(t, []string{"target"},
		ids(semantic.SearchOptions{Mode: semantic.ModeSparse, QueryText: qText, TopK: 10}))

	// HYBRID top-2: RRF lifts target (ranked #1 by the sparse lane) above near2,
	// so it surfaces into the top-2 despite being far in vector space.
	hybrid := ids(semantic.SearchOptions{Mode: semantic.ModeHybrid, QueryVector: qVec, QueryText: qText, TopK: 2})
	assert.Contains(t, hybrid, "target")

	// Deterministic across identical calls.
	hybrid2 := ids(semantic.SearchOptions{Mode: semantic.ModeHybrid, QueryVector: qVec, QueryText: qText, TopK: 2})
	assert.Equal(t, hybrid, hybrid2)
}

func testDelete(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ctx := context.Background()
	require.NoError(t, d.Upsert(ctx, []semantic.Record{{ID: "a", Vector: axisVector(0)}}))

	existed, err := d.Delete(ctx, "missing", semantic.DeleteOptions{})
	require.NoError(t, err)
	assert.False(t, existed)

	existed, err = d.Delete(ctx, "a", semantic.DeleteOptions{})
	require.NoError(t, err)
	assert.True(t, existed)

	hits, err := d.Search(ctx, semantic.SearchOptions{QueryVector: axisVector(0)})
	require.NoError(t, err)
	assert.Empty(t, hits)
}

// testLifecycleValidityWindow checks that a record whose valid_to has passed is
// excluded from a default (as-of now) search, but recoverable via as_of within
// its window and via include_invalidated (ADR-0003).
func testLifecycleValidityWindow(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ctx := context.Background()

	now := time.Now()
	require.NoError(t, d.Upsert(ctx, []semantic.Record{{
		ID:        "a",
		Vector:    axisVector(0),
		ValidFrom: now.Add(-2 * time.Hour),
		ValidTo:   now.Add(-1 * time.Hour), // expired an hour ago
	}}))

	// Default search evaluates validity as of now -> expired, excluded.
	hits, err := d.Search(ctx, semantic.SearchOptions{QueryVector: axisVector(0)})
	require.NoError(t, err)
	assert.Empty(t, hits, "expired record must be hidden by default")

	// as_of inside the validity window -> visible.
	hits, err = d.Search(ctx, semantic.SearchOptions{
		QueryVector: axisVector(0),
		AsOf:        now.Add(-90 * time.Minute),
	})
	require.NoError(t, err)
	require.Len(t, hits, 1)
	assert.Equal(t, "a", hits[0].Record.ID)

	// include_invalidated bypasses the lifecycle filter entirely.
	hits, err = d.Search(ctx, semantic.SearchOptions{
		QueryVector:        axisVector(0),
		IncludeInvalidated: true,
	})
	require.NoError(t, err)
	require.Len(t, hits, 1)
	assert.Equal(t, "a", hits[0].Record.ID)
}

// testLifecycleSoftDeleteVisibility checks soft delete tombstones a row
// (hidden by default, visible with include_invalidated) while hard delete
// removes it entirely (ADR-0003).
func testLifecycleSoftDeleteVisibility(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ctx := context.Background()
	require.NoError(t, d.Upsert(ctx, []semantic.Record{{ID: "a", Vector: axisVector(0)}}))

	existed, err := d.Delete(ctx, "a", semantic.DeleteOptions{}) // soft
	require.NoError(t, err)
	assert.True(t, existed)

	// Re-soft-deleting a tombstoned row is a no-op.
	existed, err = d.Delete(ctx, "a", semantic.DeleteOptions{})
	require.NoError(t, err)
	assert.False(t, existed)

	// Hidden by default, visible with include_invalidated.
	hits, err := d.Search(ctx, semantic.SearchOptions{QueryVector: axisVector(0)})
	require.NoError(t, err)
	assert.Empty(t, hits)

	hits, err = d.Search(ctx, semantic.SearchOptions{QueryVector: axisVector(0), IncludeInvalidated: true})
	require.NoError(t, err)
	require.Len(t, hits, 1)
	assert.False(t, hits[0].Record.DeletedAt.IsZero(), "tombstone timestamp must be surfaced")

	// Hard delete removes it even from include_invalidated.
	existed, err = d.Delete(ctx, "a", semantic.DeleteOptions{Hard: true})
	require.NoError(t, err)
	assert.True(t, existed)

	hits, err = d.Search(ctx, semantic.SearchOptions{QueryVector: axisVector(0), IncludeInvalidated: true})
	require.NoError(t, err)
	assert.Empty(t, hits)
}

// testLifecycleUpsertResurrects checks that re-upserting a soft-deleted id
// clears the tombstone (ADR-0003: upsert is authoritative).
func testLifecycleUpsertResurrects(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ctx := context.Background()
	require.NoError(t, d.Upsert(ctx, []semantic.Record{{ID: "a", Vector: axisVector(0)}}))

	_, err := d.Delete(ctx, "a", semantic.DeleteOptions{})
	require.NoError(t, err)

	hits, err := d.Search(ctx, semantic.SearchOptions{QueryVector: axisVector(0)})
	require.NoError(t, err)
	require.Empty(t, hits)

	// Re-upsert without a tombstone resurrects the record.
	require.NoError(t, d.Upsert(ctx, []semantic.Record{{ID: "a", Vector: axisVector(0)}}))
	hits, err = d.Search(ctx, semantic.SearchOptions{QueryVector: axisVector(0)})
	require.NoError(t, err)
	require.Len(t, hits, 1)
	assert.Equal(t, "a", hits[0].Record.ID)
}

// testSupersedesInvalidates checks that upserting a record that supersedes an
// earlier one invalidates the earlier one as of the new record's valid_from,
// while point-in-time and include_invalidated reads still recover it (U2).
func testSupersedesInvalidates(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ctx := context.Background()

	past := time.Now().Add(-time.Hour)
	// A becomes valid an hour ago; B (default valid_from ~= now) supersedes it.
	require.NoError(t, d.Upsert(ctx, []semantic.Record{{ID: "a", Vector: axisVector(0), ValidFrom: past}}))
	require.NoError(t, d.Upsert(ctx, []semantic.Record{{ID: "b", Vector: axisVector(0), Supersedes: []string{"a"}}}))

	// Default (as-of now): only the superseding record remains.
	hits, err := d.Search(ctx, semantic.SearchOptions{QueryVector: axisVector(0), TopK: 10})
	require.NoError(t, err)
	require.Len(t, hits, 1)
	assert.Equal(t, "b", hits[0].Record.ID)

	// include_invalidated surfaces both; A now carries a valid_to.
	hits, err = d.Search(ctx, semantic.SearchOptions{QueryVector: axisVector(0), TopK: 10, IncludeInvalidated: true})
	require.NoError(t, err)
	require.Len(t, hits, 2)
	byID := map[string]semantic.Record{}
	for _, hh := range hits {
		byID[hh.Record.ID] = hh.Record
	}
	assert.False(t, byID["a"].ValidTo.IsZero(), "superseded record must have valid_to set")

	// A point-in-time read within A's original window recovers only A.
	hits, err = d.Search(ctx, semantic.SearchOptions{QueryVector: axisVector(0), TopK: 10, AsOf: past})
	require.NoError(t, err)
	require.Len(t, hits, 1)
	assert.Equal(t, "a", hits[0].Record.ID)
}

// testExpireByFilter checks the bounded, filter-scoped lifecycle op for each
// action and that max_rows caps the affected set (U3).
func testExpireByFilter(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ctx := context.Background()
	require.NoError(t, d.Upsert(ctx, []semantic.Record{
		{ID: "a1", Vector: axisVector(0), Metadata: map[string]string{"tenant": "acme"}},
		{ID: "a2", Vector: axisVector(0), Metadata: map[string]string{"tenant": "acme"}},
		{ID: "o1", Vector: axisVector(0), Metadata: map[string]string{"tenant": "other"}},
	}))

	// Invalidate every acme record in one bounded op.
	affected, err := d.Expire(ctx, semantic.ExpireOptions{
		Filter: map[string]string{"tenant": "acme"}, Action: semantic.ExpireInvalidate, MaxRows: 10,
	})
	require.NoError(t, err)
	assert.Equal(t, uint64(2), affected)

	hits, err := d.Search(ctx, semantic.SearchOptions{QueryVector: axisVector(0), TopK: 10})
	require.NoError(t, err)
	require.Len(t, hits, 1)
	assert.Equal(t, "o1", hits[0].Record.ID)

	hits, err = d.Search(ctx, semantic.SearchOptions{QueryVector: axisVector(0), TopK: 10, IncludeInvalidated: true})
	require.NoError(t, err)
	assert.Len(t, hits, 3)

	// max_rows caps the affected set: two matching rows, cap of 1.
	require.NoError(t, d.Upsert(ctx, []semantic.Record{
		{ID: "b1", Vector: axisVector(0), Metadata: map[string]string{"grp": "x"}},
		{ID: "b2", Vector: axisVector(0), Metadata: map[string]string{"grp": "x"}},
	}))
	affected, err = d.Expire(ctx, semantic.ExpireOptions{
		Filter: map[string]string{"grp": "x"}, Action: semantic.ExpireSoftDelete, MaxRows: 1,
	})
	require.NoError(t, err)
	assert.Equal(t, uint64(1), affected, "max_rows must cap the affected set")

	// Hard delete removes the remaining grp=x rows entirely.
	affected, err = d.Expire(ctx, semantic.ExpireOptions{
		Filter: map[string]string{"grp": "x"}, Action: semantic.ExpireHardDelete, MaxRows: 10,
	})
	require.NoError(t, err)
	assert.Positive(t, affected)

	hits, err = d.Search(ctx, semantic.SearchOptions{
		QueryVector: axisVector(0), TopK: 10, IncludeInvalidated: true,
		Filter: map[string]string{"grp": "x"},
	})
	require.NoError(t, err)
	assert.Empty(t, hits, "hard-deleted rows must be gone even with include_invalidated")
}

// testExpireEmptyFilter checks that no filter means every record, whether or
// not it carries metadata.
func testExpireEmptyFilter(t *testing.T, h Harness) {
	for name, filter := range map[string]map[string]string{"nil": nil, "empty": {}} {
		t.Run(name, func(t *testing.T) {
			d := h.New(t, Dim)
			ctx := context.Background()
			require.NoError(t, d.Upsert(ctx, []semantic.Record{
				{ID: "bare", Vector: axisVector(0)},
				{ID: "empty", Vector: axisVector(0), Metadata: map[string]string{}},
				{ID: "tagged", Vector: axisVector(0), Metadata: map[string]string{"k": "v"}},
			}))
			for _, action := range []semantic.ExpireAction{
				semantic.ExpireInvalidate, semantic.ExpireSoftDelete, semantic.ExpireHardDelete,
			} {
				affected, err := d.Expire(ctx, semantic.ExpireOptions{Filter: filter, Action: action, MaxRows: 10})
				require.NoError(t, err)
				assert.Equal(t, uint64(3), affected, "action %d", action)
			}
		})
	}
}

// testVersioning checks the monotonic per-id version counter and the if_version
// optimistic-concurrency precondition on Upsert (U4).
func testVersioning(t *testing.T, h Harness) {
	d := h.New(t, Dim)
	ctx := context.Background()

	// Create -> version 1; unconditional update -> version 2.
	rec := []semantic.Record{{ID: "k", Vector: axisVector(0)}}
	require.NoError(t, d.Upsert(ctx, rec))
	assert.Equal(t, uint64(1), rec[0].Version)

	rec = []semantic.Record{{ID: "k", Vector: axisVector(0)}}
	require.NoError(t, d.Upsert(ctx, rec))
	assert.Equal(t, uint64(2), rec[0].Version)

	// CAS with the wrong expected version fails and changes nothing.
	wrong := uint64(1)
	err := d.Upsert(ctx, []semantic.Record{{ID: "k", Vector: axisVector(0), IfVersion: &wrong}})
	require.ErrorIs(t, err, semantic.ErrVersionMismatch)

	// CAS with the correct expected version succeeds and bumps to 3.
	two := uint64(2)
	rec = []semantic.Record{{ID: "k", Vector: axisVector(0), IfVersion: &two}}
	require.NoError(t, d.Upsert(ctx, rec))
	assert.Equal(t, uint64(3), rec[0].Version)

	// Create-only (if_version = 0) succeeds for a fresh id but conflicts on an
	// existing one.
	zero := uint64(0)
	rec = []semantic.Record{{ID: "fresh", Vector: axisVector(0), IfVersion: &zero}}
	require.NoError(t, d.Upsert(ctx, rec))
	assert.Equal(t, uint64(1), rec[0].Version)

	err = d.Upsert(ctx, []semantic.Record{{ID: "k", Vector: axisVector(0), IfVersion: &zero}})
	require.ErrorIs(t, err, semantic.ErrVersionMismatch)
}
