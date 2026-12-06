// Package artifacttest provides a driver-agnostic conformance suite that
// every artifact.Driver implementation must pass.
package artifacttest

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/artifact"
	"github.com/vibed-project/mindD/internal/lineage"
)

// Harness adapts a concrete driver to the conformance suite.
type Harness interface {
	New(t *testing.T) artifact.Driver
}

// RunConformance runs the full conformance battery against the driver
// produced by h.
func RunConformance(t *testing.T, h Harness) {
	t.Helper()
	cases := []struct {
		name string
		fn   func(*testing.T, Harness)
	}{
		{"Put_Get_Round", testPutGetRound},
		{"Put_AssignsID", testPutAssignsID},
		{"Open_OffsetLength", testOpenOffsetLength},
		{"Open_Missing", testOpenMissing},
		{"Stat_RoundTrip", testStatRoundTrip},
		{"Delete", testDelete},
		{"Metadata_RoundTrip", testMetadataRoundTrip},
		{"List", testList},
		{"DerivedFrom_RoundTrip", testDerivedFromRoundTrip},
		{"PatchMeta_KeepsEverythingElse", testPatchMeta},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) { tc.fn(t, h) })
	}
}

func testPutGetRound(t *testing.T, h Harness) {
	d := h.New(t)
	ctx := context.Background()
	meta, err := d.Put(ctx, "ns", artifact.PutHeader{
		ID: "obj1", ContentType: "text/plain", SHA256: "sha-fake", Size: 11,
	}, strings.NewReader("hello world"))
	require.NoError(t, err)
	assert.Equal(t, "obj1", meta.ID)
	assert.Equal(t, uint64(11), meta.Size)

	got, rc, err := d.Open(ctx, "ns", "obj1", artifact.GetOptions{})
	require.NoError(t, err)
	defer func() { _ = rc.Close() }()
	all, err := io.ReadAll(rc)
	require.NoError(t, err)
	assert.Equal(t, "hello world", string(all))
	assert.Equal(t, "obj1", got.ID)
}

func testPutAssignsID(t *testing.T, h Harness) {
	d := h.New(t)
	meta, err := d.Put(context.Background(), "ns", artifact.PutHeader{}, strings.NewReader("x"))
	require.NoError(t, err)
	assert.NotEmpty(t, meta.ID)
}

func testOpenOffsetLength(t *testing.T, h Harness) {
	d := h.New(t)
	_, err := d.Put(context.Background(), "ns", artifact.PutHeader{ID: "a"}, strings.NewReader("abcdefghij"))
	require.NoError(t, err)

	_, rc, err := d.Open(context.Background(), "ns", "a", artifact.GetOptions{Offset: 3, Length: 4})
	require.NoError(t, err)
	defer func() { _ = rc.Close() }()
	b, err := io.ReadAll(rc)
	require.NoError(t, err)
	assert.Equal(t, "defg", string(b))
}

func testOpenMissing(t *testing.T, h Harness) {
	d := h.New(t)
	_, _, err := d.Open(context.Background(), "ns", "missing", artifact.GetOptions{})
	require.ErrorIs(t, err, artifact.ErrNotFound)
}

func testStatRoundTrip(t *testing.T, h Harness) {
	d := h.New(t)
	_, err := d.Put(context.Background(), "ns", artifact.PutHeader{
		ID: "obj1", Size: 5, SHA256: "deadbeef",
	}, strings.NewReader("hello"))
	require.NoError(t, err)

	meta, err := d.Stat(context.Background(), "ns", "obj1")
	require.NoError(t, err)
	assert.Equal(t, uint64(5), meta.Size)
	assert.Equal(t, "deadbeef", meta.SHA256)
}

func testDelete(t *testing.T, h Harness) {
	d := h.New(t)
	ctx := context.Background()
	_, err := d.Put(ctx, "ns", artifact.PutHeader{ID: "a"}, strings.NewReader("x"))
	require.NoError(t, err)

	existed, err := d.Delete(ctx, "ns", "a")
	require.NoError(t, err)
	assert.True(t, existed)

	existed, err = d.Delete(ctx, "ns", "a")
	require.NoError(t, err)
	assert.False(t, existed)

	_, err = d.Stat(ctx, "ns", "a")
	require.ErrorIs(t, err, artifact.ErrNotFound)
}

func testMetadataRoundTrip(t *testing.T, h Harness) {
	d := h.New(t)
	ctx := context.Background()
	_, err := d.Put(ctx, "ns", artifact.PutHeader{
		ID: "obj1", Size: 1, SHA256: "sha",
		Metadata: map[string]string{"tag": "v1", "owner": "alice"},
	}, strings.NewReader("x"))
	require.NoError(t, err)

	meta, err := d.Stat(ctx, "ns", "obj1")
	require.NoError(t, err)
	assert.Equal(t, "v1", meta.Metadata["tag"])
	assert.Equal(t, "alice", meta.Metadata["owner"])
}

func testList(t *testing.T, h Harness) {
	d := h.New(t)
	ctx := context.Background()

	put := func(ns, id string, meta map[string]string) {
		_, err := d.Put(ctx, ns, artifact.PutHeader{ID: id, Size: 1, SHA256: "sha", Metadata: meta}, strings.NewReader("x"))
		require.NoError(t, err)
	}
	put("ns", "a", map[string]string{"kind": "doc"})
	put("ns", "b", map[string]string{"kind": "img"})
	put("ns", "c", map[string]string{"kind": "doc"})
	put("other", "z", nil) // different namespace must not leak

	list := func(ns string, opts artifact.ListOptions) []string {
		var ids []string
		require.NoError(t, d.List(ctx, ns, opts, func(m artifact.Meta) error {
			ids = append(ids, m.ID)
			return nil
		}))
		return ids
	}

	// Full listing is ascending by id and namespace-scoped.
	assert.Equal(t, []string{"a", "b", "c"}, list("ns", artifact.ListOptions{}))
	// Metadata filter (exact-match, ANDed).
	assert.Equal(t, []string{"a", "c"}, list("ns", artifact.ListOptions{Filter: map[string]string{"kind": "doc"}}))
	// StartAfter is an exclusive resume cursor.
	assert.Equal(t, []string{"b", "c"}, list("ns", artifact.ListOptions{StartAfter: "a"}))
	// Limit caps the page; paging via StartAfter continues.
	assert.Equal(t, []string{"a", "b"}, list("ns", artifact.ListOptions{Limit: 2}))
	assert.Equal(t, []string{"c"}, list("ns", artifact.ListOptions{StartAfter: "b", Limit: 2}))
	// Empty namespace yields nothing.
	assert.Empty(t, list("empty", artifact.ListOptions{}))
}

func testDerivedFromRoundTrip(t *testing.T, h Harness) {
	d := h.New(t)
	ctx := context.Background()
	refs := []lineage.Ref{
		{Block: "artifact", Namespace: "raw", ID: "scan-1", Version: "sha256:abc", Fragment: "page=2"},
		{Block: "semantic", Namespace: "docs", ID: "ünï-ç0dé/1"}, // non-ASCII must survive any carrier
	}
	_, err := d.Put(ctx, "ns", artifact.PutHeader{ID: "a", ContentType: "text/plain", DerivedFrom: refs}, strings.NewReader("derived"))
	require.NoError(t, err)
	_, err = d.Put(ctx, "ns", artifact.PutHeader{ID: "b"}, strings.NewReader("plain"))
	require.NoError(t, err)

	stat, err := d.Stat(ctx, "ns", "a")
	require.NoError(t, err)
	assert.Equal(t, refs, stat.DerivedFrom)

	opened, rc, err := d.Open(ctx, "ns", "a", artifact.GetOptions{})
	require.NoError(t, err)
	_ = rc.Close()
	assert.Equal(t, refs, opened.DerivedFrom)

	var listed []artifact.Meta
	require.NoError(t, d.List(ctx, "ns", artifact.ListOptions{}, func(m artifact.Meta) error {
		listed = append(listed, m)
		return nil
	}))
	require.Len(t, listed, 2)
	assert.Equal(t, refs, listed[0].DerivedFrom)
	assert.Empty(t, listed[1].DerivedFrom)

	// Putting the id again replaces the references along with the bytes.
	_, err = d.Put(ctx, "ns", artifact.PutHeader{ID: "a"}, strings.NewReader("again"))
	require.NoError(t, err)
	stat, err = d.Stat(ctx, "ns", "a")
	require.NoError(t, err)
	assert.Empty(t, stat.DerivedFrom)
}

// patcher is the optional hook the service calls after an upload completes,
// once it has the digest. Every driver in the tree implements it.
type patcher interface {
	PatchMeta(ctx context.Context, namespace, id, sha256 string, size uint64) error
}

func testPatchMeta(t *testing.T, h Harness) {
	d := h.New(t)
	p, ok := d.(patcher)
	require.True(t, ok, "driver %T must implement PatchMeta", d)
	ctx := context.Background()
	refs := []lineage.Ref{{Block: "artifact", Namespace: "raw", ID: "src", Fragment: "page=1"}}

	// The service calls Put without a digest, then patches it in.
	_, err := d.Put(ctx, "ns", artifact.PutHeader{
		ID: "a", ContentType: "text/plain", Metadata: map[string]string{"k": "v"}, DerivedFrom: refs,
	}, strings.NewReader("hello"))
	require.NoError(t, err)
	require.NoError(t, p.PatchMeta(ctx, "ns", "a", "abc123", 5))

	stat, err := d.Stat(ctx, "ns", "a")
	require.NoError(t, err)
	assert.Equal(t, "abc123", stat.SHA256)
	assert.Equal(t, uint64(5), stat.Size)
	assert.Equal(t, "text/plain", stat.ContentType)
	assert.Equal(t, map[string]string{"k": "v"}, stat.Metadata)
	assert.Equal(t, refs, stat.DerivedFrom)
	assert.False(t, stat.CreatedAt.IsZero())

	var listed []artifact.Meta
	require.NoError(t, d.List(ctx, "ns", artifact.ListOptions{}, func(m artifact.Meta) error {
		listed = append(listed, m)
		return nil
	}))
	require.Len(t, listed, 1)
	assert.Equal(t, "abc123", listed[0].SHA256)

	// The bytes are untouched.
	_, rc, err := d.Open(ctx, "ns", "a", artifact.GetOptions{})
	require.NoError(t, err)
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	require.NoError(t, err)
	assert.Equal(t, "hello", string(got))
}
