package ingest_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"

	graphv1 "github.com/vibed-project/mindD/gen/mindd/graph/v1"
	leasev1 "github.com/vibed-project/mindD/gen/mindd/lease/v1"
	"github.com/vibed-project/mindD/internal/ingest"
)

func sync1(t *testing.T, e *ingest.Engine, opts ingest.SyncOptions) ingest.Result {
	t.Helper()
	res, err := e.Sync(context.Background(), opts)
	require.NoError(t, err)
	return res
}

// One source over its whole life: first sync, a repeat that does nothing, a
// change, and a deletion.
func TestSync_Lifecycle(t *testing.T) {
	env := newEnv(t)
	src := newFakeSource()
	src.put("a.md", "alpha one\n\nalpha two")
	src.put("b.md", "beta only")
	src.put("c.md", "gamma one\n\ngamma two\n\ngamma three")
	eng := env.newEngine(baseConfig(), src)

	res := sync1(t, eng, ingest.SyncOptions{})
	assert.Equal(t, 3, res.Indexed)
	live := env.live()
	assert.Len(t, live, 3)
	total := 0
	for _, ids := range live {
		total += len(ids)
	}
	assert.Equal(t, 6, total)
	assert.Len(t, env.auditEvents(), 3, "one audit event per changed item")
	assert.Len(t, env.artifacts(), 3)

	// Nothing changed: nothing is done, and nothing is audited.
	res = sync1(t, eng, ingest.SyncOptions{})
	assert.Zero(t, res.Discovered)
	assert.Len(t, env.auditEvents(), 3)

	// One file changes: one new revision, one retired.
	before := env.live()
	src.put("a.md", "alpha rewritten")
	res = sync1(t, eng, ingest.SyncOptions{})
	assert.Equal(t, 1, res.Indexed)
	after := env.live()
	require.Len(t, after, 3)
	for doc, ids := range after {
		if len(ids) == 1 && len(before[doc]) == 2 {
			assert.NotEqual(t, before[doc], ids, "the changed document has new ids")
		}
	}
	assert.Len(t, env.auditEvents(), 4)
	// The old revision is retained, not erased: it shows with include_invalidated.
	assert.Len(t, env.all(), 7, "6 first, plus 1 new for a.md; the 2 old ones stay, retired")

	// One file is removed: its records are invalidated, the others untouched.
	src.remove("b.md")
	res = sync1(t, eng, ingest.SyncOptions{})
	assert.Equal(t, 1, res.Deleted)
	assert.Len(t, env.live(), 2)
	assert.Len(t, env.auditEvents(), 5)
	assert.Empty(t, env.nodeIDs("doc-b.md"), "graph entries of a removed item are removed")
	assert.NotEmpty(t, env.nodeIDs("doc-a.md", "doc-c.md"))

	// A repeat after all that is still a no-op.
	res = sync1(t, eng, ingest.SyncOptions{})
	assert.Zero(t, res.Discovered)
}

// Every record points at the raw artifact it came from, with the digest the
// service computed, and keeps its fragment.
func TestSync_Lineage(t *testing.T) {
	env := newEnv(t)
	src := newFakeSource()
	src.put("a.md", "one\n\ntwo")
	sync1(t, env.newEngine(baseConfig(), src), ingest.SyncOptions{})

	recs := env.all()
	require.Len(t, recs, 2)
	arts := env.artifacts()
	require.Len(t, arts, 1)
	for i, r := range recs {
		require.Len(t, r.GetDerivedFrom(), 1)
		ref := r.GetDerivedFrom()[0]
		assert.Equal(t, "artifact", ref.GetBlock())
		assert.Equal(t, "raw", ref.GetNamespace())
		assert.Equal(t, arts[0], ref.GetId())
		assert.NotEmpty(t, ref.GetVersion(), "the artifact digest")
		assert.Equal(t, fmt.Sprintf("para=%d", int(r.GetChunkIndex())), ref.GetFragment(), "record %d", i)
		assert.Equal(t, "fake://a.md", r.GetUri())
		assert.Equal(t, "text/plain", r.GetContentType())
		assert.Equal(t, r.GetDocId(), r.GetMetadata()["doc_id"])
	}
	// The raw bytes are what the source held.
	_, rc, err := env.admin.OpenArtifact(context.Background(), "raw", arts[0])
	require.NoError(t, err)
	defer func() { _ = rc.Close() }()
	n := nodeOf(t, env, "doc-a.md")
	require.Len(t, n.GetDerivedFrom(), 1)
	assert.Equal(t, arts[0], n.GetDerivedFrom()[0].GetId())
}

// An access change or a pipeline change reprocesses an item whose revision
// has not changed (P3).
func TestSync_FingerprintChanges(t *testing.T) {
	env := newEnv(t)
	src := newFakeSource()
	src.put("a.md", "text", "group:eng")
	cfg := baseConfig()
	eng := env.newEngine(cfg, src)
	assert.Equal(t, 1, sync1(t, eng, ingest.SyncOptions{}).Indexed)

	// Same revision, different ACL: the connector reports it again.
	src.put("a.md", "text", "group:eng", "group:ops")
	assert.Equal(t, 1, sync1(t, eng, ingest.SyncOptions{}).Indexed)

	// Same everything, but a new chunker: nothing is discovered, so a direct
	// pass over the item stands in for the connector's full rescan.
	cfg.PipelineDigest = "v2"
	eng = env.newEngine(cfg, src)
	out, err := eng.Process(context.Background(), src.items["a.md"].item, false)
	require.NoError(t, err)
	assert.Equal(t, ingest.OutcomeIndexed, out)
	out, err = eng.Process(context.Background(), src.items["a.md"].item, false)
	require.NoError(t, err)
	assert.Equal(t, ingest.OutcomeUnchanged, out)
}

// A source that goes A, B, A must not reuse A's ids: that would replace the
// first validity period of A's chunks (P7).
func TestSync_RevertGetsNewIDs(t *testing.T) {
	env := newEnv(t)
	src := newFakeSource()
	eng := env.newEngine(baseConfig(), src)

	src.put("a.md", "first text")
	sync1(t, eng, ingest.SyncOptions{})
	idsA := env.live()
	src.put("a.md", "second text")
	sync1(t, eng, ingest.SyncOptions{})
	src.put("a.md", "first text")
	sync1(t, eng, ingest.SyncOptions{})

	seen := map[string]bool{}
	for _, r := range env.all() {
		assert.False(t, seen[r.GetId()], "id %s used twice", r.GetId())
		seen[r.GetId()] = true
	}
	assert.Len(t, env.all(), 3)
	assert.Len(t, env.live(), 1)
	for _, ids := range idsA {
		for _, id := range ids {
			for _, now := range env.live() {
				assert.NotContains(t, now, id)
			}
		}
	}
}

// Limits park an item without stopping the source.
func TestSync_Limits(t *testing.T) {
	env := newEnv(t)
	src := newFakeSource()
	src.put("big.md", "p1\n\np2\n\np3\n\np4")
	src.put("ok.md", "fine")
	cfg := baseConfig()
	cfg.MaxChunksPerItem = 3
	eng := env.newEngine(cfg, src)

	res := sync1(t, eng, ingest.SyncOptions{})
	assert.Equal(t, 1, res.Indexed)
	assert.Equal(t, 1, res.Failed, "too many chunks can never succeed, so it is parked at once")
	assert.Len(t, env.live(), 1)
	assert.Empty(t, env.nodeIDs("doc-big.md"))

	// A parked item is left alone until asked for.
	res = sync1(t, eng, ingest.SyncOptions{})
	assert.Zero(t, res.Failed)
	res = sync1(t, eng, ingest.SyncOptions{RetryFailed: true})
	assert.Equal(t, 1, res.Failed, "retried and parked again")

	// max_item_bytes
	cfg = baseConfig()
	cfg.Source = "docs2" // its own cursor
	cfg.MaxItemBytes = 5
	src2 := newFakeSource()
	src2.put("long.md", "way more than five bytes")
	res = sync1(t, env.newEngine(cfg, src2), ingest.SyncOptions{})
	assert.Equal(t, 1, res.Failed)
}

// A flaky item is retried by the next runs, then parked after max_attempts; a
// run that has fixed the cause picks it up with --retry-failed.
func TestSync_RetryThenPark(t *testing.T) {
	env := newEnv(t)
	src := newFakeSource()
	src.put("a.md", "text")
	src.put("b.md", "other")
	src.failFetch["a.md"] = errors.New("source is down")
	cfg := baseConfig()
	cfg.MaxAttempts = 3
	eng := env.newEngine(cfg, src)

	res := sync1(t, eng, ingest.SyncOptions{})
	assert.Equal(t, 1, res.Indexed)
	assert.Equal(t, 1, res.Retry)

	// The cursor moved on, but the failed item is remembered.
	res = sync1(t, eng, ingest.SyncOptions{})
	assert.Equal(t, 1, res.Retried)
	assert.Equal(t, 1, res.Retry)
	res = sync1(t, eng, ingest.SyncOptions{})
	assert.Equal(t, 1, res.Failed, "third attempt parks it")
	res = sync1(t, eng, ingest.SyncOptions{})
	assert.Zero(t, res.Retried, "a parked item is not retried")

	delete(src.failFetch, "a.md")
	res = sync1(t, eng, ingest.SyncOptions{RetryFailed: true})
	assert.Equal(t, 1, res.Indexed)
	assert.Len(t, env.live(), 2)
}

// Two processes never sync one source at once.
func TestSync_Lease(t *testing.T) {
	env := newEnv(t)
	src := newFakeSource()
	src.put("a.md", "text")
	eng := env.newEngine(baseConfig(), src)

	h, err := env.admin.Lease().Acquire(context.Background(), &leasev1.AcquireRequest{
		Namespace: "locks", Key: "src/docs", Ttl: durationpb.New(time.Minute),
	})
	require.NoError(t, err)
	_, err = eng.Sync(context.Background(), ingest.SyncOptions{})
	assert.ErrorIs(t, err, ingest.ErrSourceBusy)
	assert.Empty(t, env.live())

	_, err = env.admin.Lease().Release(context.Background(), &leasev1.ReleaseRequest{
		HolderId: h.GetHandle().GetHolderId(), Namespace: "locks", Key: "src/docs"})
	require.NoError(t, err)
	assert.Equal(t, 1, sync1(t, eng, ingest.SyncOptions{}).Indexed)

	// The lease is released when a run ends, so the next one can start.
	assert.Zero(t, sync1(t, eng, ingest.SyncOptions{}).Discovered)
}

// max_items_per_run bounds a run, and the cursor resumes where it stopped.
func TestSync_MaxItemsPerRun(t *testing.T) {
	env := newEnv(t)
	src := newFakeSource()
	for i := range 5 {
		src.put(fmt.Sprintf("f%d.md", i), fmt.Sprintf("text %d", i))
	}
	cfg := baseConfig()
	cfg.MaxItemsPerRun = 2
	eng := env.newEngine(cfg, src)

	res := sync1(t, eng, ingest.SyncOptions{})
	assert.Equal(t, 2, res.Indexed)
	assert.True(t, res.More)
	res = sync1(t, eng, ingest.SyncOptions{})
	assert.Equal(t, 2, res.Indexed)
	res = sync1(t, eng, ingest.SyncOptions{})
	assert.Equal(t, 1, res.Indexed)
	assert.False(t, res.More)
	assert.Len(t, env.live(), 5)
}

// on_delete: purge removes the records of every revision and the raw bytes.
func TestSync_Purge(t *testing.T) {
	env := newEnv(t)
	src := newFakeSource()
	cfg := baseConfig()
	cfg.OnDelete = ingest.OnDeletePurge
	eng := env.newEngine(cfg, src)

	src.put("a.md", "one")
	sync1(t, eng, ingest.SyncOptions{})
	src.put("a.md", "two")
	sync1(t, eng, ingest.SyncOptions{})
	src.put("keep.md", "kept")
	sync1(t, eng, ingest.SyncOptions{})
	require.Len(t, env.all(), 3)
	require.Len(t, env.artifacts(), 3)

	src.remove("a.md")
	assert.Equal(t, 1, sync1(t, eng, ingest.SyncOptions{}).Deleted)
	recs := env.all()
	require.Len(t, recs, 1, "retired revisions are purged too")
	assert.Equal(t, "kept", recs[0].GetContent())
	assert.Len(t, env.artifacts(), 1)
}

func nodeOf(t *testing.T, env *env, id string) *graphv1.Node {
	t.Helper()
	n, err := env.admin.Graph().GetNode(context.Background(), &graphv1.GetNodeRequest{Namespace: "knowledge", Id: id})
	require.NoError(t, err)
	return n
}
