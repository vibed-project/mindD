package server_test

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	artifactv1 "github.com/vibed-project/mindD/gen/mindd/artifact/v1"
	episodicv1 "github.com/vibed-project/mindD/gen/mindd/episodic/v1"
	graphv1 "github.com/vibed-project/mindD/gen/mindd/graph/v1"
	kvv1 "github.com/vibed-project/mindD/gen/mindd/kv/v1"
	leasev1 "github.com/vibed-project/mindD/gen/mindd/lease/v1"
	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
	"github.com/vibed-project/mindD/internal/auth"
)

func putBlob(ctx context.Context, f *bufFixture, id string) error {
	s, err := f.Artifact.Put(ctx)
	if err != nil {
		return err
	}
	if err := s.Send(&artifactv1.PutRequest{Body: &artifactv1.PutRequest_Init{Init: &artifactv1.PutInit{Namespace: "blobs", Id: id}}}); err != nil {
		return err
	}
	if err := s.Send(&artifactv1.PutRequest{Body: &artifactv1.PutRequest_Chunk{Chunk: &artifactv1.PutChunk{Data: []byte(id)}}}); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	_, err = s.CloseAndRecv()
	return err
}

func scanKeys(t *testing.T, ctx context.Context, f *bufFixture, req *kvv1.ScanRequest) []string {
	t.Helper()
	req.Namespace = "scratchpad"
	st, err := f.KV.Scan(ctx, req)
	require.NoError(t, err)
	var out []string
	for {
		it, err := st.Recv()
		if errors.Is(err, io.EOF) {
			return out
		}
		require.NoError(t, err)
		out = append(out, it.GetKey())
	}
}

func listArtifacts(t *testing.T, ctx context.Context, f *bufFixture, req *artifactv1.ListRequest) []string {
	t.Helper()
	req.Namespace = "blobs"
	st, err := f.Artifact.List(ctx, req)
	require.NoError(t, err)
	var out []string
	for {
		m, err := st.Recv()
		if errors.Is(err, io.EOF) {
			return out
		}
		require.NoError(t, err)
		out = append(out, m.GetId())
	}
}

func denied(t *testing.T, err error) {
	t.Helper()
	assert.Equal(t, codes.PermissionDenied, status.Code(err), "%v", err)
}

// A token confined to run 42 cannot read, list, overwrite or delete anything
// of run 43 in any block; a token without the claim sees all.
func TestKeyPrefixes_ConfineARun(t *testing.T) {
	f := newBufFixture(t)
	admin := withToken(context.Background(), f.mintToken(fullScope()))
	run42 := withToken(context.Background(), f.mintToken(auth.Scope{
		Tenant: "acme", NamespacePattern: []string{"*"}, AllowedOps: []string{"*"},
		KeyPrefixes: auth.KeyPrefixes{
			"kv/*": {"run/42/"}, "lease/*": {"run/42/"},
			"artifact/*": {"run-42."}, // artifact ids allow no "/"
			"episodic/*": {"run/42/"}, "semantic/*": {"run/42/"}, "graph/*": {"run/42/"},
		},
	}))

	// Seed as the unconfined token.
	for _, k := range []string{"run/42/a", "run/42/b", "run/43/a", "shared"} {
		_, err := f.KV.Put(admin, &kvv1.PutRequest{Namespace: "scratchpad", Key: k, Value: []byte(k)})
		require.NoError(t, err)
	}
	ttl := durationpb.New(time.Minute)
	for _, k := range []string{"run/42/l", "run/43/l"} {
		_, err := f.Lease.Acquire(admin, &leasev1.AcquireRequest{Namespace: "locks", Key: k, Ttl: ttl})
		require.NoError(t, err)
	}
	for _, id := range []string{"run-42.a", "run-42.b", "run-43.a", "shared"} {
		require.NoError(t, putBlob(admin, f, id))
	}
	var run43Event string
	for i, sess := range []string{"run/42/a", "run/43/a", "run/42/b"} {
		resp, err := f.Episodic.Append(admin, &episodicv1.AppendRequest{
			Namespace: "events", Type: "msg", SessionId: sess, DedupKey: "seed-" + sess,
		})
		require.NoError(t, err)
		if i == 1 {
			run43Event = resp.GetEvent().GetId()
		}
	}
	_, err := f.Semantic.Upsert(admin, &semanticv1.UpsertRequest{Namespace: "notes", Records: []*semanticv1.Record{
		{Id: "run/43/a", Content: "the secret plan"},
		{Id: "run/42/a", Content: "an ordinary note"},
		{Id: "run/42/b", Content: "another ordinary note"},
	}})
	require.NoError(t, err)

	t.Run("kv", func(t *testing.T) {
		got, err := f.KV.Get(run42, &kvv1.GetRequest{Namespace: "scratchpad", Key: "run/42/a"})
		require.NoError(t, err)
		assert.True(t, got.GetFound())
		_, err = f.KV.Put(run42, &kvv1.PutRequest{Namespace: "scratchpad", Key: "run/42/c", Value: []byte("c")})
		require.NoError(t, err)

		_, err = f.KV.Get(run42, &kvv1.GetRequest{Namespace: "scratchpad", Key: "run/43/a"})
		denied(t, err)
		_, err = f.KV.Put(run42, &kvv1.PutRequest{Namespace: "scratchpad", Key: "run/43/a", Value: []byte("x")})
		denied(t, err)
		_, err = f.KV.Delete(run42, &kvv1.DeleteRequest{Namespace: "scratchpad", Key: "run/43/a"})
		denied(t, err)
		_, err = f.KV.MultiGet(run42, &kvv1.MultiGetRequest{Namespace: "scratchpad", Keys: []string{"run/42/a", "run/43/a"}})
		denied(t, err)

		assert.Equal(t, []string{"run/42/a", "run/42/b", "run/42/c"}, scanKeys(t, run42, f, &kvv1.ScanRequest{}))
		assert.Equal(t, []string{"run/42/a", "run/42/b", "run/42/c"}, scanKeys(t, run42, f, &kvv1.ScanRequest{KeyPrefix: "run/"}), "clipped, not refused")
		assert.Empty(t, scanKeys(t, run42, f, &kvv1.ScanRequest{KeyPrefix: "run/43/"}))
		assert.Equal(t, []string{"run/42/b"}, scanKeys(t, run42, f, &kvv1.ScanRequest{KeyPrefix: "run/42/b"}))
		assert.Equal(t, []string{"run/42/a", "run/42/b"}, scanKeys(t, run42, f, &kvv1.ScanRequest{Limit: 2}))
		assert.Equal(t, []string{"run/42/b", "run/42/c"}, scanKeys(t, run42, f, &kvv1.ScanRequest{StartAfter: "run/42/a"}))

		assert.Equal(t, []string{"run/42/a", "run/42/b", "run/42/c", "run/43/a", "shared"}, scanKeys(t, admin, f, &kvv1.ScanRequest{}), "the unconfined token is unchanged")
	})

	t.Run("lease", func(t *testing.T) {
		_, err := f.Lease.Acquire(run42, &leasev1.AcquireRequest{Namespace: "locks", Key: "run/42/m", Ttl: ttl})
		require.NoError(t, err)
		_, err = f.Lease.Acquire(run42, &leasev1.AcquireRequest{Namespace: "locks", Key: "run/43/m", Ttl: ttl})
		denied(t, err)
		_, err = f.Lease.Inspect(run42, &leasev1.InspectRequest{Namespace: "locks", Key: "run/43/l"})
		denied(t, err)
		_, err = f.Lease.Release(run42, &leasev1.ReleaseRequest{Namespace: "locks", Key: "run/43/l", HolderId: "x"})
		denied(t, err)
		_, err = f.Lease.Renew(run42, &leasev1.RenewRequest{Namespace: "locks", Key: "run/43/l", HolderId: "x", Ttl: ttl})
		denied(t, err)

		list, err := f.Lease.List(run42, &leasev1.ListRequest{Namespace: "locks"})
		require.NoError(t, err)
		var keys []string
		for _, l := range list.GetLeases() {
			keys = append(keys, l.GetKey())
		}
		assert.Equal(t, []string{"run/42/l", "run/42/m"}, keys)

		all, err := f.Lease.List(admin, &leasev1.ListRequest{Namespace: "locks"})
		require.NoError(t, err)
		assert.Len(t, all.GetLeases(), 3)
	})

	t.Run("artifact", func(t *testing.T) {
		require.NoError(t, putBlob(run42, f, "run-42.c"))
		denied(t, putBlob(run42, f, "run-43.b"))
		_, err := f.Artifact.Stat(run42, &artifactv1.StatRequest{Namespace: "blobs", Id: "run-43.a"})
		denied(t, err)
		_, err = f.Artifact.Delete(run42, &artifactv1.DeleteRequest{Namespace: "blobs", Id: "run-43.a"})
		denied(t, err)
		get, err := f.Artifact.Get(run42, &artifactv1.GetRequest{Namespace: "blobs", Id: "run-43.a"})
		require.NoError(t, err)
		_, err = get.Recv()
		denied(t, err)
		_, err = f.Artifact.Stat(run42, &artifactv1.StatRequest{Namespace: "blobs", Id: "run-42.a"})
		require.NoError(t, err)

		assert.Equal(t, []string{"run-42.a", "run-42.b", "run-42.c"}, listArtifacts(t, run42, f, &artifactv1.ListRequest{}))
		assert.Equal(t, []string{"run-42.a", "run-42.b"}, listArtifacts(t, run42, f, &artifactv1.ListRequest{Limit: 2}))
		assert.Equal(t, []string{"run-42.c"}, listArtifacts(t, run42, f, &artifactv1.ListRequest{StartAfter: "run-42.b"}))
		assert.Empty(t, listArtifacts(t, run42, f, &artifactv1.ListRequest{StartAfter: "run-42.c"}))
		assert.Len(t, listArtifacts(t, admin, f, &artifactv1.ListRequest{}), 5, "the unconfined token is unchanged")
	})

	t.Run("episodic", func(t *testing.T) {
		appendAs := func(req *episodicv1.AppendRequest) (*episodicv1.AppendResponse, error) {
			req.Namespace, req.Type = "events", "msg"
			return f.Episodic.Append(run42, req)
		}
		_, err := appendAs(&episodicv1.AppendRequest{SessionId: "run/42/a"})
		require.NoError(t, err)
		_, err = appendAs(&episodicv1.AppendRequest{SessionId: "run/43/a"})
		denied(t, err)
		_, err = appendAs(&episodicv1.AppendRequest{})
		denied(t, err)
		_, err = appendAs(&episodicv1.AppendRequest{SessionId: "run/42/a", DedupKey: "seed-run/43/a"})
		denied(t, err)
		assert.Contains(t, status.Convert(err).Message(), "dedup_key")

		// Supersedes reaches only run 42's events: run 43's stays live.
		_, err = appendAs(&episodicv1.AppendRequest{SessionId: "run/42/a", Supersedes: []string{run43Event}})
		require.NoError(t, err)

		sessions := func(ctx context.Context, req *episodicv1.RangeRequest) []string {
			req.Namespace = "events"
			st, err := f.Episodic.Range(ctx, req)
			require.NoError(t, err)
			var out []string
			for {
				ev, err := st.Recv()
				if errors.Is(err, io.EOF) {
					return out
				}
				require.NoError(t, err)
				out = append(out, ev.GetSessionId())
			}
		}
		assert.Equal(t, []string{"run/42/a", "run/42/b", "run/42/a", "run/42/a"}, sessions(run42, &episodicv1.RangeRequest{}))
		assert.Equal(t, []string{"run/42/a"}, sessions(run42, &episodicv1.RangeRequest{Reverse: true, Limit: 1}))
		assert.Contains(t, sessions(admin, &episodicv1.RangeRequest{}), "run/43/a", "the superseded run 43 event is still live")
		st, err := f.Episodic.Range(run42, &episodicv1.RangeRequest{Namespace: "events", SessionId: "run/43/a"})
		require.NoError(t, err)
		_, err = st.Recv()
		denied(t, err)

		// Tail passes only run 42's events.
		tctx, cancel := context.WithTimeout(run42, 10*time.Second)
		defer cancel()
		tail, err := f.Episodic.Tail(tctx, &episodicv1.TailRequest{Namespace: "events", IncludeHistorical: true})
		require.NoError(t, err)
		for range 4 {
			ev, err := tail.Recv()
			require.NoError(t, err)
			assert.Equal(t, "run/42/", ev.GetSessionId()[:7])
		}
		for _, sess := range []string{"run/43/b", "run/42/c"} {
			_, err := f.Episodic.Append(admin, &episodicv1.AppendRequest{Namespace: "events", Type: "msg", SessionId: sess})
			require.NoError(t, err)
		}
		ev, err := tail.Recv()
		require.NoError(t, err)
		assert.Equal(t, "run/42/c", ev.GetSessionId())

		_, err = f.Episodic.Expire(run42, &episodicv1.ExpireRequest{
			Namespace: "events", BeforeCursor: 100, MaxRows: 10, Action: episodicv1.ExpireAction_EXPIRE_ACTION_SOFT_DELETE,
		})
		denied(t, err)
	})

	t.Run("semantic", func(t *testing.T) {
		upsert := func(recs ...*semanticv1.Record) error {
			_, err := f.Semantic.Upsert(run42, &semanticv1.UpsertRequest{Namespace: "notes", Records: recs})
			return err
		}
		require.NoError(t, upsert(&semanticv1.Record{Id: "run/42/c", Content: "a third note"}))
		denied(t, upsert(&semanticv1.Record{Id: "run/43/b", Content: "x"}))
		denied(t, upsert(&semanticv1.Record{Content: "a generated id"}))
		denied(t, upsert(&semanticv1.Record{Id: "run/42/d", Content: "x", Supersedes: []string{"run/43/a"}}))

		_, err := f.Semantic.Get(run42, &semanticv1.GetRequest{Namespace: "notes", Id: "run/43/a"})
		denied(t, err)
		_, err = f.Semantic.MultiGet(run42, &semanticv1.MultiGetRequest{Namespace: "notes", Ids: []string{"run/42/a", "run/43/a"}})
		denied(t, err)
		_, err = f.Semantic.Delete(run42, &semanticv1.DeleteRequest{Namespace: "notes", Id: "run/43/a"})
		denied(t, err)
		got, err := f.Semantic.Get(run42, &semanticv1.GetRequest{Namespace: "notes", Id: "run/42/a"})
		require.NoError(t, err)
		assert.True(t, got.GetFound())

		// The exact match is run 43's: top_k is filled from run 42's records.
		hits, err := f.Semantic.Search(run42, &semanticv1.SearchRequest{Namespace: "notes", QueryText: "the secret plan", TopK: 1})
		require.NoError(t, err)
		require.Len(t, hits.GetHits(), 1)
		assert.Equal(t, "run/42/", hits.GetHits()[0].GetRecord().GetId()[:7])
		all, err := f.Semantic.Search(admin, &semanticv1.SearchRequest{Namespace: "notes", QueryText: "the secret plan", TopK: 1})
		require.NoError(t, err)
		assert.Equal(t, "run/43/a", all.GetHits()[0].GetRecord().GetId())

		st, err := f.Semantic.Scan(run42, &semanticv1.ScanRequest{Namespace: "notes"})
		require.NoError(t, err)
		var ids []string
		for {
			r, err := st.Recv()
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
			ids = append(ids, r.GetId())
		}
		assert.Equal(t, []string{"run/42/a", "run/42/b", "run/42/c"}, ids)

		_, err = f.Semantic.Expire(run42, &semanticv1.ExpireRequest{
			Namespace: "notes", Filter: map[string]string{"k": "v"}, MaxRows: 10, Action: semanticv1.ExpireAction_EXPIRE_ACTION_SOFT_DELETE,
		})
		denied(t, err)
	})

	t.Run("graph", func(t *testing.T) {
		g := f.Graph
		_, err := g.UpsertNodes(admin, &graphv1.UpsertNodesRequest{Namespace: "knowledge", Nodes: []*graphv1.Node{
			{Id: "run/42/a"}, {Id: "run/42/b"}, {Id: "run/43/x"},
		}})
		require.NoError(t, err)
		_, err = g.UpsertEdges(admin, &graphv1.UpsertEdgesRequest{Namespace: "knowledge", Edges: []*graphv1.Edge{
			{Id: "run/42/e1", Type: "LINK", From: "run/42/a", To: "run/42/b"},
			{Id: "run/42/e2", Type: "LINK", From: "run/42/a", To: "run/43/x"},
		}})
		require.NoError(t, err)

		_, err = g.UpsertNodes(run42, &graphv1.UpsertNodesRequest{Namespace: "knowledge", Nodes: []*graphv1.Node{{Id: "run/43/y"}}})
		denied(t, err)
		_, err = g.UpsertEdges(run42, &graphv1.UpsertEdgesRequest{Namespace: "knowledge", Edges: []*graphv1.Edge{
			{Id: "run/42/e3", Type: "LINK", From: "run/42/b", To: "run/43/x"},
		}})
		denied(t, err)
		_, err = g.GetNode(run42, &graphv1.GetNodeRequest{Namespace: "knowledge", Id: "run/43/x"})
		denied(t, err)
		_, err = g.Neighbors(run42, &graphv1.NeighborsRequest{Namespace: "knowledge", NodeId: "run/43/x"})
		denied(t, err)
		_, err = g.DeleteNode(run42, &graphv1.DeleteNodeRequest{Namespace: "knowledge", Id: "run/43/x", Cascade: true})
		denied(t, err)

		nb, err := g.Neighbors(run42, &graphv1.NeighborsRequest{Namespace: "knowledge", NodeId: "run/42/a"})
		require.NoError(t, err)
		require.Len(t, nb.GetNodes(), 1, "x is not a neighbour for this token")
		assert.Equal(t, "run/42/b", nb.GetNodes()[0].GetId())
		sub, err := g.Traverse(run42, &graphv1.TraverseRequest{Namespace: "knowledge", StartId: "run/42/a", Depth: 3})
		require.NoError(t, err)
		assert.Len(t, sub.GetNodes(), 2)
		all, err := g.Traverse(admin, &graphv1.TraverseRequest{Namespace: "knowledge", StartId: "run/42/a", Depth: 3})
		require.NoError(t, err)
		assert.Len(t, all.GetNodes(), 3, "the unconfined token is unchanged")

		del, err := g.DeleteEdge(run42, &graphv1.DeleteEdgeRequest{Namespace: "knowledge", Id: "run/42/e2"})
		require.NoError(t, err)
		assert.False(t, del.GetExisted(), "an edge to run 43 is not there for this token")
		_, err = g.DeleteNode(run42, &graphv1.DeleteNodeRequest{Namespace: "knowledge", Id: "run/42/a", Cascade: true})
		denied(t, err)
		assert.Contains(t, status.Convert(err).Message(), "edges outside")
	})
}
