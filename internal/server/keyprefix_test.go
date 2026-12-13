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
// of run 43 in kv, lease or artifact; a token without the claim sees all.
func TestKeyPrefixes_ConfineARun(t *testing.T) {
	f := newBufFixture(t)
	admin := withToken(context.Background(), f.mintToken(fullScope()))
	run42 := withToken(context.Background(), f.mintToken(auth.Scope{
		Tenant: "acme", NamespacePattern: []string{"*"}, AllowedOps: []string{"*"},
		KeyPrefixes: auth.KeyPrefixes{
			"kv/*": {"run/42/"}, "lease/*": {"run/42/"},
			"artifact/*": {"run-42."}, // artifact ids allow no "/"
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

	t.Run("blocks without key support refuse a confined token", func(t *testing.T) {
		everywhere := withToken(context.Background(), f.mintToken(auth.Scope{
			Tenant: "acme", NamespacePattern: []string{"*"}, AllowedOps: []string{"*"},
			KeyPrefixes: auth.KeyPrefixes{"*": {"run/42/"}},
		}))
		_, err := f.Semantic.Search(everywhere, &semanticv1.SearchRequest{Namespace: "notes", QueryText: "q", TopK: 1})
		denied(t, err)
		assert.Contains(t, status.Convert(err).Message(), "does not support key_prefixes yet")
		// run42 is confined in kv, lease and artifact only: semantic is open to it.
		_, err = f.Semantic.Search(run42, &semanticv1.SearchRequest{Namespace: "notes", QueryText: "q", TopK: 1})
		assert.NoError(t, err)
	})
}
