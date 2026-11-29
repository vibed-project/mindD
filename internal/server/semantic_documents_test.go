package server_test

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commonv1 "github.com/vibed-project/mindD/gen/mindd/common/v1"
	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
	"github.com/vibed-project/mindD/internal/auth"
)

func recvRecords(stream semanticv1.Semantic_ScanClient) ([]*semanticv1.Record, error) {
	var out []*semanticv1.Record
	for {
		r, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return out, err
		}
		out = append(out, r)
	}
}

func protoIDs(rs []*semanticv1.Record) []string {
	ids := make([]string, len(rs))
	for i, r := range rs {
		ids[i] = r.GetId()
	}
	return ids
}

// The document reads and filters, through the full server stack.
func TestE2E_SemanticDocuments(t *testing.T) {
	f := newBufFixture(t)
	ctx := withToken(context.Background(), f.mintToken(fullScope()))

	_, err := f.Semantic.Upsert(ctx, &semanticv1.UpsertRequest{Namespace: "notes", Records: []*semanticv1.Record{
		{Id: "d1#r1#0", Content: "alpha", Payload: []byte("p"), DocId: "d1", Uri: "s3://b/d1.pdf",
			ContentType: "application/pdf", Metadata: map[string]string{"doc_id": "d1", "doc_rev": "r1"}},
		{Id: "d1#r1#1", Content: "beta", DocId: "d1", ChunkIndex: 1, Modality: semanticv1.Modality_MODALITY_IMAGE,
			Metadata: map[string]string{"doc_id": "d1", "doc_rev": "r1"}},
		{Id: "other", Content: "gamma"},
	}})
	require.NoError(t, err)

	t.Run("get", func(t *testing.T) {
		got, err := f.Semantic.Get(ctx, &semanticv1.GetRequest{Namespace: "notes", Id: "d1#r1#0"})
		require.NoError(t, err)
		require.True(t, got.GetFound())
		r := got.GetRecord()
		assert.Equal(t, "d1", r.GetDocId())
		assert.Equal(t, "s3://b/d1.pdf", r.GetUri())
		assert.Equal(t, "application/pdf", r.GetContentType())
		assert.Equal(t, semanticv1.Modality_MODALITY_TEXT, r.GetModality(), "unset modality reads as text")
		assert.Equal(t, uint64(1), r.GetVersion())
		assert.NotNil(t, r.GetCreatedAt())
		assert.Empty(t, r.GetPayload())
		assert.Empty(t, r.GetVector())

		got, err = f.Semantic.Get(ctx, &semanticv1.GetRequest{
			Namespace: "notes", Id: "d1#r1#0", IncludePayload: true, IncludeVector: true,
		})
		require.NoError(t, err)
		assert.Equal(t, []byte("p"), got.GetRecord().GetPayload())
		assert.NotEmpty(t, got.GetRecord().GetVector())

		got, err = f.Semantic.Get(ctx, &semanticv1.GetRequest{Namespace: "notes", Id: "absent"})
		require.NoError(t, err)
		assert.False(t, got.GetFound())
		assert.Nil(t, got.GetRecord())
	})

	t.Run("multi get", func(t *testing.T) {
		got, err := f.Semantic.MultiGet(ctx, &semanticv1.MultiGetRequest{
			Namespace: "notes", Ids: []string{"other", "absent", "d1#r1#1"},
		})
		require.NoError(t, err)
		assert.Equal(t, []string{"other", "d1#r1#1"}, protoIDs(got.GetRecords()))

		many := make([]string, 257)
		for i := range many {
			many[i] = "x"
		}
		_, err = f.Semantic.MultiGet(ctx, &semanticv1.MultiGetRequest{Namespace: "notes", Ids: many})
		assert.Equal(t, codes.InvalidArgument, status.Code(err))
		_, err = f.Semantic.MultiGet(ctx, &semanticv1.MultiGetRequest{Namespace: "notes", Ids: many[:256]})
		assert.NoError(t, err)
		_, err = f.Semantic.MultiGet(ctx, &semanticv1.MultiGetRequest{Namespace: "notes", Ids: []string{"a", ""}})
		assert.Equal(t, codes.InvalidArgument, status.Code(err))
		_, err = f.Semantic.Get(ctx, &semanticv1.GetRequest{Namespace: "notes"})
		assert.Equal(t, codes.InvalidArgument, status.Code(err))
	})

	t.Run("scan", func(t *testing.T) {
		stream, err := f.Semantic.Scan(ctx, &semanticv1.ScanRequest{Namespace: "notes", DocId: "d1"})
		require.NoError(t, err)
		got, err := recvRecords(stream)
		require.NoError(t, err)
		assert.Equal(t, []string{"d1#r1#0", "d1#r1#1"}, protoIDs(got))

		stream, err = f.Semantic.Scan(ctx, &semanticv1.ScanRequest{Namespace: "notes", StartAfter: "d1#r1#0", Limit: 1})
		require.NoError(t, err)
		got, err = recvRecords(stream)
		require.NoError(t, err)
		assert.Equal(t, []string{"d1#r1#1"}, protoIDs(got))
	})

	t.Run("search filters", func(t *testing.T) {
		search := func(req *semanticv1.SearchRequest) []string {
			req.Namespace, req.QueryText, req.TopK = "notes", "alpha", 10
			resp, err := f.Semantic.Search(ctx, req)
			require.NoError(t, err)
			var ids []string
			for _, h := range resp.GetHits() {
				ids = append(ids, h.GetRecord().GetId())
			}
			return ids
		}
		assert.ElementsMatch(t, []string{"d1#r1#0", "d1#r1#1"}, search(&semanticv1.SearchRequest{DocId: "d1"}))
		assert.ElementsMatch(t, []string{"d1#r1#1"}, search(&semanticv1.SearchRequest{
			Modalities: []semanticv1.Modality{semanticv1.Modality_MODALITY_IMAGE},
		}))
		resp, err := f.Semantic.Search(ctx, &semanticv1.SearchRequest{
			Namespace: "notes", QueryText: "alpha", IdsOnly: true,
		})
		require.NoError(t, err)
		require.NotEmpty(t, resp.GetHits())
		for _, h := range resp.GetHits() {
			assert.Empty(t, h.GetRecord().GetDocId())
			assert.Equal(t, semanticv1.Modality_MODALITY_UNSPECIFIED, h.GetRecord().GetModality())
		}
	})

	t.Run("unknown modality", func(t *testing.T) {
		_, err := f.Semantic.Upsert(ctx, &semanticv1.UpsertRequest{
			Namespace: "notes", Records: []*semanticv1.Record{{Content: "x", Modality: 99}},
		})
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
		for _, m := range []semanticv1.Modality{semanticv1.Modality_MODALITY_UNSPECIFIED, 99} {
			_, err = f.Semantic.Search(ctx, &semanticv1.SearchRequest{
				Namespace: "notes", QueryText: "x", Modalities: []semanticv1.Modality{m},
			})
			assert.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
		}
	})

	// The re-ingest convention. This runs last because it changes the data.
	t.Run("retire a revision", func(t *testing.T) {
		resp, err := f.Semantic.Expire(ctx, &semanticv1.ExpireRequest{
			Namespace: "notes", DocId: "d1", Filter: map[string]string{"doc_id": "d1", "doc_rev": "r1"},
			Action: semanticv1.ExpireAction_EXPIRE_ACTION_INVALIDATE, MaxRows: 100,
		})
		require.NoError(t, err)
		assert.Equal(t, uint64(2), resp.GetAffected())

		stream, err := f.Semantic.Scan(ctx, &semanticv1.ScanRequest{Namespace: "notes"})
		require.NoError(t, err)
		got, err := recvRecords(stream)
		require.NoError(t, err)
		assert.Equal(t, []string{"other"}, protoIDs(got))
		one, err := f.Semantic.Get(ctx, &semanticv1.GetRequest{Namespace: "notes", Id: "d1#r1#0"})
		require.NoError(t, err)
		assert.False(t, one.GetFound())
		one, err = f.Semantic.Get(ctx, &semanticv1.GetRequest{
			Namespace: "notes", Id: "d1#r1#0", IncludeInvalidated: true,
		})
		require.NoError(t, err)
		assert.True(t, one.GetFound())
	})
}

// get and scan are separate ops that a verb-only grant never gives. Each case
// states which of the three reads the token may make.
func TestE2E_SemanticReadOps(t *testing.T) {
	f := newBufFixture(t)
	admin := withToken(context.Background(), f.mintToken(fullScope()))
	_, err := f.Semantic.Upsert(admin, &semanticv1.UpsertRequest{
		Namespace: "notes", Records: []*semanticv1.Record{{Id: "a", Content: "alpha"}},
	})
	require.NoError(t, err)

	for _, tc := range []struct {
		ops       []string
		get, scan bool
	}{
		{ops: []string{"get", "put", "delete", "scan"}}, // the mindctl default
		{ops: []string{string(auth.OpSemanticSearch)}},
		{ops: []string{string(auth.OpSemanticGet)}, get: true},
		{ops: []string{string(auth.OpSemanticScan)}, scan: true},
		{ops: []string{"semantic.*"}, get: true, scan: true},
	} {
		scope := fullScope()
		scope.AllowedOps = tc.ops
		ctx := withToken(context.Background(), f.mintToken(scope))
		check := func(t *testing.T, allowed bool, err error) {
			t.Helper()
			want := codes.PermissionDenied
			if allowed {
				want = codes.OK
			}
			assert.Equal(t, want, status.Code(err), "ops %v: %v", tc.ops, err)
		}

		_, err := f.Semantic.Get(ctx, &semanticv1.GetRequest{Namespace: "notes", Id: "a"})
		check(t, tc.get, err)
		_, err = f.Semantic.MultiGet(ctx, &semanticv1.MultiGetRequest{Namespace: "notes", Ids: []string{"a"}})
		check(t, tc.get, err)
		stream, err := f.Semantic.Scan(ctx, &semanticv1.ScanRequest{Namespace: "notes"})
		require.NoError(t, err)
		got, err := recvRecords(stream)
		check(t, tc.scan, err)
		if !tc.scan {
			assert.Empty(t, got)
		}
	}

	// A namespace outside the token's scope is refused whatever its ops.
	scope := fullScope()
	scope.NamespacePattern = []string{"kv/*"}
	outside := withToken(context.Background(), f.mintToken(scope))
	_, err = f.Semantic.Get(outside, &semanticv1.GetRequest{Namespace: "notes", Id: "a"})
	assert.Equal(t, codes.PermissionDenied, status.Code(err))
}

// Through the full stack, one call lists every chunk derived from an artifact.
// ListDerived needs the semantic.search op.
func TestE2E_SemanticListDerived(t *testing.T) {
	f := newBufFixture(t)
	ctx := withToken(context.Background(), f.mintToken(fullScope()))
	source := &commonv1.Ref{Block: "artifact", Namespace: "blobs", Id: "report"}
	chunk := func(id, fragment string) *semanticv1.Record {
		return &semanticv1.Record{Id: id, Content: id, DerivedFrom: []*commonv1.Ref{{
			Block: source.Block, Namespace: source.Namespace, Id: source.Id, Version: "sha", Fragment: fragment,
		}}}
	}
	_, err := f.Semantic.Upsert(ctx, &semanticv1.UpsertRequest{Namespace: "notes", Records: []*semanticv1.Record{
		chunk("c1", "page=1"), chunk("c2", "page=2"), {Id: "other", Content: "other"},
	}})
	require.NoError(t, err)

	for _, tc := range []struct {
		ops  []string
		want codes.Code
	}{
		{[]string{string(auth.OpSemanticSearch)}, codes.OK},
		{[]string{"search"}, codes.OK},
		{[]string{string(auth.OpSemanticGet), string(auth.OpSemanticScan)}, codes.PermissionDenied},
	} {
		scope := fullScope()
		scope.AllowedOps = tc.ops
		resp, err := f.Semantic.ListDerived(withToken(context.Background(), f.mintToken(scope)),
			&semanticv1.ListDerivedRequest{Namespace: "notes", Ref: source})
		assert.Equal(t, tc.want, status.Code(err), "ops %v: %v", tc.ops, err)
		if tc.want == codes.OK {
			assert.Equal(t, []string{"c1", "c2"}, resp.GetIds())
		}
	}
}
