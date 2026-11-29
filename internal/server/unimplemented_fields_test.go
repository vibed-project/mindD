package server_test

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	artifactv1 "github.com/vibed-project/mindD/gen/mindd/artifact/v1"
	commonv1 "github.com/vibed-project/mindD/gen/mindd/common/v1"
	episodicv1 "github.com/vibed-project/mindD/gen/mindd/episodic/v1"
	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
	"github.com/vibed-project/mindD/internal/auth"
)

func refs() []*commonv1.Ref {
	return []*commonv1.Ref{{Block: "artifact", Namespace: "blobs", Id: "a"}}
}

// A field the server cannot act on must be refused, never dropped. Each case
// also checks that the refused request changed nothing.
// The graph block is covered in internal/graph, which this fixture lacks.
func TestE2E_UnimplementedFieldsAreRefused(t *testing.T) {
	f := newBufFixture(t)
	ctx := metadata.AppendToOutgoingContext(context.Background(),
		"x-mindd-capability", "Bearer "+f.mintToken(fullScope()))
	refused := func(t *testing.T, err error) {
		t.Helper()
		assert.Equal(t, codes.Unimplemented, status.Code(err), "%v", err)
		assert.ErrorContains(t, err, "not implemented by this server")
	}

	_, err := f.Semantic.Upsert(ctx, &semanticv1.UpsertRequest{Namespace: "notes", Records: []*semanticv1.Record{
		{Id: "keep-1", Content: "first", Metadata: map[string]string{"k": "v"}},
		{Id: "keep-2", Content: "second"},
	}})
	require.NoError(t, err)
	live := func(t *testing.T) []string {
		t.Helper()
		resp, err := f.Semantic.Search(ctx, &semanticv1.SearchRequest{Namespace: "notes", QueryText: "first", TopK: 10})
		require.NoError(t, err)
		var ids []string
		for _, h := range resp.GetHits() {
			ids = append(ids, h.GetRecord().GetId())
		}
		return ids
	}

	// Dropping doc_id here would expire every record in the namespace.
	t.Run("expire by document", func(t *testing.T) {
		for _, action := range []semanticv1.ExpireAction{
			semanticv1.ExpireAction_EXPIRE_ACTION_INVALIDATE,
			semanticv1.ExpireAction_EXPIRE_ACTION_SOFT_DELETE,
			semanticv1.ExpireAction_EXPIRE_ACTION_HARD_DELETE,
		} {
			_, err := f.Semantic.Expire(ctx, &semanticv1.ExpireRequest{
				Namespace: "notes", DocId: "some-document", Action: action, MaxRows: 100,
			})
			refused(t, err)
		}
		assert.ElementsMatch(t, []string{"keep-1", "keep-2"}, live(t))
	})

	t.Run("search restrictions", func(t *testing.T) {
		_, err := f.Semantic.Search(ctx, &semanticv1.SearchRequest{Namespace: "notes", QueryText: "x", DocId: "d"})
		refused(t, err)
		_, err = f.Semantic.Search(ctx, &semanticv1.SearchRequest{
			Namespace: "notes", QueryText: "x", Modalities: []semanticv1.Modality{semanticv1.Modality_MODALITY_IMAGE},
		})
		refused(t, err)
	})

	t.Run("record fields", func(t *testing.T) {
		for name, rec := range map[string]*semanticv1.Record{
			"derived_from": {DerivedFrom: refs()},
			"doc_id":       {DocId: "d"},
			"chunk_index":  {ChunkIndex: 1},
			"uri":          {Uri: "s3://b/k"},
			"content_type": {ContentType: "text/plain"},
			"modality":     {Modality: semanticv1.Modality_MODALITY_TEXT},
		} {
			rec.Id, rec.Content = "refused-"+name, "text"
			// The valid record ahead of it must not be written either.
			_, err := f.Semantic.Upsert(ctx, &semanticv1.UpsertRequest{
				Namespace: "notes", Records: []*semanticv1.Record{{Id: "sibling-" + name, Content: "text"}, rec},
			})
			refused(t, err)
		}
		assert.ElementsMatch(t, []string{"keep-1", "keep-2"}, live(t))
	})

	t.Run("episodic lineage", func(t *testing.T) {
		_, err := f.Episodic.Append(ctx, &episodicv1.AppendRequest{Namespace: "events", Type: "m", DerivedFrom: refs()})
		refused(t, err)
		stream, err := f.Episodic.Range(ctx, &episodicv1.RangeRequest{Namespace: "events"})
		require.NoError(t, err)
		_, err = stream.Recv()
		assert.ErrorIs(t, err, io.EOF, "no event may have been appended")
	})

	t.Run("artifact lineage", func(t *testing.T) {
		up, err := f.Artifact.Put(ctx)
		require.NoError(t, err)
		require.NoError(t, up.Send(&artifactv1.PutRequest{Body: &artifactv1.PutRequest_Init{
			Init: &artifactv1.PutInit{Namespace: "blobs", Id: "refused", DerivedFrom: refs()},
		}}))
		// The server may already have ended the stream, so ignore Send's error.
		_ = up.Send(&artifactv1.PutRequest{Body: &artifactv1.PutRequest_Chunk{
			Chunk: &artifactv1.PutChunk{Data: bytes.Repeat([]byte("x"), 16)},
		}})
		_, err = up.CloseAndRecv()
		refused(t, err)
		stat, err := f.Artifact.Stat(ctx, &artifactv1.StatRequest{Namespace: "blobs", Id: "refused"})
		require.NoError(t, err)
		assert.False(t, stat.GetFound())
	})

	// The refusal comes after authorization, so it tells an outsider nothing.
	t.Run("permission is checked first", func(t *testing.T) {
		scope := fullScope()
		scope.AllowedOps = []string{string(auth.OpKVGet)}
		narrow := metadata.AppendToOutgoingContext(context.Background(),
			"x-mindd-capability", "Bearer "+f.mintToken(scope))
		_, err := f.Semantic.Expire(narrow, &semanticv1.ExpireRequest{
			Namespace: "notes", DocId: "d", Action: semanticv1.ExpireAction_EXPIRE_ACTION_INVALIDATE, MaxRows: 1,
		})
		assert.Equal(t, codes.PermissionDenied, status.Code(err))
	})
}
