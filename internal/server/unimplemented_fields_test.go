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

	t.Run("semantic lineage", func(t *testing.T) {
		// The valid record ahead of the refused one must not be written either.
		_, err := f.Semantic.Upsert(ctx, &semanticv1.UpsertRequest{Namespace: "notes", Records: []*semanticv1.Record{
			{Id: "sibling", Content: "text"},
			{Id: "refused", Content: "text", DerivedFrom: refs()},
		}})
		refused(t, err)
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
		_, err := f.Semantic.Upsert(narrow, &semanticv1.UpsertRequest{
			Namespace: "notes", Records: []*semanticv1.Record{{Content: "text", DerivedFrom: refs()}},
		})
		assert.Equal(t, codes.PermissionDenied, status.Code(err))
	})
}
