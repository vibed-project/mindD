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
	"github.com/vibed-project/mindD/internal/auth"
)

func refs() []*commonv1.Ref {
	return []*commonv1.Ref{
		{Block: "artifact", Namespace: "blobs", Id: "a", Version: "v1", Fragment: "page=1"},
		{Block: "episodic", Namespace: "events", Id: "e1"},
	}
}

func putArtifact(ctx context.Context, f *bufFixture, init *artifactv1.PutInit) error {
	up, err := f.Artifact.Put(ctx)
	if err != nil {
		return err
	}
	if err := up.Send(&artifactv1.PutRequest{Body: &artifactv1.PutRequest_Init{Init: init}}); err != nil {
		return err
	}
	// The server may already have ended the stream, so ignore Send's error.
	_ = up.Send(&artifactv1.PutRequest{Body: &artifactv1.PutRequest_Chunk{
		Chunk: &artifactv1.PutChunk{Data: bytes.Repeat([]byte("x"), 16)},
	}})
	_, err = up.CloseAndRecv()
	return err
}

// Episodic events and artifacts store derived_from and return it on every read.
func TestE2E_DerivedFromEpisodicAndArtifact(t *testing.T) {
	f := newBufFixture(t)
	ctx := metadata.AppendToOutgoingContext(context.Background(),
		"x-mindd-capability", "Bearer "+f.mintToken(fullScope()))

	t.Run("episodic", func(t *testing.T) {
		app, err := f.Episodic.Append(ctx, &episodicv1.AppendRequest{Namespace: "events", Type: "m", DerivedFrom: refs()})
		require.NoError(t, err)
		assert.Len(t, app.GetEvent().GetDerivedFrom(), 2)

		stream, err := f.Episodic.Range(ctx, &episodicv1.RangeRequest{Namespace: "events"})
		require.NoError(t, err)
		ev, err := stream.Recv()
		require.NoError(t, err)
		assert.Equal(t, "page=1", ev.GetDerivedFrom()[0].GetFragment())
		assert.Equal(t, "e1", ev.GetDerivedFrom()[1].GetId())
		_, err = stream.Recv()
		assert.ErrorIs(t, err, io.EOF)
	})

	t.Run("artifact", func(t *testing.T) {
		require.NoError(t, putArtifact(ctx, f, &artifactv1.PutInit{Namespace: "blobs", Id: "derived", DerivedFrom: refs()}))
		stat, err := f.Artifact.Stat(ctx, &artifactv1.StatRequest{Namespace: "blobs", Id: "derived"})
		require.NoError(t, err)
		require.True(t, stat.GetFound())
		assert.Len(t, stat.GetMeta().GetDerivedFrom(), 2)
		assert.Equal(t, "a", stat.GetMeta().GetDerivedFrom()[0].GetId())
	})
}

// A malformed reference is refused before anything is stored.
func TestE2E_DerivedFromInvalidIsRefused(t *testing.T) {
	f := newBufFixture(t)
	ctx := metadata.AppendToOutgoingContext(context.Background(),
		"x-mindd-capability", "Bearer "+f.mintToken(fullScope()))
	bad := []*commonv1.Ref{{Block: "nonsense", Namespace: "n", Id: "i"}}
	tooMany := make([]*commonv1.Ref, 17)
	for i := range tooMany {
		tooMany[i] = &commonv1.Ref{Block: "kv", Namespace: "n", Id: "i"}
	}

	for name, in := range map[string][]*commonv1.Ref{"unknown block": bad, "too many": tooMany} {
		t.Run("episodic "+name, func(t *testing.T) {
			_, err := f.Episodic.Append(ctx, &episodicv1.AppendRequest{Namespace: "events", Type: "m", DerivedFrom: in})
			assert.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
			stream, err := f.Episodic.Range(ctx, &episodicv1.RangeRequest{Namespace: "events"})
			require.NoError(t, err)
			_, err = stream.Recv()
			assert.ErrorIs(t, err, io.EOF, "no event may have been appended")
		})
		t.Run("artifact "+name, func(t *testing.T) {
			err := putArtifact(ctx, f, &artifactv1.PutInit{Namespace: "blobs", Id: "refused", DerivedFrom: in})
			assert.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
			stat, err := f.Artifact.Stat(ctx, &artifactv1.StatRequest{Namespace: "blobs", Id: "refused"})
			require.NoError(t, err)
			assert.False(t, stat.GetFound())
		})
	}

	// Validation comes after authorization, so it tells an outsider nothing.
	t.Run("permission is checked first", func(t *testing.T) {
		scope := fullScope()
		scope.AllowedOps = []string{string(auth.OpKVGet)}
		narrow := metadata.AppendToOutgoingContext(context.Background(),
			"x-mindd-capability", "Bearer "+f.mintToken(scope))
		_, err := f.Episodic.Append(narrow, &episodicv1.AppendRequest{Namespace: "events", Type: "m", DerivedFrom: bad})
		assert.Equal(t, codes.PermissionDenied, status.Code(err))
	})
}
