package server_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	artifactv1 "github.com/vibed-project/mindD/gen/mindd/artifact/v1"
	episodicv1 "github.com/vibed-project/mindD/gen/mindd/episodic/v1"
	graphv1 "github.com/vibed-project/mindD/gen/mindd/graph/v1"
	kvv1 "github.com/vibed-project/mindD/gen/mindd/kv/v1"
	leasev1 "github.com/vibed-project/mindD/gen/mindd/lease/v1"
	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
	"github.com/vibed-project/mindD/internal/auth"
)

// Every block service makes the same check before it touches a driver, in the
// same order, with the same answers: a namespace outside the token is denied,
// then an op outside it, and only an authorized caller learns whether a
// namespace is configured.
func TestServices_AuthorizeEveryBlock(t *testing.T) {
	f := newBufFixture(t)
	type call func(ctx context.Context, ns string) error
	blocks := []struct {
		block, ns string
		op        auth.Op
		call      call
	}{
		{"kv", "scratchpad", auth.OpKVGet, func(ctx context.Context, ns string) error {
			_, err := f.KV.Get(ctx, &kvv1.GetRequest{Namespace: ns, Key: "k"})
			return err
		}},
		{"episodic", "events", auth.OpEpisodicAppend, func(ctx context.Context, ns string) error {
			_, err := f.Episodic.Append(ctx, &episodicv1.AppendRequest{Namespace: ns, Type: "note"})
			return err
		}},
		{"semantic", "notes", auth.OpSemanticSearch, func(ctx context.Context, ns string) error {
			_, err := f.Semantic.Search(ctx, &semanticv1.SearchRequest{Namespace: ns, QueryText: "q", TopK: 1})
			return err
		}},
		{"artifact", "blobs", auth.OpArtifactStat, func(ctx context.Context, ns string) error {
			_, err := f.Artifact.Stat(ctx, &artifactv1.StatRequest{Namespace: ns, Id: "a"})
			return err
		}},
		{"lease", "locks", auth.OpLeaseInspect, func(ctx context.Context, ns string) error {
			_, err := f.Lease.Inspect(ctx, &leasev1.InspectRequest{Namespace: ns, Key: "k"})
			return err
		}},
		{"graph", "knowledge", auth.OpGraphGet, func(ctx context.Context, ns string) error {
			_, err := f.Graph.GetNode(ctx, &graphv1.GetNodeRequest{Namespace: ns, Id: "n"})
			return err
		}},
	}
	token := func(ns []string, ops ...string) context.Context {
		return withToken(context.Background(), f.mintToken(auth.Scope{Tenant: "acme", NamespacePattern: ns, AllowedOps: ops}))
	}
	for _, b := range blocks {
		t.Run(b.block, func(t *testing.T) {
			// A pattern for another block does not reach this one.
			err := b.call(token([]string{"other/" + b.ns}, "*"), b.ns)
			assert.Equal(t, codes.PermissionDenied, status.Code(err))
			assert.Equal(t, fmt.Sprintf("namespace %s/%s not in capability scope", b.block, b.ns), status.Convert(err).Message())

			// The namespace, but not the op.
			err = b.call(token([]string{b.block + "/" + b.ns}, "nothing.else"), b.ns)
			assert.Equal(t, codes.PermissionDenied, status.Code(err))
			assert.Equal(t, fmt.Sprintf("op %s not in capability scope", b.op), status.Convert(err).Message())

			// An unconfigured namespace is NotFound only for a caller who may
			// reach it; anyone else gets the same denial as for a real one.
			err = b.call(token([]string{b.block + "/" + b.ns}, "*"), "ghost")
			assert.Equal(t, codes.PermissionDenied, status.Code(err))
			err = b.call(token([]string{"*"}, "*"), "ghost")
			assert.Equal(t, codes.NotFound, status.Code(err))
			assert.Equal(t, `namespace "ghost" not configured`, status.Convert(err).Message())

			// Allowed: the call reaches the driver (any code but the three above).
			err = b.call(token([]string{b.block + "/" + b.ns}, string(b.op)), b.ns)
			assert.NotContains(t, []codes.Code{codes.PermissionDenied, codes.Unauthenticated}, status.Code(err), "%v", err)
			if status.Code(err) == codes.NotFound {
				assert.NotContains(t, status.Convert(err).Message(), "not configured")
			}
		})
	}
}
