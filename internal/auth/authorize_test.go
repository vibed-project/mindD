package auth

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestAuthorize(t *testing.T) {
	c := &Capability{Scope: Scope{Tenant: "acme", NamespacePattern: []string{"kv/scratch*"}, AllowedOps: []string{"kv.get"}}}
	ctx := WithCapability(context.Background(), c)

	_, err := Authorize(context.Background(), "kv", "scratchpad", OpKVGet, false)
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
	assert.Equal(t, "missing capability", status.Convert(err).Message())

	_, err = Authorize(ctx, "kv", "secrets", OpKVGet, false)
	assert.Equal(t, codes.PermissionDenied, status.Code(err))
	assert.Equal(t, "namespace kv/secrets not in capability scope", status.Convert(err).Message())

	_, err = Authorize(ctx, "episodic", "scratchpad", OpKVGet, false)
	assert.Equal(t, codes.PermissionDenied, status.Code(err), "the pattern names the block")

	// The namespace is checked before the op.
	_, err = Authorize(ctx, "kv", "secrets", OpKVPut, false)
	assert.Contains(t, status.Convert(err).Message(), "namespace kv/secrets")
	_, err = Authorize(ctx, "kv", "scratchpad", OpKVPut, false)
	assert.Equal(t, codes.PermissionDenied, status.Code(err))
	assert.Equal(t, "op kv.put not in capability scope", status.Convert(err).Message())

	v, err := Authorize(ctx, "kv", "scratchpad", OpKVGet, false)
	require.NoError(t, err)
	assert.Equal(t, View{Namespace: "scratchpad", Tenant: "", Capability: c}, v, "single tenant: storage as requested")

	v, err = Authorize(ctx, "kv", "scratchpad", OpKVGet, true)
	require.NoError(t, err)
	assert.Equal(t, QualifyNamespace("acme", "scratchpad", true), v.Namespace)
	assert.Equal(t, "acme", v.Tenant)
	assert.Same(t, c, v.Capability)
}
