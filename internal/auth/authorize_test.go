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
	assert.Equal(t, View{Namespace: "scratchpad", Tenant: "", Capability: c, Keys: KeyFilter{All: true}}, v, "single tenant: storage as requested")

	v, err = Authorize(ctx, "kv", "scratchpad", OpKVGet, true)
	require.NoError(t, err)
	assert.Equal(t, QualifyNamespace("acme", "scratchpad", true), v.Namespace)
	assert.Equal(t, "acme", v.Tenant)
	assert.Same(t, c, v.Capability)
}

func TestAuthorize_KeyPrefixes(t *testing.T) {
	c := &Capability{Scope: Scope{
		Tenant: "acme", NamespacePattern: []string{"*"}, AllowedOps: []string{"*"},
		KeyPrefixes: KeyPrefixes{"kv/run-state": {"run/42/"}, "episodic/transcripts": {"run/42/"}},
	}}
	ctx := WithCapability(context.Background(), c)

	v, err := Authorize(ctx, "kv", "run-state", OpKVGet, false)
	require.NoError(t, err)
	assert.Equal(t, KeyFilter{Prefixes: []string{"run/42/"}}, v.Keys)

	v, err = Authorize(ctx, "kv", "shared", OpKVGet, false)
	require.NoError(t, err)
	assert.True(t, v.Keys.All, "a namespace the claim does not name is not confined")

	// A block that does not enforce key prefixes yet refuses a token confined
	// there, rather than let it reach every key.
	_, err = Authorize(ctx, "episodic", "transcripts", OpEpisodicRange, false)
	assert.Equal(t, codes.PermissionDenied, status.Code(err))
	assert.Contains(t, status.Convert(err).Message(), "does not support key_prefixes yet")
	_, err = Authorize(ctx, "episodic", "other", OpEpisodicRange, false)
	assert.NoError(t, err, "but not a namespace the token is not confined in")

	for _, block := range []string{"semantic", "graph", "episodic"} {
		all := WithCapability(context.Background(), &Capability{Scope: Scope{
			Tenant: "acme", NamespacePattern: []string{"*"}, AllowedOps: []string{"*"}, KeyPrefixes: KeyPrefixes{"*": {"run/42/"}},
		}})
		_, err := Authorize(all, block, "x", Op(block+".get"), false)
		assert.Equalf(t, codes.PermissionDenied, status.Code(err), "%s", block)
	}
	for _, block := range []string{"kv", "lease", "artifact"} {
		all := WithCapability(context.Background(), &Capability{Scope: Scope{
			Tenant: "acme", NamespacePattern: []string{"*"}, AllowedOps: []string{"*"}, KeyPrefixes: KeyPrefixes{"*": {"run/42/"}},
		}})
		v, err := Authorize(all, block, "x", Op(block+".get"), false)
		require.NoErrorf(t, err, "%s", block)
		assert.False(t, v.Keys.All)
	}
}
