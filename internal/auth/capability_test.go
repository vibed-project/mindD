package auth

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestPermitsOp(t *testing.T) {
	tests := []struct {
		name    string
		grants  []string
		allowed []Op
		denied  []Op
	}{
		{
			name:    "qualified op grants only itself",
			grants:  []string{"kv.get"},
			allowed: []Op{OpKVGet},
			denied:  []Op{OpKVPut, OpArtifactGet, OpSemanticGet},
		},
		{
			name:    "verb-only grants still cross blocks for older ops",
			grants:  []string{"get", "scan", "delete"},
			allowed: []Op{OpKVGet, OpArtifactGet, OpGraphGet, OpKVScan, OpKVDelete, OpSemanticDelete},
			denied:  []Op{OpSemanticGet, OpSemanticScan, OpKVPut},
		},
		{
			name:    "mindctl default scope does not reach qualified-only ops",
			grants:  []string{"get", "put", "delete", "scan"},
			allowed: []Op{OpKVGet, OpKVPut, OpKVDelete, OpKVScan},
			denied:  []Op{OpSemanticGet, OpSemanticScan},
		},
		{
			name:    "qualified grant reaches a qualified-only op",
			grants:  []string{"semantic.get"},
			allowed: []Op{OpSemanticGet},
			denied:  []Op{OpSemanticScan, OpKVGet},
		},
		{
			name:   "block wildcard grants its block and nothing else",
			grants: []string{"kv.*"},
			allowed: []Op{
				OpKVGet, OpKVPut, OpKVDelete, OpKVScan,
			},
			denied: []Op{
				OpEpisodicAppend, OpSemanticGet, OpSemanticSearch, OpArtifactGet,
				OpLeaseAcquire, OpGraphGet, OpAdminInspect,
			},
		},
		{
			name:   "block wildcard covers qualified-only ops in its block",
			grants: []string{"semantic.*"},
			allowed: []Op{
				OpSemanticUpsert, OpSemanticSearch, OpSemanticDelete, OpSemanticExpire,
				OpSemanticGet, OpSemanticScan,
			},
			denied: []Op{OpKVGet, OpKVScan},
		},
		{
			name:    "star grants everything",
			grants:  []string{"*"},
			allowed: []Op{OpKVGet, OpSemanticGet, OpSemanticScan, OpAdminInspect},
		},
		{
			name:   "partial and malformed wildcards grant nothing",
			grants: []string{"k*", ".*", "*.get", "kv*", "kv.g*", ""},
			denied: []Op{OpKVGet, OpSemanticGet},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &Capability{Scope: Scope{AllowedOps: tt.grants}}
			for _, op := range tt.allowed {
				assert.Truef(t, c.PermitsOp(op), "%q should grant %s", tt.grants, op)
			}
			for _, op := range tt.denied {
				assert.Falsef(t, c.PermitsOp(op), "%q should not grant %s", tt.grants, op)
			}
		})
	}
}

func TestPermitsNamespace_PrefixScoping(t *testing.T) {
	tests := []struct {
		name     string
		patterns []string
		allowed  [][2]string // {block, namespace}
		denied   [][2]string
	}{
		{
			name:     "prefix grant does not reach a sibling prefix",
			patterns: []string{"kv/a-*"},
			allowed:  [][2]string{{"kv", "a-"}, {"kv", "a-1"}, {"kv", "a-b-c"}},
			denied: [][2]string{
				{"kv", "b"}, {"kv", "a"}, {"kv", "ba-1"}, {"kv", "A-1"},
				{"kv", ""}, {"episodic", "a-1"}, {"semantic", "a-1"},
			},
		},
		{
			name:     "exact grant is exact",
			patterns: []string{"kv/a"},
			allowed:  [][2]string{{"kv", "a"}},
			denied:   [][2]string{{"kv", "a2"}, {"kv", "a-1"}, {"kv", "b"}, {"episodic", "a"}},
		},
		{
			name:     "block wildcard stays in its block",
			patterns: []string{"kv/*"},
			allowed:  [][2]string{{"kv", "a"}, {"kv", "b"}},
			denied:   [][2]string{{"episodic", "a"}, {"kvx", "a"}},
		},
		{
			name:     "only a trailing star is a wildcard",
			patterns: []string{"kv/*-a", "kv/a*b"},
			allowed:  [][2]string{{"kv", "*-a"}, {"kv", "a*b"}},
			denied:   [][2]string{{"kv", "x-a"}, {"kv", "ab"}, {"kv", "axb"}},
		},
		{
			name:     "no patterns grant nothing",
			patterns: nil,
			denied:   [][2]string{{"kv", "a"}, {"kv", ""}},
		},
		{
			name:     "empty pattern grants nothing",
			patterns: []string{""},
			denied:   [][2]string{{"kv", "a"}, {"kv", ""}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &Capability{Scope: Scope{NamespacePattern: tt.patterns}}
			for _, n := range tt.allowed {
				assert.Truef(t, c.PermitsNamespace(n[0], n[1]), "%q should grant %s/%s", tt.patterns, n[0], n[1])
			}
			for _, n := range tt.denied {
				assert.Falsef(t, c.PermitsNamespace(n[0], n[1]), "%q should not grant %s/%s", tt.patterns, n[0], n[1])
			}
		})
	}
}

// A bare "inspect" grant was meant for lease.inspect: it must not reach the
// cross-namespace admin.inspect, which needs its full name, "admin.*" or "*".
func TestPermitsOp_AdminNeedsQualifiedGrant(t *testing.T) {
	bare := &Capability{Scope: Scope{AllowedOps: []string{"inspect"}}}
	assert.False(t, bare.PermitsOp(OpAdminInspect), "a bare verb does not reach admin.inspect")
	assert.True(t, bare.PermitsOp(OpLeaseInspect), "it still reaches lease.inspect, as before")

	// Qualified and block-wildcard grants for another block do not reach admin.
	for _, grants := range [][]string{{"lease.inspect"}, {"lease.*"}, {"kv.*", "semantic.*"}, {"inspect.*"}} {
		c := &Capability{Scope: Scope{AllowedOps: grants}}
		assert.Falsef(t, c.PermitsOp(OpAdminInspect), "%q should not grant admin.inspect", grants)
	}

	for _, grants := range [][]string{{"admin.inspect"}, {"admin.*"}, {"*"}} {
		c := &Capability{Scope: Scope{AllowedOps: grants}}
		assert.Truef(t, c.PermitsOp(OpAdminInspect), "%q should grant admin.inspect", grants)
	}
	// An admin grant does not reach other blocks' same-named verb.
	c := &Capability{Scope: Scope{AllowedOps: []string{"admin.inspect"}}}
	assert.False(t, c.PermitsOp(OpLeaseInspect))
}

func TestBareOps(t *testing.T) {
	assert.Empty(t, BareOps(nil))
	assert.Empty(t, BareOps([]string{"*", "kv.*", "kv.get", "admin.inspect"}))
	assert.Equal(t, []string{"get", "inspect"}, BareOps([]string{"kv.put", "get", "*", "inspect"}))
}

func TestCapability_Expired(t *testing.T) {
	now := time.Now()
	assert.False(t, (&Capability{}).Expired(now), "zero ExpiresAt never expires")
	assert.True(t, (&Capability{ExpiresAt: now}).Expired(now), "expiry is exclusive")
	assert.True(t, (&Capability{ExpiresAt: now.Add(-time.Second)}).Expired(now))
	assert.False(t, (&Capability{ExpiresAt: now.Add(time.Second)}).Expired(now))
}
