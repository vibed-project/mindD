package auth

import (
	"testing"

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
