package auth

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// View is what a request may see of one namespace: where its data lives in
// storage, and the capability that was checked. Key and label filters join it
// when tokens can carry them.
type View struct {
	// Namespace is the storage namespace: tenant-qualified when tenant
	// isolation is on, the requested name otherwise (see QualifyNamespace).
	Namespace string
	// Tenant is the storage tenant, for blocks that keep the tenant in its own
	// column: the token's tenant when isolation is on, "" otherwise (see
	// StorageTenant).
	Tenant string
	// Capability is the verified token the decision was made on.
	Capability *Capability
	// Keys is the part of the namespace the token may reach (claim
	// key_prefixes). Keys.All when the claim does not confine this namespace.
	Keys KeyFilter
}

// keyScoped lists the blocks that enforce a key filter: all six today. A
// block added later stays off this list until its service applies View.Keys,
// and Authorize refuses a key-confined token there rather than let it reach
// every key.
var keyScoped = map[string]bool{"kv": true, "lease": true, "artifact": true, "episodic": true, "semantic": true, "graph": true}

// Authorize is the check every block service makes before it touches a driver:
// the request carries a verified capability (else Unauthenticated), the
// capability covers <block>/<namespace> and permits op (else
// PermissionDenied). Whether the namespace is configured is the service's own
// question, asked after this one, so that an unauthorized caller cannot probe
// which namespaces exist. isolate is the server's tenant_isolation setting.
func Authorize(ctx context.Context, block, namespace string, op Op, isolate bool) (View, error) {
	c, ok := FromContext(ctx)
	if !ok {
		return View{}, status.Error(codes.Unauthenticated, "missing capability")
	}
	if !c.PermitsNamespace(block, namespace) {
		return View{}, status.Errorf(codes.PermissionDenied, "namespace %s/%s not in capability scope", block, namespace)
	}
	if !c.PermitsOp(op) {
		return View{}, status.Errorf(codes.PermissionDenied, "op %s not in capability scope", op)
	}
	keys := c.Scope.KeyPrefixes.Filter(block, namespace)
	if !keys.All && !keyScoped[block] {
		return View{}, status.Errorf(codes.PermissionDenied, "the %s block does not support key_prefixes yet: this token is confined to key prefixes in %s/%s", block, block, namespace)
	}
	return View{
		Namespace:  QualifyNamespace(c.Scope.Tenant, namespace, isolate),
		Tenant:     StorageTenant(c.Scope.Tenant, isolate),
		Capability: c,
		Keys:       keys,
	}, nil
}

// KeyDenied is the error for a point operation on a key outside the token's
// key_prefixes.
func KeyDenied(key string) error {
	return status.Errorf(codes.PermissionDenied, "key %q not in capability scope", key)
}
