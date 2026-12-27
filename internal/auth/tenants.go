package auth

import (
	"context"
	"sync"
)

// WatchTenants wraps v for a deployment without tenant isolation. The first
// time a verified token names a tenant other than the first one seen, warn is
// called once with both: from then on two tenants share one store. Verification
// itself is unchanged.
func WatchTenants(v TokenVerifier, warn func(first, other string)) TokenVerifier {
	return &tenantWatch{next: v, warn: warn}
}

type tenantWatch struct {
	next TokenVerifier
	warn func(first, other string)

	mu     sync.Mutex
	first  string
	seen   bool
	warned bool
}

func (w *tenantWatch) Verify(ctx context.Context, token string) (*Capability, error) {
	c, err := w.next.Verify(ctx, token)
	if err != nil || c == nil {
		return c, err
	}
	w.mu.Lock()
	switch {
	case w.warned:
		w.mu.Unlock()
	case !w.seen:
		w.first, w.seen = c.Scope.Tenant, true
		w.mu.Unlock()
	case c.Scope.Tenant != w.first:
		w.warned = true
		first := w.first
		w.mu.Unlock()
		w.warn(first, c.Scope.Tenant)
	default:
		w.mu.Unlock()
	}
	return c, nil
}

// Unwrap returns the wrapped verifier.
func (w *tenantWatch) Unwrap() TokenVerifier { return w.next }
