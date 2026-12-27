package auth

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type tenantOf map[string]string

func (m tenantOf) Verify(_ context.Context, tok string) (*Capability, error) {
	t, ok := m[tok]
	if !ok {
		return nil, errors.New("invalid token")
	}
	return &Capability{Scope: Scope{Tenant: t}}, nil
}

func TestWatchTenants(t *testing.T) {
	var mu sync.Mutex
	var warned [][2]string
	v := WatchTenants(tenantOf{"a1": "acme", "a2": "acme", "g": "globex", "i": "initech"}, func(first, other string) {
		mu.Lock()
		warned = append(warned, [2]string{first, other})
		mu.Unlock()
	})
	ctx := context.Background()
	for _, tok := range []string{"a1", "a2", "a1"} {
		c, err := v.Verify(ctx, tok)
		require.NoError(t, err)
		assert.Equal(t, "acme", c.Scope.Tenant)
	}
	assert.Empty(t, warned, "one tenant is no warning")

	_, err := v.Verify(ctx, "forged")
	require.Error(t, err, "a refused token is refused as before")
	assert.Empty(t, warned)

	_, err = v.Verify(ctx, "g")
	require.NoError(t, err, "a second tenant is not refused, only reported")
	_, _ = v.Verify(ctx, "i")
	assert.Equal(t, [][2]string{{"acme", "globex"}}, warned, "warned once")
}

func TestFeaturesLooksThroughWrappers(t *testing.T) {
	strict := StrictOps(tenantOf{})
	assert.Contains(t, Features(WatchTenants(NewVerifierHolder(strict), func(string, string) {})), FeatureStrictOps)
}
