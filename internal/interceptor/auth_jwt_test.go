package interceptor_test

import (
	"context"
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	kvv1 "github.com/vibed-project/mindD/gen/mindd/kv/v1"
	"github.com/vibed-project/mindD/internal/auth"
	"github.com/vibed-project/mindD/internal/config"
	"github.com/vibed-project/mindD/internal/interceptor"
)

// TestAuth_RealJWTVerifier runs the auth interceptor against the real JWT
// verifier, so a rejection in the verifier surfaces as Unauthenticated on the
// wire and never reaches the handler.
func TestAuth_RealJWTVerifier(t *testing.T) {
	secret := []byte("interceptor-test-secret-not-for-production")
	t.Setenv("MINDD_INTERCEPTOR_TEST_SECRET", string(secret))
	v, err := auth.NewJWTVerifier(config.JWTConfig{Alg: "HS256", SecretEnv: "MINDD_INTERCEPTOR_TEST_SECRET"})
	require.NoError(t, err)

	scope := auth.Scope{Tenant: "acme", NamespacePattern: []string{"kv/a-*"}, AllowedOps: []string{"kv.get"}}
	issue := func(key []byte, ttl time.Duration) string {
		tok, err := auth.IssueJWT(key, scope, ttl, "tid")
		require.NoError(t, err)
		return tok
	}
	valid := issue(secret, time.Minute)
	parts := strings.Split(valid, ".")
	algNone := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","typ":"JWT"}`)) + "." + parts[1] + "."

	tests := []struct {
		name   string
		header string
		ok     bool
	}{
		{name: "valid, Bearer prefix", header: "Bearer " + valid, ok: true},
		{name: "valid, lower-case bearer prefix", header: "bearer " + valid, ok: true},
		{name: "valid, no prefix", header: valid, ok: true},
		{name: "alg none", header: "Bearer " + algNone},
		{name: "wrong secret", header: "Bearer " + issue([]byte("another-secret-entirely-wrong-one"), time.Minute)},
		{name: "expired", header: "Bearer " + issue(secret, -time.Second)},
		{name: "two segments", header: "Bearer " + parts[0] + "." + parts[1]},
		{name: "bearer with no token", header: "Bearer "},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, _, echo := newServer(t, v)
			ctx := metadata.AppendToOutgoingContext(context.Background(), interceptor.CapabilityHeader, tt.header)
			_, err := c.Get(ctx, &kvv1.GetRequest{Namespace: "a-1", Key: "k"})
			if tt.ok {
				require.NoError(t, err)
				require.NotNil(t, echo.gotCap)
				assert.Equal(t, "acme", echo.gotCap.Scope.Tenant)
				assert.False(t, echo.gotCap.PermitsNamespace("kv", "b"))
				return
			}
			require.Error(t, err)
			assert.Equal(t, codes.Unauthenticated, status.Code(err))
			assert.Nil(t, echo.gotCap, "handler must not run")
		})
	}
}
