package server_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	adminv1 "github.com/vibed-project/mindD/gen/mindd/admin/v1"
	"github.com/vibed-project/mindD/internal/admin"
	"github.com/vibed-project/mindD/internal/auth"
	"github.com/vibed-project/mindD/internal/config"
	"github.com/vibed-project/mindD/internal/kv"
	"github.com/vibed-project/mindD/internal/obs"
	"github.com/vibed-project/mindD/internal/policy"
	"github.com/vibed-project/mindD/internal/server"
)

// Any valid token may ask what it allows, under a policy that denies
// everything and without an op for it; nobody else may.
func TestWhoAmI(t *testing.T) {
	sec, pub, err := auth.GeneratePASETOKeyPair()
	require.NoError(t, err)
	v, err := auth.NewVerifier(config.AuthConfig{Verifier: "paseto", StrictOps: true, PASETO: config.PASETOConfig{PublicKeyHex: pub}})
	require.NoError(t, err)
	holder := auth.NewVerifierHolder(v)
	deny, err := policy.NewRuleEngine(policy.Spec{Default: policy.DefaultDeny})
	require.NoError(t, err)
	logSetup, err := obs.NewLogger(config.LoggingConfig{Level: "error", Format: "json"})
	require.NoError(t, err)

	addr := freePort(t)
	srv, err := server.New(config.ServerConfig{GRPC: config.GRPCConfig{TCP: addr}, ShutdownTimeout: 2 * time.Second}, server.Deps{
		Logger: logSetup.Logger, Verifier: holder, Policy: deny, KV: kv.NewRegistry(),
		Admin: admin.NewService(&config.Config{TenantIsolation: true}, holder, nil, "1", "c"),
	})
	require.NoError(t, err)
	_, err = srv.Start()
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	c := adminv1.NewAdminClient(conn)
	ask := func(scope auth.Scope, ttl time.Duration) (*adminv1.WhoAmIResponse, error) {
		tok, err := auth.IssuePASETO(sec, scope, ttl, "tid", auth.WithSubject("run:42"))
		require.NoError(t, err)
		return c.WhoAmI(withToken(context.Background(), tok), &adminv1.WhoAmIRequest{})
	}

	scope := auth.Scope{Tenant: "acme", Agent: "drone", NamespacePattern: []string{"kv/*", "lease/*"}, AllowedOps: []string{"kv.get"}}
	me, err := ask(scope, time.Minute)
	require.NoError(t, err)
	assert.Equal(t, "acme", me.GetTenant())
	assert.Equal(t, "drone", me.GetAgent())
	assert.Equal(t, "run:42", me.GetSubject())
	assert.Equal(t, "mindd", me.GetIssuer())
	assert.Equal(t, "tid", me.GetTokenId())
	assert.WithinDuration(t, time.Now().Add(time.Minute), me.GetExpiresAt().AsTime(), 10*time.Second)
	assert.Equal(t, []string{"kv/*", "lease/*"}, me.GetNamespaces())
	assert.Equal(t, []string{"kv.get"}, me.GetOps())
	assert.Empty(t, me.GetKeyPrefixes(), "not confined")
	assert.True(t, me.GetTenantIsolation())
	assert.Equal(t, []string{"key_prefixes", "strict_ops"}, me.GetFeatures())

	scope.KeyPrefixes = auth.KeyPrefixes{"lease/*": {"run/42/"}, "kv/*": {"run/42/", "shared/"}}
	me, err = ask(scope, time.Minute)
	require.NoError(t, err)
	require.Len(t, me.GetKeyPrefixes(), 2)
	assert.Equal(t, "kv/*", me.GetKeyPrefixes()[0].GetNamespacePattern())
	assert.Equal(t, []string{"run/42/", "shared/"}, me.GetKeyPrefixes()[0].GetPrefixes())
	assert.Equal(t, "lease/*", me.GetKeyPrefixes()[1].GetNamespacePattern())

	_, err = ask(scope, -time.Minute)
	assert.Equal(t, codes.Unauthenticated, status.Code(err), "expired")
	_, err = c.WhoAmI(context.Background(), &adminv1.WhoAmIRequest{})
	assert.Equal(t, codes.Unauthenticated, status.Code(err), "no token")
}
