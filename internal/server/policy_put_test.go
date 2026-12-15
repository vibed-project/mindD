package server_test

import (
	"context"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	artifactv1 "github.com/vibed-project/mindD/gen/mindd/artifact/v1"
	"github.com/vibed-project/mindD/internal/artifact"
	artifactmem "github.com/vibed-project/mindD/internal/artifact/drivers/memory"
	"github.com/vibed-project/mindD/internal/auth"
	"github.com/vibed-project/mindD/internal/config"
	"github.com/vibed-project/mindD/internal/kv"
	"github.com/vibed-project/mindD/internal/policy"
	"github.com/vibed-project/mindD/internal/server"
)

// A rule that matches on namespace applies to an upload, whose namespace sits
// in the init part of its first message: a denied one stores nothing and
// replaces nothing.
func TestNamespacePolicyAppliesToArtifactPut(t *testing.T) {
	sec, pub, err := auth.GeneratePASETOKeyPair()
	require.NoError(t, err)
	v, err := auth.NewPASETOVerifier(config.PASETOConfig{PublicKeyHex: pub})
	require.NoError(t, err)
	eng, err := policy.NewRuleEngine(policy.Spec{Rules: []policy.Rule{{
		Name: "block-secret-namespaces", Effect: policy.EffectDeny, Match: policy.Match{Namespaces: []string{"secret-*"}},
	}}})
	require.NoError(t, err)
	ctx := context.Background()
	reg := artifact.NewRegistry()
	secret := artifactmem.New(artifactmem.Options{})
	require.NoError(t, reg.Bind("secret-files", secret))
	require.NoError(t, reg.Bind("files", artifactmem.New(artifactmem.Options{})))

	srv, err := server.New(config.ServerConfig{ShutdownTimeout: 2 * time.Second}, server.Deps{
		Logger: slog.New(slog.DiscardHandler), Verifier: v, Policy: eng, KV: kv.NewRegistry(), Artifact: reg,
	})
	require.NoError(t, err)
	lis := bufconn.Listen(1 << 20)
	errs := srv.ServeListener(lis)
	conn, err := grpc.NewClient("passthrough:bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = conn.Close()
		stop, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(stop)
		<-errs
		_ = reg.Close()
	})
	tok, err := auth.IssuePASETO(sec, auth.Scope{Tenant: "acme", NamespacePattern: []string{"artifact/*"}, AllowedOps: []string{"*"}}, time.Minute, "")
	require.NoError(t, err)
	c := artifactv1.NewArtifactClient(conn)
	put := func(ns string) error {
		s, err := c.Put(withToken(ctx, tok))
		require.NoError(t, err)
		// A send fails with io.EOF once the server has refused; the reason
		// comes from CloseAndRecv.
		_ = s.Send(&artifactv1.PutRequest{Body: &artifactv1.PutRequest_Init{Init: &artifactv1.PutInit{Namespace: ns, Id: "report"}}})
		_ = s.Send(&artifactv1.PutRequest{Body: &artifactv1.PutRequest_Chunk{Chunk: &artifactv1.PutChunk{Data: []byte("overwritten")}}})
		_, err = s.CloseAndRecv()
		return err
	}

	require.NoError(t, put("files"))
	assert.Equal(t, codes.PermissionDenied, status.Code(put("secret-files")))
	_, err = secret.Stat(ctx, "secret-files", "report")
	assert.ErrorIs(t, err, artifact.ErrNotFound, "a denied upload must store nothing")
}
