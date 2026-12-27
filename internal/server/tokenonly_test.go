package server_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffetls/tlsconfig"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	adminv1 "github.com/vibed-project/mindD/gen/mindd/admin/v1"
	kvv1 "github.com/vibed-project/mindD/gen/mindd/kv/v1"
	"github.com/vibed-project/mindD/internal/admin"
	"github.com/vibed-project/mindD/internal/auth"
	"github.com/vibed-project/mindD/internal/config"
	"github.com/vibed-project/mindD/internal/interceptor"
	"github.com/vibed-project/mindD/internal/kv"
	memdrv "github.com/vibed-project/mindD/internal/kv/drivers/memory"
	"github.com/vibed-project/mindD/internal/server"
	"github.com/vibed-project/mindD/internal/testenv/spiffetest"
)

const tokenAudience = "mindd"

type tokenOnlyEnv struct {
	*spiffeEnv
	tokenAddr string
	httpAddr  string
	logs      *syncBuffer
}

// startTokenOnly serves a SPIFFE-mode mindD with a token-only gRPC listener
// and gateway, and a verifier that checks aud. tlsFiles, if set, is served on
// the token-only listeners in place of the SVID.
func startTokenOnly(t *testing.T, tlsFiles *config.TLSConfig) *tokenOnlyEnv {
	t.Helper()
	e := &spiffeEnv{ca: spiffetest.NewCA(t, "example.org")}
	serverSVID := e.ca.SVID(t, "/mindd/test", time.Now().Add(time.Hour))
	e.serverID = serverSVID.ID
	sec, pub, err := auth.GeneratePASETOKeyPair()
	require.NoError(t, err)
	e.sec = sec
	v, err := auth.NewVerifier(config.AuthConfig{
		Verifier: "paseto", Audience: tokenAudience, PASETO: config.PASETOConfig{PublicKeyHex: pub},
	})
	require.NoError(t, err)
	logs := &syncBuffer{}
	reg := kv.NewRegistry()
	require.NoError(t, reg.Bind("scratchpad", memdrv.New(memdrv.Options{SweeperInterval: -1})))
	e.addr = freePort(t)
	e.uds = filepath.Join(t.TempDir(), "mindd.sock")
	env := &tokenOnlyEnv{spiffeEnv: e, tokenAddr: freePort(t), logs: logs}
	srv, err := server.New(config.ServerConfig{
		GRPC: config.GRPCConfig{TCP: e.addr, UDS: e.uds}, ShutdownTimeout: 2 * time.Second,
	}, server.Deps{
		Logger: slog.New(slog.NewJSONHandler(logs, nil)), Verifier: v, KV: reg,
		Admin: admin.NewService(&config.Config{}, v, nil, "1", "c"),
		SPIFFE: &server.SPIFFE{
			SVID: serverSVID, Bundle: e.ca.Bundle(), TrustDomain: e.ca.TD,
			AllowedPeers: []string{"spiffe://example.org/hived/*/keeper", "spiffe://example.org/ops/*"},
			Admins:       []string{"spiffe://example.org/ops/admin"},
			TokenOnly:    &config.TokenOnlyConfig{GRPCTCP: env.tokenAddr, HTTPAddr: "127.0.0.1:0", TLS: tlsFiles},
		},
	})
	require.NoError(t, err)
	e.srv = srv
	_, err = srv.Start()
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	hs, err := srv.TokenOnlyGateway(ctx)
	require.NoError(t, err)
	require.NotNil(t, hs)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	env.httpAddr = lis.Addr().String()
	go func() { _ = hs.ServeTLS(lis, "", "") }()
	t.Cleanup(func() {
		cancel()
		_ = hs.Close()
		sctx, scancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer scancel()
		_ = srv.Shutdown(sctx)
		_ = reg.Close()
	})
	return env
}

// tokenHeader is a token for kv/scratchpad with the given audience and ops.
func (e *tokenOnlyEnv) tokenHeader(t *testing.T, aud string, ops ...string) string {
	t.Helper()
	var opts []auth.IssueOption
	if aud != "" {
		opts = append(opts, auth.WithAudience(aud))
	}
	tok, err := auth.IssuePASETO(e.sec, auth.Scope{
		Tenant: "acme", NamespacePattern: []string{"kv/scratchpad"}, AllowedOps: ops,
	}, time.Minute, "", opts...)
	require.NoError(t, err)
	return "Bearer " + tok
}

func (e *tokenOnlyEnv) withToken(t *testing.T, aud string, ops ...string) context.Context {
	t.Helper()
	ctx, cancel := short()
	t.Cleanup(cancel)
	return metadata.AppendToOutgoingContext(ctx, interceptor.CapabilityHeader, e.tokenHeader(t, aud, ops...))
}

// dialTokenOnly connects to the token-only listener as a caller without an
// SVID: it checks mindD's SVID against the bundle and presents nothing.
func (e *tokenOnlyEnv) dialTokenOnly(t *testing.T, tc *tls.Config) *grpc.ClientConn {
	t.Helper()
	if tc == nil {
		tc = tlsconfig.TLSClientConfig(e.ca.Bundle(), tlsconfig.AuthorizeID(e.serverID))
	}
	conn, err := grpc.NewClient(e.tokenAddr, grpc.WithTransportCredentials(credentials.NewTLS(tc)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestTokenOnly_gRPC(t *testing.T) {
	e := startTokenOnly(t, nil)
	cell := kvv1.NewKVClient(e.dialTokenOnly(t, nil))

	// A caller without an SVID and with a token: the token decides.
	_, err := cell.Put(e.withToken(t, tokenAudience, "kv.*"), &kvv1.PutRequest{Namespace: "scratchpad", Key: "k", Value: []byte("v")})
	require.NoError(t, err)
	resp, err := cell.Get(e.withToken(t, tokenAudience, "kv.get"), &kvv1.GetRequest{Namespace: "scratchpad", Key: "k"})
	require.NoError(t, err)
	assert.Equal(t, []byte("v"), resp.GetValue())

	// The token alone decides data access, as on every other listener.
	_, err = cell.Put(e.withToken(t, tokenAudience, "kv.get"), &kvv1.PutRequest{Namespace: "scratchpad", Key: "k", Value: []byte("w")})
	assert.Equal(t, codes.PermissionDenied, status.Code(err))

	ctx, cancel := short()
	defer cancel()
	t.Run("no token", func(t *testing.T) {
		_, err := cell.Get(ctx, &kvv1.GetRequest{Namespace: "scratchpad", Key: "k"})
		assert.Equal(t, codes.Unauthenticated, status.Code(err))
	})
	t.Run("a token for another audience", func(t *testing.T) {
		_, err := cell.Get(e.withToken(t, "vibed", "kv.*"), &kvv1.GetRequest{Namespace: "scratchpad", Key: "k"})
		assert.Equal(t, codes.Unauthenticated, status.Code(err))
	})
	t.Run("a token without aud", func(t *testing.T) {
		_, err := cell.Get(e.withToken(t, "", "kv.*"), &kvv1.GetRequest{Namespace: "scratchpad", Key: "k"})
		assert.Equal(t, codes.Unauthenticated, status.Code(err))
	})
	t.Run("admin without a token", func(t *testing.T) {
		_, err := adminv1.NewAdminClient(e.dialTokenOnly(t, nil)).ListNamespaces(ctx, &adminv1.ListNamespacesRequest{})
		assert.Equal(t, codes.Unauthenticated, status.Code(err))
	})
	t.Run("admin from an admin SVID without a token", func(t *testing.T) {
		// The listener asks for no client certificate, so the admin SVID is
		// never sent and gives nothing here.
		tc := tlsconfig.MTLSClientConfig(e.ca.SVID(t, "/ops/admin", time.Now().Add(time.Hour)), e.ca.Bundle(), tlsconfig.AuthorizeID(e.serverID))
		_, err := adminv1.NewAdminClient(e.dialTokenOnly(t, tc)).ListNamespaces(ctx, &adminv1.ListNamespacesRequest{})
		assert.Equal(t, codes.Unauthenticated, status.Code(err))
	})
	t.Run("admin with a token that grants admin.inspect", func(t *testing.T) {
		_, err := adminv1.NewAdminClient(e.dialTokenOnly(t, nil)).ListNamespaces(
			e.withToken(t, tokenAudience, string(auth.OpAdminInspect)), &adminv1.ListNamespacesRequest{})
		require.NoError(t, err)
	})
	t.Run("plaintext", func(t *testing.T) {
		conn, err := grpc.NewClient(e.tokenAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		defer func() { _ = conn.Close() }()
		_, err = kvv1.NewKVClient(conn).Get(e.withToken(t, tokenAudience, "kv.*"), &kvv1.GetRequest{Namespace: "scratchpad", Key: "k"})
		assert.Equal(t, codes.Unavailable, status.Code(err))
	})
}

// The mTLS listener keeps its guarantee while a token-only listener is open:
// every peer has an allowed SVID.
func TestTokenOnly_mTLSListenerUnchanged(t *testing.T) {
	e := startTokenOnly(t, nil)
	in := time.Now().Add(time.Hour)

	keeper := e.dial(t, e.ca.SVID(t, "/hived/h1/keeper", in), e.ca.Bundle())
	_, err := kvv1.NewKVClient(keeper).Put(e.withToken(t, tokenAudience, "kv.*"), &kvv1.PutRequest{Namespace: "scratchpad", Key: "k", Value: []byte("v")})
	require.NoError(t, err)

	t.Run("a peer not in allowed_peers", func(t *testing.T) {
		conn := e.dial(t, e.ca.SVID(t, "/hived/h1/drone", in), e.ca.Bundle())
		_, err := kvv1.NewKVClient(conn).Get(e.withToken(t, tokenAudience, "kv.*"), &kvv1.GetRequest{Namespace: "scratchpad", Key: "k"})
		assert.Equal(t, codes.Unavailable, status.Code(err), "refused in the handshake: %v", err)
	})
	t.Run("a caller without an SVID", func(t *testing.T) {
		tc := tlsconfig.TLSClientConfig(e.ca.Bundle(), tlsconfig.AuthorizeID(e.serverID))
		conn, err := grpc.NewClient(e.addr, grpc.WithTransportCredentials(credentials.NewTLS(tc)))
		require.NoError(t, err)
		defer func() { _ = conn.Close() }()
		_, err = kvv1.NewKVClient(conn).Get(e.withToken(t, tokenAudience, "kv.*"), &kvv1.GetRequest{Namespace: "scratchpad", Key: "k"})
		assert.Equal(t, codes.Unavailable, status.Code(err))
	})
	t.Run("the admin SVID still works on mTLS", func(t *testing.T) {
		ctx, cancel := short()
		defer cancel()
		ops := e.dial(t, e.ca.SVID(t, "/ops/admin", in), e.ca.Bundle())
		_, err := adminv1.NewAdminClient(ops).ListNamespaces(ctx, &adminv1.ListNamespacesRequest{})
		require.NoError(t, err)
	})
}

func TestTokenOnly_AccessLogNamesTheListener(t *testing.T) {
	e := startTokenOnly(t, nil)
	cell := kvv1.NewKVClient(e.dialTokenOnly(t, nil))
	_, err := cell.Put(e.withToken(t, tokenAudience, "kv.*"), &kvv1.PutRequest{Namespace: "scratchpad", Key: "cell", Value: []byte("v")})
	require.NoError(t, err)
	keeper := e.dial(t, e.ca.SVID(t, "/hived/h1/keeper", time.Now().Add(time.Hour)), e.ca.Bundle())
	_, err = kvv1.NewKVClient(keeper).Get(e.withToken(t, tokenAudience, "kv.*"), &kvv1.GetRequest{Namespace: "scratchpad", Key: "cell"})
	require.NoError(t, err)

	lines := e.logs.rpcLines(t)
	require.Len(t, lines, 2)
	assert.Equal(t, "/mindd.kv.v1.KV/Put", lines[0]["method"])
	assert.Equal(t, server.ListenerTokenOnlyGRPC, lines[0]["listener"])
	assert.Equal(t, "/mindd.kv.v1.KV/Get", lines[1]["method"])
	assert.NotContains(t, lines[1], "listener", "the mTLS listener's lines are as before")
}

func TestTokenOnly_HTTPGateway(t *testing.T) {
	e := startTokenOnly(t, nil)
	tc := tlsconfig.TLSClientConfig(e.ca.Bundle(), tlsconfig.AuthorizeID(e.serverID))
	c := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{TLSClientConfig: tc, ForceAttemptHTTP2: true}}
	call := func(token string) int {
		req, err := http.NewRequest(http.MethodPost, "https://"+e.httpAddr+"/mindd.kv.v1.KV/Put",
			strings.NewReader(`{"namespace":"scratchpad","key":"h","value":"dg=="}`))
		require.NoError(t, err)
		if token != "" {
			req.Header.Set(interceptor.CapabilityHeader, token)
		}
		resp, err := c.Do(req)
		require.NoError(t, err)
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	assert.Equal(t, http.StatusOK, call(e.tokenHeader(t, tokenAudience, "kv.*")))
	assert.Equal(t, http.StatusUnauthorized, call(""))
	assert.Equal(t, http.StatusUnauthorized, call(e.tokenHeader(t, "vibed", "kv.*")))

	lines := e.logs.rpcLines(t)
	require.NotEmpty(t, lines)
	for _, l := range lines {
		assert.Equal(t, server.ListenerTokenOnlyHTTP, l["listener"])
	}
}

// With token_only.tls, the token-only listener serves those files, so a
// caller verifies it with an ordinary CA and host name.
func TestTokenOnly_CertificateFiles(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath, caPEM := genSelfSignedECDSACert(t, dir, "127.0.0.1")
	e := startTokenOnly(t, &config.TLSConfig{CertFile: certPath, KeyFile: keyPath})
	pool := x509.NewCertPool()
	require.True(t, pool.AppendCertsFromPEM(caPEM))
	host, _, err := net.SplitHostPort(e.tokenAddr)
	require.NoError(t, err)
	conn := e.dialTokenOnly(t, &tls.Config{RootCAs: pool, ServerName: host, MinVersion: tls.VersionTLS13})
	_, err = kvv1.NewKVClient(conn).Put(e.withToken(t, tokenAudience, "kv.*"), &kvv1.PutRequest{Namespace: "scratchpad", Key: "k", Value: []byte("v")})
	require.NoError(t, err)
}

func TestTokenOnly_TLSRefusesClientCA(t *testing.T) {
	ca := spiffetest.NewCA(t, "example.org")
	_, err := server.TokenOnlyTLS(&server.SPIFFE{
		SVID: ca.SVID(t, "/mindd/test", time.Now().Add(time.Hour)),
		TokenOnly: &config.TokenOnlyConfig{GRPCTCP: ":0", TLS: &config.TLSConfig{
			CertFile: "/c", KeyFile: "/k", ClientCAFile: "/ca",
		}},
	}, []string{"h2"}, nil)
	require.ErrorContains(t, err, "client CA")
	_, err = server.TokenOnlyTLS(&server.SPIFFE{}, []string{"h2"}, nil)
	require.Error(t, err)
}

// Off by default: without token_only a SPIFFE-mode mindD opens no other
// listener and no token-only gateway, and its log lines name no listener.
func TestTokenOnly_OffByDefault(t *testing.T) {
	e := startSPIFFE(t)
	hs, err := e.srv.TokenOnlyGateway(context.Background())
	require.NoError(t, err)
	assert.Nil(t, hs)
	_, err = server.TokenOnlyTLS(&server.SPIFFE{}, []string{"h2"}, nil)
	require.Error(t, err)

	// A caller without an SVID has no way in over TCP.
	tc := tlsconfig.TLSClientConfig(e.ca.Bundle(), tlsconfig.AuthorizeID(e.serverID))
	conn, err := grpc.NewClient(e.addr, grpc.WithTransportCredentials(credentials.NewTLS(tc)))
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	ctx, cancel := short()
	defer cancel()
	_, err = kvv1.NewKVClient(conn).Get(metadata.AppendToOutgoingContext(ctx, interceptor.CapabilityHeader, e.header(t, "kv.*")),
		&kvv1.GetRequest{Namespace: "scratchpad", Key: "k"})
	assert.Equal(t, codes.Unavailable, status.Code(err))
}
