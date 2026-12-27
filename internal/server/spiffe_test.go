package server_test

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spiffe/go-spiffe/v2/bundle/x509bundle"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"github.com/spiffe/go-spiffe/v2/spiffetls/tlsconfig"
	"github.com/spiffe/go-spiffe/v2/svid/x509svid"
	"github.com/spiffe/go-spiffe/v2/workloadapi"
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
	"github.com/vibed-project/mindD/internal/obs"
	"github.com/vibed-project/mindD/internal/server"
	"github.com/vibed-project/mindD/internal/testenv/spiffetest"
)

type spiffeEnv struct {
	addr, uds string
	sec       string
	serverID  spiffeid.ID
	ca        *spiffetest.CA
	srv       *server.Server
}

func startSPIFFE(t *testing.T) *spiffeEnv {
	t.Helper()
	ca := spiffetest.NewCA(t, "example.org")
	serverSVID := ca.SVID(t, "/mindd/test", time.Now().Add(time.Hour))
	sec, pub, err := auth.GeneratePASETOKeyPair()
	require.NoError(t, err)
	v, err := auth.NewPASETOVerifier(config.PASETOConfig{PublicKeyHex: pub})
	require.NoError(t, err)
	logSetup, _ := obs.NewLogger(config.LoggingConfig{Level: "error", Format: "json"})
	reg := kv.NewRegistry()
	require.NoError(t, reg.Bind("scratchpad", memdrv.New(memdrv.Options{SweeperInterval: -1})))
	uds := filepath.Join(t.TempDir(), "mindd.sock")
	addr := freePort(t)
	srv, err := server.New(config.ServerConfig{
		GRPC: config.GRPCConfig{TCP: addr, UDS: uds}, ShutdownTimeout: 2 * time.Second,
	}, server.Deps{
		Logger: logSetup.Logger, Verifier: v, KV: reg,
		Admin: admin.NewService(&config.Config{}, v, nil, "1", "c"),
		SPIFFE: &server.SPIFFE{
			SVID: serverSVID, Bundle: ca.Bundle(), TrustDomain: ca.TD,
			AllowedPeers: []string{"spiffe://example.org/hived/*/keeper", "spiffe://example.org/ops/*"},
			Admins:       []string{"spiffe://example.org/ops/admin"},
		},
	})
	require.NoError(t, err)
	_, err = srv.Start()
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		_ = reg.Close()
	})
	return &spiffeEnv{addr: addr, uds: uds, sec: sec, serverID: serverSVID.ID, ca: ca, srv: srv}
}

func (e *spiffeEnv) dial(t *testing.T, svid x509svid.Source, bundle x509bundle.Source) *grpc.ClientConn {
	t.Helper()
	tc := tlsconfig.MTLSClientConfig(svid, bundle, tlsconfig.AuthorizeID(e.serverID))
	conn, err := grpc.NewClient(e.addr, grpc.WithTransportCredentials(credentials.NewTLS(tc)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func (e *spiffeEnv) header(t *testing.T, ops ...string) string {
	t.Helper()
	tok, err := auth.IssuePASETO(e.sec, auth.Scope{
		Tenant: "acme", NamespacePattern: []string{"kv/scratchpad"}, AllowedOps: ops,
	}, time.Minute, "")
	require.NoError(t, err)
	return "Bearer " + tok
}

func (e *spiffeEnv) token(t *testing.T, ops ...string) context.Context {
	t.Helper()
	return metadata.AppendToOutgoingContext(context.Background(), interceptor.CapabilityHeader, e.header(t, ops...))
}

func short() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 3*time.Second)
}

func TestSPIFFE_mTLS(t *testing.T) {
	e := startSPIFFE(t)
	in := time.Now().Add(time.Hour)
	keeper := e.dial(t, e.ca.SVID(t, "/hived/h1/keeper", in), e.ca.Bundle())

	// An allowed peer with a token: the token decides, as without SPIFFE.
	_, err := kvv1.NewKVClient(keeper).Put(e.token(t, "kv.*"), &kvv1.PutRequest{Namespace: "scratchpad", Key: "k", Value: []byte("v")})
	require.NoError(t, err)

	// An allowed peer without a token gets no data: an SVID is not a capability.
	ctx, cancel := short()
	defer cancel()
	_, err = kvv1.NewKVClient(keeper).Get(ctx, &kvv1.GetRequest{Namespace: "scratchpad", Key: "k"})
	assert.Equal(t, codes.Unauthenticated, status.Code(err))

	// Nor Admin, unless it is in spiffe.admins.
	_, err = adminv1.NewAdminClient(keeper).ListNamespaces(ctx, &adminv1.ListNamespacesRequest{})
	assert.Equal(t, codes.Unauthenticated, status.Code(err))

	for name, src := range map[string]x509svid.Source{
		"a peer not in allowed_peers": e.ca.SVID(t, "/hived/h1/drone", in),
		"another trust domain":        spiffetest.NewCA(t, "evil.example").SVID(t, "/hived/h1/keeper", in),
		"an expired SVID":             e.ca.SVID(t, "/hived/h1/keeper", time.Now().Add(-time.Minute)),
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := short()
			defer cancel()
			conn := e.dial(t, src, e.ca.Bundle())
			_, err := kvv1.NewKVClient(conn).Put(metadata.AppendToOutgoingContext(ctx, interceptor.CapabilityHeader, e.header(t, "kv.*")),
				&kvv1.PutRequest{Namespace: "scratchpad", Key: "k", Value: []byte("v")})
			assert.Equal(t, codes.Unavailable, status.Code(err), "refused in the handshake: %v", err)
		})
	}

	t.Run("a client without a certificate", func(t *testing.T) {
		ctx, cancel := short()
		defer cancel()
		tc := tlsconfig.TLSClientConfig(e.ca.Bundle(), tlsconfig.AuthorizeID(e.serverID))
		conn, err := grpc.NewClient(e.addr, grpc.WithTransportCredentials(credentials.NewTLS(tc)))
		require.NoError(t, err)
		defer func() { _ = conn.Close() }()
		_, err = kvv1.NewKVClient(conn).Get(ctx, &kvv1.GetRequest{Namespace: "scratchpad", Key: "k"})
		assert.Equal(t, codes.Unavailable, status.Code(err))
	})

	t.Run("plaintext", func(t *testing.T) {
		ctx, cancel := short()
		defer cancel()
		conn, err := grpc.NewClient(e.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		defer func() { _ = conn.Close() }()
		_, err = kvv1.NewKVClient(conn).Get(ctx, &kvv1.GetRequest{Namespace: "scratchpad", Key: "k"})
		assert.Equal(t, codes.Unavailable, status.Code(err))
	})

	t.Run("the UDS listener stays plaintext, with tokens", func(t *testing.T) {
		conn, err := grpc.NewClient("unix://"+e.uds, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		defer func() { _ = conn.Close() }()
		resp, err := kvv1.NewKVClient(conn).Get(e.token(t, "kv.*"), &kvv1.GetRequest{Namespace: "scratchpad", Key: "k"})
		require.NoError(t, err)
		assert.Equal(t, []byte("v"), resp.GetValue())
		_, err = adminv1.NewAdminClient(conn).ListNamespaces(context.Background(), &adminv1.ListNamespacesRequest{})
		assert.Equal(t, codes.Unauthenticated, status.Code(err), "no SVID on UDS: no admin without a token")
	})
}

func TestSPIFFE_AdminIdentity(t *testing.T) {
	e := startSPIFFE(t)
	in := time.Now().Add(time.Hour)
	ops := e.dial(t, e.ca.SVID(t, "/ops/admin", in), e.ca.Bundle())
	ctx, cancel := short()
	defer cancel()

	// The admin SVID alone may inspect.
	_, err := adminv1.NewAdminClient(ops).ListNamespaces(ctx, &adminv1.ListNamespacesRequest{})
	require.NoError(t, err)

	// It reads no data.
	_, err = kvv1.NewKVClient(ops).Get(ctx, &kvv1.GetRequest{Namespace: "scratchpad", Key: "k"})
	assert.Equal(t, codes.Unauthenticated, status.Code(err))

	// A token, when sent, decides alone: one without admin.inspect is denied.
	_, err = adminv1.NewAdminClient(ops).ListNamespaces(e.token(t, "kv.get"), &adminv1.ListNamespacesRequest{})
	assert.Equal(t, codes.PermissionDenied, status.Code(err))

	// Another allowed ops peer, not in admins, may not.
	other := e.dial(t, e.ca.SVID(t, "/ops/viewer", in), e.ca.Bundle())
	_, err = adminv1.NewAdminClient(other).ListNamespaces(ctx, &adminv1.ListNamespacesRequest{})
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
}

func TestSPIFFE_HTTPGateway(t *testing.T) {
	e := startSPIFFE(t)
	sp := &server.SPIFFE{
		SVID: e.ca.SVID(t, "/mindd/test", time.Now().Add(time.Hour)), Bundle: e.ca.Bundle(), TrustDomain: e.ca.TD,
		AllowedPeers: []string{"spiffe://example.org/hived/*/keeper"},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mux, err := server.NewHTTPGateway(ctx, "passthrough:///in-process", grpc.WithContextDialer(e.srv.InProcess()))
	require.NoError(t, err)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	hs := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, TLSConfig: server.SPIFFEHTTPTLS(sp)}
	go func() { _ = hs.ServeTLS(lis, "", "") }()
	t.Cleanup(func() { _ = hs.Close() })

	tok := e.header(t, "kv.*")
	call := func(svid x509svid.Source) (*http.Response, error) {
		tc := tlsconfig.MTLSClientConfig(svid, e.ca.Bundle(), tlsconfig.AuthorizeID(e.serverID))
		c := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{TLSClientConfig: tc, ForceAttemptHTTP2: true}}
		req, err := http.NewRequest(http.MethodPost, "https://"+lis.Addr().String()+"/mindd.kv.v1.KV/Put",
			strings.NewReader(`{"namespace":"scratchpad","key":"h","value":"dg=="}`))
		require.NoError(t, err)
		req.Header.Set(interceptor.CapabilityHeader, tok)
		return c.Do(req)
	}
	resp, err := call(e.ca.SVID(t, "/hived/h1/keeper", time.Now().Add(time.Hour)))
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)

	_, err = call(e.ca.SVID(t, "/hived/h1/drone", time.Now().Add(time.Hour)))
	require.Error(t, err, "a peer not in allowed_peers is refused in the handshake")
}

// TestSPIFFE_WorkloadAPIRotation serves with an X509Source from a Workload
// API, as mindD's main does, and checks that a rotated SVID is presented on the
// next connection without a restart.
func TestSPIFFE_WorkloadAPIRotation(t *testing.T) {
	ca := spiffetest.NewCA(t, "example.org")
	first := ca.SVID(t, "/mindd/test", time.Now().Add(time.Hour))
	api := spiffetest.StartWorkloadAPI(t, first, ca.Bundle())
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	src, err := workloadapi.NewX509Source(ctx, workloadapi.WithClientOptions(workloadapi.WithAddr(api.Addr)))
	require.NoError(t, err)
	defer func() { _ = src.Close() }()

	_, pub, err := auth.GeneratePASETOKeyPair()
	require.NoError(t, err)
	v, err := auth.NewPASETOVerifier(config.PASETOConfig{PublicKeyHex: pub})
	require.NoError(t, err)
	logSetup, _ := obs.NewLogger(config.LoggingConfig{Level: "error", Format: "json"})
	addr := freePort(t)
	srv, err := server.New(config.ServerConfig{GRPC: config.GRPCConfig{TCP: addr}, ShutdownTimeout: time.Second},
		server.Deps{Logger: logSetup.Logger, Verifier: v, KV: kv.NewRegistry(), SPIFFE: &server.SPIFFE{
			SVID: src, Bundle: src, TrustDomain: ca.TD, AllowedPeers: []string{"spiffe://example.org/client"},
		}})
	require.NoError(t, err)
	_, err = srv.Start()
	require.NoError(t, err)
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })

	client := ca.SVID(t, "/client", time.Now().Add(time.Hour))
	served := func() string {
		tc := tlsconfig.MTLSClientConfig(client, ca.Bundle(), tlsconfig.AuthorizeMemberOf(ca.TD))
		tc.NextProtos = []string{"h2"}
		conn, err := tls.Dial("tcp", addr, tc)
		require.NoError(t, err)
		defer func() { _ = conn.Close() }()
		return conn.ConnectionState().PeerCertificates[0].SerialNumber.String()
	}
	assert.Equal(t, first.Certificates[0].SerialNumber.String(), served())

	second := ca.SVID(t, "/mindd/test", time.Now().Add(2*time.Hour))
	api.Set(t, second, ca.Bundle())
	want := second.Certificates[0].SerialNumber.String()
	assert.Eventually(t, func() bool { return served() == want }, 5*time.Second, 20*time.Millisecond,
		"the rotated SVID is served")
}
