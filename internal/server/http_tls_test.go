package server_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/vibed-project/mindD/internal/auth"
	"github.com/vibed-project/mindD/internal/config"
	"github.com/vibed-project/mindD/internal/kv"
	memdrv "github.com/vibed-project/mindD/internal/kv/drivers/memory"
	"github.com/vibed-project/mindD/internal/obs"
	"github.com/vibed-project/mindD/internal/server"
)

// TestHTTPGatewayTLS serves the gateway over mTLS in front of a gRPC listener
// that itself requires client certificates, as mindD's main does: the gateway
// reaches gRPC in process, so it needs no certificate of its own.
func TestHTTPGatewayTLS(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath, caPEM := genSelfSignedECDSACert(t, dir, "localhost")
	caPath := filepath.Join(dir, "ca.pem")
	require.NoError(t, os.WriteFile(caPath, caPEM, 0o600))
	mtls := &config.TLSConfig{CertFile: certPath, KeyFile: keyPath, ClientCAFile: caPath, RequireClientCert: true}

	sec, pub, err := auth.GeneratePASETOKeyPair()
	require.NoError(t, err)
	v, err := auth.NewPASETOVerifier(config.PASETOConfig{PublicKeyHex: pub})
	require.NoError(t, err)
	logSetup, _ := obs.NewLogger(config.LoggingConfig{Level: "warn", Format: "json"})
	reg := kv.NewRegistry()
	require.NoError(t, reg.Bind("scratchpad", memdrv.New(memdrv.Options{SweeperInterval: -1})))
	srv, err := server.New(config.ServerConfig{
		GRPC: config.GRPCConfig{TCP: freePort(t), TLS: mtls}, ShutdownTimeout: 2 * time.Second,
	}, server.Deps{Logger: logSetup.Logger, Verifier: v, KV: reg})
	require.NoError(t, err)
	_, err = srv.Start()
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	mux, err := server.NewHTTPGateway(ctx, "passthrough:///in-process", grpc.WithContextDialer(srv.InProcess()))
	require.NoError(t, err)
	tlsCfg, err := server.HTTPTLS(mtls, logSetup.Logger)
	require.NoError(t, err)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	hs := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, TLSConfig: tlsCfg}
	go func() { _ = hs.ServeTLS(lis, "", "") }()
	t.Cleanup(func() {
		cancel()
		_ = hs.Close()
		sctx, c := context.WithTimeout(context.Background(), 2*time.Second)
		defer c()
		_ = srv.Shutdown(sctx)
		_ = reg.Close()
	})
	base := "https://" + lis.Addr().String()

	tok, err := auth.IssuePASETO(sec, auth.Scope{
		Tenant: "acme", NamespacePattern: []string{"kv/scratchpad"}, AllowedOps: []string{"*"},
	}, time.Minute, "")
	require.NoError(t, err)
	pool := x509.NewCertPool()
	require.True(t, pool.AppendCertsFromPEM(caPEM))
	clientCert, err := tls.LoadX509KeyPair(certPath, keyPath)
	require.NoError(t, err)

	client := func(certs ...tls.Certificate) *http.Client {
		return &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{
			TLSClientConfig:   &tls.Config{RootCAs: pool, ServerName: "localhost", Certificates: certs, MinVersion: tls.VersionTLS12},
			ForceAttemptHTTP2: true,
		}}
	}
	post := func(c *http.Client, method, body string) (*http.Response, error) {
		req, err := http.NewRequest(http.MethodPost, base+"/mindd.kv.v1.KV/"+method, strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("x-mindd-capability", "Bearer "+tok)
		req.Header.Set("Content-Type", "application/json")
		return c.Do(req)
	}

	withCert := client(clientCert)
	resp, err := post(withCert, "Put", `{"namespace":"scratchpad","key":"k","value":"dg=="}`)
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "HTTP/2.0", resp.Proto, "h2 is offered over TLS")
	resp, err = post(withCert, "Get", `{"namespace":"scratchpad","key":"k"}`)
	require.NoError(t, err)
	b, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode, string(b))
	assert.Contains(t, string(b), `"value":"dg=="`)

	_, err = post(client(), "Get", `{"namespace":"scratchpad","key":"k"}`)
	require.Error(t, err, "a client without a certificate is refused in the handshake")

	plain := &http.Client{Timeout: 5 * time.Second}
	resp, err = plain.Post("http://"+lis.Addr().String()+"/mindd.kv.v1.KV/Get", "application/json", strings.NewReader("{}"))
	if err == nil {
		_ = resp.Body.Close()
		assert.Equal(t, http.StatusBadRequest, resp.StatusCode, "plain HTTP to the TLS listener is refused")
	}
}
