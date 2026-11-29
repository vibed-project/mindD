package client_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	kvv1 "github.com/vibed-project/mindD/gen/mindd/kv/v1"
	"github.com/vibed-project/mindD/internal/config"
	"github.com/vibed-project/mindD/internal/server"
	"github.com/vibed-project/mindD/pkg/client"
)

func TestDialRejectsAmbiguousTransport(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	tests := map[string]struct {
		ctx    context.Context
		target string
		opts   []client.Option
	}{
		"no transport":      {target: "localhost:1"},
		"tls and insecure":  {target: "localhost:1", opts: []client.Option{client.WithTLS(nil), client.WithInsecure()}},
		"uds and tls":       {opts: []client.Option{client.WithUDS("/s"), client.WithTLS(nil)}},
		"uds with a target": {target: "localhost:1", opts: []client.Option{client.WithUDS("/s")}},
		"uds without path":  {opts: []client.Option{client.WithUDS("")}},
		"no target":         {opts: []client.Option{client.WithInsecure()}},
		"cancelled context": {ctx: cancelled, target: "localhost:1", opts: []client.Option{client.WithInsecure()}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if tt.ctx == nil {
				tt.ctx = context.Background()
			}
			c, err := client.Dial(tt.ctx, tt.target, tt.opts...)
			assert.Error(t, err)
			assert.Nil(t, c)
		})
	}
}

// serve starts a real server on the listeners in cfg.
func serve(t *testing.T, cfg config.ServerConfig) (token string) {
	t.Helper()
	deps, mint := newDeps(t)
	cfg.ShutdownTimeout = time.Second
	srv, err := server.New(cfg, deps)
	require.NoError(t, err)
	_, err = srv.Start()
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})
	return mint("*")
}

func get(t *testing.T, target string, opts ...client.Option) error {
	t.Helper()
	c, err := client.Dial(context.Background(), target, opts...)
	require.NoError(t, err)
	defer func() { _ = c.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = c.KV().Get(ctx, &kvv1.GetRequest{Namespace: "ns", Key: "k"})
	return err
}

func TestDialUDS(t *testing.T) {
	// Socket paths are length-limited, so not t.TempDir. The '#' and '?' would
	// break a URL-style target.
	dir, err := os.MkdirTemp("", "md")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := filepath.Join(dir, "a#b?.sock")
	tok := serve(t, config.ServerConfig{GRPC: config.GRPCConfig{UDS: path}})
	assert.NoError(t, get(t, "", client.WithUDS(path), client.WithToken(tok)))
}

func TestDialTLS(t *testing.T) {
	certFile, keyFile, roots := selfSigned(t)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())
	tok := serve(t, config.ServerConfig{GRPC: config.GRPCConfig{
		TCP: addr, TLS: &config.TLSConfig{CertFile: certFile, KeyFile: keyFile},
	}})

	t.Run("trusted root", func(t *testing.T) {
		assert.NoError(t, get(t, addr, client.WithToken(tok),
			client.WithTLS(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13})))
	})
	t.Run("nil config uses system roots and rejects this one", func(t *testing.T) {
		err := get(t, addr, client.WithToken(tok), client.WithTLS(nil))
		assert.Equal(t, codes.Unavailable, status.Code(err))
		assert.ErrorContains(t, err, "certificate")
	})
	t.Run("plaintext is refused", func(t *testing.T) {
		assert.Error(t, get(t, addr, client.WithToken(tok), client.WithInsecure()))
	})
}

func selfSigned(t *testing.T) (certFile, keyFile string, roots *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "mindd-test"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)

	dir := t.TempDir()
	certFile, keyFile = filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	require.NoError(t, os.WriteFile(certFile, certPEM, 0o600))
	require.NoError(t, os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600))
	roots = x509.NewCertPool()
	require.True(t, roots.AppendCertsFromPEM(certPEM))
	return certFile, keyFile, roots
}
