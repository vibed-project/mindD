package server

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/config"
)

// writePair writes a fresh self-signed certificate named cn and its key.
func writePair(t *testing.T, certPath, keyPath, cn string) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: cn},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), DNSNames: []string{cn},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &priv.PublicKey, priv)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(priv)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600))
}

func servedCN(t *testing.T, c *certFiles) string {
	t.Helper()
	cert, _ := c.current()
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	require.NoError(t, err)
	return leaf.Subject.CommonName
}

func TestCertFilesReload(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath := filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	writePair(t, certPath, keyPath, "first")

	clock := time.Now()
	c, err := newCertFiles(&config.TLSConfig{CertFile: certPath, KeyFile: keyPath}, nil)
	require.NoError(t, err)
	c.now = func() time.Time { return clock }
	assert.Equal(t, "first", servedCN(t, c))

	writePair(t, certPath, keyPath, "second")
	assert.Equal(t, "first", servedCN(t, c), "not looked at again within a second")
	clock = clock.Add(recheck)
	assert.Equal(t, "second", servedCN(t, c), "a rotated pair is served")

	// A certificate written before its key does not load: the last good pair
	// stays.
	require.NoError(t, os.WriteFile(certPath, []byte("not a certificate"), 0o600))
	clock = clock.Add(recheck)
	assert.Equal(t, "second", servedCN(t, c))

	writePair(t, certPath, keyPath, "third")
	clock = clock.Add(recheck)
	assert.Equal(t, "third", servedCN(t, c), "tried again once the files load")
}

func TestCertFilesErrors(t *testing.T) {
	_, err := newCertFiles(&config.TLSConfig{CertFile: "x"}, nil)
	require.ErrorContains(t, err, "cert_file and key_file required")
	_, err = newCertFiles(&config.TLSConfig{CertFile: "/nope.crt", KeyFile: "/nope.key"}, nil)
	require.Error(t, err)

	dir := t.TempDir()
	certPath, keyPath, ca := filepath.Join(dir, "c"), filepath.Join(dir, "k"), filepath.Join(dir, "ca")
	writePair(t, certPath, keyPath, "x")
	require.NoError(t, os.WriteFile(ca, []byte("junk"), 0o600))
	_, err = newCertFiles(&config.TLSConfig{CertFile: certPath, KeyFile: keyPath, ClientCAFile: ca}, nil)
	require.ErrorContains(t, err, "no PEM blocks")
}
