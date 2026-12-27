package config

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHTTPTLSConfig(t *testing.T) {
	base := `
server: { grpc: { tcp: "127.0.0.1:7777" }, http: %s }
auth: { verifier: paseto, paseto: { public_key_hex: "deadbeef" } }
backends: [{ name: mem, driver: memory }]
namespaces: [{ block: kv, name: scratchpad, backend: mem }]
`
	load := func(http string) (*Config, error) {
		return Load(writeTemp(t, fmt.Sprintf(base, http)))
	}

	cfg, err := load(`{ addr: ":8080" }`)
	require.NoError(t, err)
	assert.Nil(t, cfg.Server.HTTP.TLS, "no tls block: plaintext, as before")

	cfg, err = load(`{ addr: ":8080", tls: { cert_file: /c, key_file: /k, client_ca_file: /ca, require_client_cert: true } }`)
	require.NoError(t, err)
	require.NotNil(t, cfg.Server.HTTP.TLS)
	assert.Equal(t, "/ca", cfg.Server.HTTP.TLS.ClientCAFile)
	assert.True(t, cfg.Server.HTTP.TLS.RequireClientCert)

	_, err = load(`{ tls: { cert_file: /c, key_file: /k } }`)
	require.ErrorContains(t, err, "server.http.addr is empty")
	_, err = load(`{ addr: ":8080", tls: { cert_file: /c } }`)
	require.ErrorContains(t, err, "cert_file and key_file required")
}
