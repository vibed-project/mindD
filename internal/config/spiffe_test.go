package config

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSPIFFEConfig(t *testing.T) {
	load := func(server string) (*Config, error) {
		return Load(writeTemp(t, fmt.Sprintf(`
server: %s
auth: { verifier: paseto, paseto: { public_key_hex: "deadbeef" } }
backends: [{ name: mem, driver: memory }]
namespaces: [{ block: kv, name: scratchpad, backend: mem }]
`, server)))
	}

	cfg, err := load(`{ grpc: { tcp: "127.0.0.1:7777" } }`)
	require.NoError(t, err)
	assert.Nil(t, cfg.Server.SPIFFE, "off unless configured")

	cfg, err = load(`{ grpc: { tcp: ":7777" }, spiffe: { trust_domain: example.org, socket: "unix:///run/spire/api.sock",
	  allowed_peers: ["spiffe://example.org/hived/*/keeper"], admins: ["spiffe://example.org/ops/admin"] } }`)
	require.NoError(t, err)
	require.NotNil(t, cfg.Server.SPIFFE)
	assert.Equal(t, "unix:///run/spire/api.sock", cfg.Server.SPIFFE.Socket)

	for _, tc := range []struct{ name, spiffe, want string }{
		{"no trust domain", `{ allowed_peers: ["spiffe://example.org/a"] }`, "trust_domain"},
		{"a bad trust domain", `{ trust_domain: "Not Valid", allowed_peers: ["spiffe://example.org/a"] }`, "trust_domain"},
		{"no peers", `{ trust_domain: example.org }`, "allowed_peers required"},
		{"a peer in another trust domain", `{ trust_domain: example.org, allowed_peers: ["spiffe://evil.example/a"] }`, "not a SPIFFE ID in trust domain"},
		{"a bad pattern", `{ trust_domain: example.org, allowed_peers: ["spiffe://example.org/[a"] }`, "syntax error"},
		{"an admin in another trust domain", `{ trust_domain: example.org, allowed_peers: ["spiffe://example.org/a"], admins: ["spiffe://evil.example/x"] }`, "admins"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := load(`{ grpc: { tcp: ":7777" }, spiffe: ` + tc.spiffe + ` }`)
			require.ErrorContains(t, err, tc.want)
		})
	}

	_, err = load(`{ grpc: { tcp: ":7777", tls: { cert_file: /c, key_file: /k } },
	  spiffe: { trust_domain: example.org, allowed_peers: ["spiffe://example.org/a"] } }`)
	require.ErrorContains(t, err, "server.grpc.tls is set too")
	_, err = load(`{ grpc: { tcp: ":7777" }, http: { addr: ":8080", tls: { cert_file: /c, key_file: /k } },
	  spiffe: { trust_domain: example.org, allowed_peers: ["spiffe://example.org/a"] } }`)
	require.ErrorContains(t, err, "server.http.tls is set too")
}

func TestSPIFFETokenOnlyConfig(t *testing.T) {
	load := func(tokenOnly string) (*Config, error) {
		return Load(writeTemp(t, fmt.Sprintf(`
server:
  grpc: { tcp: "0.0.0.0:7777" }
  http: { addr: "0.0.0.0:8080" }
  spiffe: { trust_domain: example.org, allowed_peers: ["spiffe://example.org/hived/*/keeper"]%s }
auth: { verifier: paseto, paseto: { public_key_hex: "deadbeef" } }
backends: [{ name: mem, driver: memory }]
namespaces: [{ block: kv, name: scratchpad, backend: mem }]
`, tokenOnly)))
	}

	cfg, err := load("")
	require.NoError(t, err)
	assert.Nil(t, cfg.Server.SPIFFE.TokenOnly, "off unless configured")

	cfg, err = load(`, token_only: { grpc_tcp: "0.0.0.0:7778", http_addr: "0.0.0.0:8081" }`)
	require.NoError(t, err)
	require.NotNil(t, cfg.Server.SPIFFE.TokenOnly)
	assert.Equal(t, "0.0.0.0:7778", cfg.Server.SPIFFE.TokenOnly.GRPCTCP)
	assert.Equal(t, "0.0.0.0:8081", cfg.Server.SPIFFE.TokenOnly.HTTPAddr)

	cfg, err = load(`, token_only: { grpc_tcp: "0.0.0.0:7778", tls: { cert_file: /c, key_file: /k } }`)
	require.NoError(t, err)
	assert.Equal(t, "/c", cfg.Server.SPIFFE.TokenOnly.TLS.CertFile)

	for _, tc := range []struct{ name, tokenOnly, want string }{
		{"no address", `, token_only: { tls: { cert_file: /c, key_file: /k } }`, "grpc_tcp or http_addr required"},
		{"the mTLS gRPC port", `, token_only: { grpc_tcp: "0.0.0.0:7777" }`, "same address as server.grpc.tcp"},
		{"the mTLS gateway port", `, token_only: { http_addr: "0.0.0.0:8080" }`, "same address as server.http.addr"},
		{"one port for both", `, token_only: { grpc_tcp: ":7778", http_addr: ":7778" }`, "same address as grpc_tcp"},
		{"a client CA", `, token_only: { grpc_tcp: ":7778", tls: { cert_file: /c, key_file: /k, client_ca_file: /ca } }`, "no client certificate"},
		{"a required client certificate", `, token_only: { grpc_tcp: ":7778", tls: { cert_file: /c, key_file: /k, require_client_cert: true } }`, "no client certificate"},
		{"a cert without a key", `, token_only: { grpc_tcp: ":7778", tls: { cert_file: /c } }`, "together"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := load(tc.tokenOnly)
			require.ErrorContains(t, err, "server.spiffe: token_only")
			require.ErrorContains(t, err, tc.want)
		})
	}
}
