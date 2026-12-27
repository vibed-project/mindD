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
