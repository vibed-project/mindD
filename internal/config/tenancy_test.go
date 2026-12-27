package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSharedTenancy(t *testing.T) {
	iss := func(name string, tenants ...string) IssuerConfig {
		return IssuerConfig{Name: name, Tenants: tenants}
	}
	for _, tc := range []struct {
		name    string
		issuers []IssuerConfig
		want    string
	}{
		{"built-in issuer only", nil, ""},
		{"one issuer, one tenant", []IssuerConfig{iss("hived-keeper", "acme")}, ""},
		{"two issuers, the same tenant", []IssuerConfig{iss("a", "acme"), iss("b", "acme")}, ""},
		{"any tenant", []IssuerConfig{iss("hived-keeper", "*")}, `auth.issuers "hived-keeper" may assert any tenant matching "*"`},
		{"a tenant prefix", []IssuerConfig{iss("hived-keeper", "acme-*")}, `matching "acme-*"`},
		{"two tenants in one issuer", []IssuerConfig{iss("a", "acme", "globex")}, "auth.issuers name 2 tenants (acme, globex)"},
		{"two issuers, two tenants", []IssuerConfig{iss("a", "globex"), iss("b", "acme")}, "auth.issuers name 2 tenants (acme, globex)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &Config{Auth: AuthConfig{Issuers: tc.issuers}}
			got := c.SharedTenancy()
			if tc.want == "" {
				assert.Empty(t, got)
			} else {
				assert.Contains(t, got, tc.want)
			}
		})
	}
}

func TestCheckTenancy(t *testing.T) {
	shared := AuthConfig{Issuers: []IssuerConfig{{Name: "hived-keeper", Tenants: []string{"*"}}}}

	// The default: no warning, no error, as before.
	w, err := (&Config{}).CheckTenancy()
	require.NoError(t, err)
	assert.Empty(t, w)

	w, err = (&Config{Auth: shared}).CheckTenancy()
	require.NoError(t, err, "without the flag a shared config only warns")
	assert.NotEmpty(t, w)

	_, err = (&Config{Auth: shared, TenantIsolationRequired: true}).CheckTenancy()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "tenant_isolation: true")

	w, err = (&Config{Auth: shared, TenantIsolation: true, TenantIsolationRequired: true}).CheckTenancy()
	require.NoError(t, err)
	assert.Empty(t, w)

	w, err = (&Config{TenantIsolationRequired: true}).CheckTenancy()
	require.NoError(t, err, "nothing in the config says it is shared")
	assert.Empty(t, w)
}

func TestTenantIsolationRequiredLoads(t *testing.T) {
	cfg, err := Load(writeTemp(t, `
auth: { verifier: paseto, paseto: { public_key_hex: "deadbeef" } }
backends: [{ name: mem, driver: memory }]
namespaces: [{ block: kv, name: scratchpad, backend: mem }]
tenant_isolation_required: true
`))
	require.NoError(t, err)
	assert.True(t, cfg.TenantIsolationRequired)
}
