package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoad_Issuers(t *testing.T) {
	load := func(issuers string) (*Config, error) {
		return Load(writeTemp(t, "auth:\n  paseto: { public_key_hex: dead }\n  issuers:\n"+issuers))
	}
	cfg, err := load(`
    - { name: hived-keeper, paseto: { public_key_hexes: [beef] }, tenants: ["colony-*"], max_ttl: 1h }
    - { name: "https://idp.example", jwt: { alg: RS256, public_pem: /k.pem }, tenants: ["*"], max_ttl: 30m }
`)
	require.NoError(t, err)
	require.Len(t, cfg.Auth.Issuers, 2)
	keeper := cfg.Auth.Issuers[0]
	assert.Equal(t, []string{"beef"}, keeper.PASETO.AllKeys())
	assert.Nil(t, keeper.JWT)
	assert.Equal(t, []string{"colony-*"}, keeper.Tenants)
	assert.Equal(t, time.Hour, keeper.MaxTTL)
	assert.Nil(t, cfg.Auth.Issuers[1].PASETO)

	for want, issuers := range map[string]string{
		"name required":             `    - { paseto: { public_key_hex: beef }, tenants: ["*"], max_ttl: 1h }`,
		"reserved":                  `    - { name: mindd, paseto: { public_key_hex: beef }, tenants: ["*"], max_ttl: 1h }`,
		"exactly one of":            `    - { name: x, tenants: ["*"], max_ttl: 1h }`,
		"exactly one of paseto and": `    - { name: x, paseto: { public_key_hex: beef }, jwt: { alg: RS256 }, tenants: ["*"], max_ttl: 1h }`,
		"public_key_hexes required": `    - { name: x, paseto: { private_key_hex: beef }, tenants: ["*"], max_ttl: 1h }`,
		"jwt.alg required":          `    - { name: x, jwt: { public_pem: /k.pem }, tenants: ["*"], max_ttl: 1h }`,
		"tenants required":          `    - { name: x, paseto: { public_key_hex: beef }, max_ttl: 1h }`,
		"max_ttl required":          `    - { name: x, paseto: { public_key_hex: beef }, tenants: ["*"], max_tll: 1h }`,
		`"a*b" must be a name`:      `    - { name: x, paseto: { public_key_hex: beef }, tenants: ["a*b"], max_ttl: 1h }`,
		"duplicate name": `    - { name: x, paseto: { public_key_hex: beef }, tenants: ["*"], max_ttl: 1h }
    - { name: x, paseto: { public_key_hex: cafe }, tenants: ["*"], max_ttl: 1h }`,
	} {
		_, err := load(issuers)
		assert.ErrorContains(t, err, want)
	}
}
