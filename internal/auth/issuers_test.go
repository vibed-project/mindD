package auth

import (
	"context"
	"testing"
	"time"

	"aidanwoods.dev/go-paseto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/config"
)

// A configured issuer's token is accepted for that issuer's name, tenants and
// lifetime, and for nothing else.
func TestIssuers(t *testing.T) {
	ctx := context.Background()
	builtinSec, builtinPub := mustKeyPair(t)
	keeperSec, keeperPub := mustKeyPair(t)
	otherSec, otherPub := mustKeyPair(t)
	rogueSec, _ := mustKeyPair(t)
	rsa := testKeys(t)[0]

	v, err := NewVerifier(config.AuthConfig{
		Verifier: "paseto", StrictOps: true, PASETO: config.PASETOConfig{PublicKeyHex: builtinPub},
		Issuers: []config.IssuerConfig{
			{Name: "keeper", PASETO: &config.PASETOConfig{PublicKeyHex: keeperPub}, Tenants: []string{"colony-*", "lab"}, MaxTTL: time.Hour},
			{Name: "other", PASETO: &config.PASETOConfig{PublicKeyHex: otherPub}, Tenants: []string{"*"}, MaxTTL: 24 * time.Hour},
			{Name: "idp", JWT: &config.JWTConfig{Alg: "RS256", PublicPEM: rsa.pubPEM}, Tenants: []string{"corp"}, MaxTTL: time.Hour},
		},
	})
	require.NoError(t, err)

	for _, tc := range []struct {
		name, key, issuer, tenant, op string
		ttl                           time.Duration
		wantErr                       string
	}{
		{"built-in", builtinSec, "", "acme", "kv.get", 1000 * time.Hour, ""},
		{"prefix tenant", keeperSec, "keeper", "colony-7", "kv.get", time.Hour, ""},
		{"exact tenant", keeperSec, "keeper", "lab", "kv.get", time.Hour, ""},
		{"another issuer's limits are its own", otherSec, "other", "acme", "kv.get", 24 * time.Hour, ""},
		{"tenant outside the list", keeperSec, "keeper", "acme", "kv.get", time.Hour, `may not assert tenant "acme"`},
		{"exact tenant is no prefix", keeperSec, "keeper", "lab-2", "kv.get", time.Hour, "may not assert tenant"},
		{"over max_ttl", keeperSec, "keeper", "colony-7", "kv.get", time.Hour + time.Second, "over its max_ttl"},
		{"expired", keeperSec, "keeper", "colony-7", "kv.get", -time.Minute, "expired"},
		{"claims the built-in name", keeperSec, "", "colony-7", "kv.get", time.Hour, "no trusted issuer"},
		{"claims another issuer's name", keeperSec, "other", "colony-7", "kv.get", time.Hour, "no trusted issuer"},
		{"built-in key under an issuer's name", builtinSec, "keeper", "colony-7", "kv.get", time.Hour, "no trusted issuer"},
		{"unknown issuer", keeperSec, "nobody", "colony-7", "kv.get", time.Hour, "no trusted issuer"},
		{"unknown key", rogueSec, "keeper", "colony-7", "kv.get", time.Hour, "no trusted issuer"},
		{"strict_ops holds for issuers", keeperSec, "keeper", "colony-7", "get", time.Hour, "strict_ops"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tok, err := IssuePASETO(tc.key, Scope{Tenant: tc.tenant, NamespacePattern: []string{"kv/*"}, AllowedOps: []string{tc.op}}, tc.ttl, "", WithIssuer(tc.issuer))
			require.NoError(t, err)
			c, err := v.Verify(ctx, tok)
			if tc.wantErr != "" {
				assert.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			want := tc.issuer
			if want == "" {
				want = "mindd"
			}
			assert.Equal(t, want, c.Issuer)
			assert.Equal(t, tc.tenant, c.Scope.Tenant)
		})
	}

	// The second issuer uses the other token format.
	now := time.Now()
	jwtFor := func(iss, tenant string, iat any) string {
		claims := map[string]any{"iss": iss, "tenant": tenant, "namespaces": []string{"*"}, "ops": []string{"*"}, "exp": now.Add(time.Hour).Unix()}
		if iat != nil {
			claims["iat"] = iat
		}
		return signRS256(t, rsa.priv, hdrRS256, mustJSON(t, claims))
	}
	c, err := v.Verify(ctx, jwtFor("idp", "corp", now.Unix()))
	require.NoError(t, err)
	assert.Equal(t, "idp", c.Issuer)
	_, err = v.Verify(ctx, jwtFor("idp", "colony-7", now.Unix()))
	assert.ErrorContains(t, err, "may not assert tenant")
	_, err = v.Verify(ctx, jwtFor("mindd", "corp", now.Unix()))
	assert.ErrorContains(t, err, "no trusted issuer")
	_, err = v.Verify(ctx, jwtFor("idp", "corp", nil))
	assert.ErrorContains(t, err, "iat", "a lifetime that cannot be computed is refused")
}

// An iat in the future must not make a long lifetime look short.
func TestIssuers_FutureIssuedAt(t *testing.T) {
	_, builtinPub := mustKeyPair(t)
	sec, pub := mustKeyPair(t)
	v, err := NewVerifier(config.AuthConfig{
		Verifier: "paseto", PASETO: config.PASETOConfig{PublicKeyHex: builtinPub},
		Issuers: []config.IssuerConfig{{Name: "keeper", PASETO: &config.PASETOConfig{PublicKeyHex: pub}, Tenants: []string{"*"}, MaxTTL: time.Hour}},
	})
	require.NoError(t, err)
	key, err := paseto.NewV4AsymmetricSecretKeyFromHex(sec)
	require.NoError(t, err)
	verify := func(ahead time.Duration) error {
		tok := paseto.NewToken()
		tok.SetIssuer("keeper")
		tok.SetIssuedAt(time.Now().Add(ahead))
		tok.SetExpiration(time.Now().Add(ahead + time.Hour))
		for k, val := range map[string]any{"tenant": "acme", "namespaces": []string{"*"}, "ops": []string{"*"}} {
			require.NoError(t, tok.Set(k, val))
		}
		_, err := v.Verify(context.Background(), tok.V4Sign(key, nil))
		return err
	}
	assert.ErrorContains(t, verify(10000*time.Hour), "over its max_ttl")
	assert.NoError(t, verify(30*time.Second), "a little clock skew is fine")
}

func TestIssuers_SharedKeyRefused(t *testing.T) {
	_, a := mustKeyPair(t)
	_, b := mustKeyPair(t)
	issuer := func(name string, keys ...string) config.IssuerConfig {
		return config.IssuerConfig{Name: name, PASETO: &config.PASETOConfig{PublicKeyHexes: keys}, Tenants: []string{"*"}, MaxTTL: time.Hour}
	}
	build := func(issuers ...config.IssuerConfig) error {
		_, err := NewVerifier(config.AuthConfig{Verifier: "paseto", PASETO: config.PASETOConfig{PublicKeyHex: a}, Issuers: issuers})
		return err
	}
	assert.ErrorContains(t, build(issuer("x", a)), "share a key")
	assert.ErrorContains(t, build(issuer("x", b), issuer("y", b)), "share a key")
	assert.NoError(t, build(issuer("x", b)))

	t.Setenv("ISSUER_TEST_SECRET", testHMACSecret)
	_, err := NewVerifier(config.AuthConfig{
		Verifier: "jwt", JWT: config.JWTConfig{Alg: "HS256", SecretEnv: "ISSUER_TEST_SECRET"},
		Issuers: []config.IssuerConfig{{Name: "x", JWT: &config.JWTConfig{Alg: "HS256", SecretEnv: "ISSUER_TEST_SECRET"}, Tenants: []string{"*"}, MaxTTL: time.Hour}},
	})
	assert.ErrorContains(t, err, "share a key")
}

func mustKeyPair(t *testing.T) (sec, pub string) {
	t.Helper()
	sec, pub, err := GeneratePASETOKeyPair()
	require.NoError(t, err)
	return sec, pub
}
