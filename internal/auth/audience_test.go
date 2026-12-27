package auth

import (
	"context"
	"testing"
	"time"

	"aidanwoods.dev/go-paseto"
	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/config"
)

var audScope = Scope{Tenant: "c1", NamespacePattern: []string{"kv/x"}, AllowedOps: []string{"kv.get"}}

// keeperToken signs a token the way hiveD's Keeper does: built-in issuer
// "mindd", a kid footer, and aud set to anything (nil: no aud claim).
func keeperToken(t *testing.T, sec string, aud any) string {
	t.Helper()
	sk, err := paseto.NewV4AsymmetricSecretKeyFromHex(sec)
	require.NoError(t, err)
	tok := paseto.NewToken()
	now := time.Now()
	tok.SetIssuer("mindd")
	tok.SetIssuedAt(now)
	tok.SetNotBefore(now)
	tok.SetExpiration(now.Add(time.Minute))
	require.NoError(t, tok.Set("tenant", "c1"))
	require.NoError(t, tok.Set("namespaces", []string{"kv/x"}))
	require.NoError(t, tok.Set("ops", []string{"kv.get"}))
	require.NoError(t, tok.Set("key_prefixes", map[string][]string{"kv/x": {"run/1/"}}))
	if aud != nil {
		require.NoError(t, tok.Set("aud", aud))
	}
	tok.SetFooter([]byte(`{"kid":"k1"}`))
	return tok.V4Sign(sk, nil)
}

func TestAudience_PASETO(t *testing.T) {
	sec, pub := mustKeyPair(t)
	verify := func(audience, token string) error {
		v, err := NewVerifier(config.AuthConfig{Verifier: "paseto", Audience: audience, PASETO: config.PASETOConfig{PublicKeyHex: pub}})
		require.NoError(t, err)
		_, err = v.Verify(context.Background(), token)
		return err
	}

	// Unset: aud is not looked at, as before.
	require.NoError(t, verify("", keeperToken(t, sec, nil)))
	require.NoError(t, verify("", keeperToken(t, sec, "steward")))

	require.NoError(t, verify("mindd", keeperToken(t, sec, "mindd")))
	require.NoError(t, verify("mindd", keeperToken(t, sec, []string{"steward", "mindd"})), "a list naming it")
	for name, aud := range map[string]any{
		"another service": "steward",
		"a tool":          "tool:c1/search",
		"a list without":  []string{"steward", "routed"},
		"not a string":    42,
	} {
		err := verify("mindd", keeperToken(t, sec, aud))
		require.Error(t, err, name)
		assert.Contains(t, err.Error(), `not for audience "mindd"`, name)
	}
	assert.ErrorContains(t, verify("mindd", keeperToken(t, sec, nil)), "not for audience", "aud required once set")

	// mindctl's path mints it.
	tok, err := IssuePASETO(sec, audScope, time.Minute, "", WithAudience("mindd"))
	require.NoError(t, err)
	require.NoError(t, verify("mindd", tok))
	tok, err = IssuePASETO(sec, audScope, time.Minute, "")
	require.NoError(t, err)
	assert.Error(t, verify("mindd", tok))
}

func TestAudience_JWT(t *testing.T) {
	t.Setenv("AUD_TEST_SECRET", testHMACSecret)
	verify := func(audience, token string) error {
		v, err := NewVerifier(config.AuthConfig{Verifier: "jwt", Audience: audience, JWT: config.JWTConfig{Alg: "HS256", SecretEnv: "AUD_TEST_SECRET"}})
		require.NoError(t, err)
		_, err = v.Verify(context.Background(), token)
		return err
	}
	mint := func(aud ...string) string {
		var opts []IssueOption
		for _, a := range aud {
			opts = append(opts, WithAudience(a))
		}
		tok, err := IssueJWT([]byte(testHMACSecret), audScope, time.Minute, "", opts...)
		require.NoError(t, err)
		return tok
	}
	require.NoError(t, verify("", mint()))
	require.NoError(t, verify("", mint("steward")))
	require.NoError(t, verify("mindd", mint("mindd")))
	assert.Error(t, verify("mindd", mint("steward")))
	assert.Error(t, verify("mindd", mint()))

	// A list naming it, from another issuer's library.
	claims := jwt.MapClaims{
		"iss": "mindd", "aud": []string{"steward", "mindd"}, "exp": time.Now().Add(time.Minute).Unix(),
		"tenant": "c1", "namespaces": []string{"kv/x"}, "ops": []string{"kv.get"},
	}
	list, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(testHMACSecret))
	require.NoError(t, err)
	require.NoError(t, verify("mindd", list))
}

func TestAudience_PerIssuer(t *testing.T) {
	_, builtinPub := mustKeyPair(t)
	keeperSec, keeperPub := mustKeyPair(t)
	v, err := NewVerifier(config.AuthConfig{
		Verifier: "paseto", PASETO: config.PASETOConfig{PublicKeyHex: builtinPub},
		Issuers: []config.IssuerConfig{{
			Name: "hived-keeper", PASETO: &config.PASETOConfig{PublicKeyHex: keeperPub},
			Tenants: []string{"*"}, MaxTTL: time.Hour, Audience: "mindd",
		}},
	})
	require.NoError(t, err)
	mint := func(opts ...IssueOption) string {
		tok, err := IssuePASETO(keeperSec, audScope, time.Minute, "", append(opts, WithIssuer("hived-keeper"))...)
		require.NoError(t, err)
		return tok
	}
	_, err = v.Verify(context.Background(), mint(WithAudience("mindd")))
	require.NoError(t, err)
	_, err = v.Verify(context.Background(), mint(WithAudience("steward")))
	assert.ErrorContains(t, err, "not for audience")
	_, err = v.Verify(context.Background(), mint())
	assert.ErrorContains(t, err, "not for audience")
}

func TestAudienceOK(t *testing.T) {
	assert.True(t, audienceOK("mindd", "mindd"))
	assert.True(t, audienceOK([]any{"x", "mindd"}, "mindd"))
	assert.False(t, audienceOK("MINDD", "mindd"), "exact match")
	assert.False(t, audienceOK([]any{1, "x"}, "mindd"))
	assert.False(t, audienceOK(nil, "mindd"))
}
