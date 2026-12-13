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

// Both token formats carry key_prefixes in both forms, and leave it out when
// a scope has none.
func TestKeyPrefixes_RoundTrip(t *testing.T) {
	sec, pub, err := GeneratePASETOKeyPair()
	require.NoError(t, err)
	pv, err := NewPASETOVerifier(config.PASETOConfig{PublicKeyHex: pub})
	require.NoError(t, err)
	jv := newHS256Verifier(t)

	for _, kp := range []KeyPrefixes{nil, {"*": {"run/42/"}}, {"kv/run-state": {"run/42/"}, "episodic/*": {"s/"}}} {
		scope := Scope{Tenant: "acme", NamespacePattern: []string{"*"}, AllowedOps: []string{"*"}, KeyPrefixes: kp}

		tok, err := IssuePASETO(sec, scope, time.Minute, "")
		require.NoError(t, err)
		c, err := pv.Verify(context.Background(), tok)
		require.NoError(t, err)
		assert.Equal(t, kp, c.Scope.KeyPrefixes, "paseto %v", kp)

		tok, err = IssueJWT([]byte(testHMACSecret), scope, time.Minute, "")
		require.NoError(t, err)
		c, err = jv.Verify(context.Background(), tok)
		require.NoError(t, err)
		assert.Equal(t, kp, c.Scope.KeyPrefixes, "jwt %v", kp)
	}

	_, err = IssuePASETO(sec, Scope{Tenant: "acme", KeyPrefixes: KeyPrefixes{"*": {}}}, time.Minute, "")
	assert.ErrorContains(t, err, "no prefixes", "an empty list is refused at issue time")
	_, err = IssueJWT([]byte(testHMACSecret), Scope{Tenant: "acme", KeyPrefixes: KeyPrefixes{}}, time.Minute, "")
	assert.ErrorContains(t, err, "empty")
}

// A claim that is present but malformed fails verification: it is never read
// as "no confinement".
func TestKeyPrefixes_MalformedClaimRejected(t *testing.T) {
	sec, pub, err := GeneratePASETOKeyPair()
	require.NoError(t, err)
	pv, err := NewPASETOVerifier(config.PASETOConfig{PublicKeyHex: pub})
	require.NoError(t, err)
	key, err := paseto.NewV4AsymmetricSecretKeyFromHex(sec)
	require.NoError(t, err)
	jv := newHS256Verifier(t)
	now := time.Now()

	for name, claim := range map[string]any{
		"null":         nil,
		"empty list":   []string{},
		"empty object": map[string][]string{},
		"empty prefix": []string{""},
		"string":       "run/42/",
		"bad pattern":  map[string][]string{"scratchpad": {"run/"}},
	} {
		t.Run(name, func(t *testing.T) {
			tok := paseto.NewToken()
			tok.SetIssuer(tokenIssuer)
			tok.SetIssuedAt(now)
			tok.SetNotBefore(now)
			tok.SetExpiration(now.Add(time.Minute))
			require.NoError(t, tok.Set("tenant", "acme"))
			require.NoError(t, tok.Set("namespaces", []string{"*"}))
			require.NoError(t, tok.Set("ops", []string{"*"}))
			require.NoError(t, tok.Set("key_prefixes", claim))
			_, err := pv.Verify(context.Background(), tok.V4Sign(key, nil))
			assert.Error(t, err, "paseto")

			_, err = jv.Verify(context.Background(), signHS256(t, []byte(testHMACSecret), hdrHS256, mustJSON(t, with(claims(now), "key_prefixes", claim))))
			assert.Error(t, err, "jwt")
		})
	}
}
