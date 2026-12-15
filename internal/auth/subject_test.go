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

// The subject is its own claim in both token formats, and the agent when the
// token names none.
func TestSubject(t *testing.T) {
	sec, pub, err := GeneratePASETOKeyPair()
	require.NoError(t, err)
	pv, err := NewPASETOVerifier(config.PASETOConfig{PublicKeyHex: pub})
	require.NoError(t, err)
	jv := newHS256Verifier(t)

	for _, tc := range []struct {
		name, agent, want string
		opts              []IssueOption
	}{
		{"own subject", "support-bot", "user:alice", []IssueOption{WithSubject("user:alice")}},
		{"defaults to the agent", "support-bot", "support-bot", nil},
		{"empty means the agent", "support-bot", "support-bot", []IssueOption{WithSubject("")}},
		{"no agent", "", "user:alice", []IssueOption{WithSubject("user:alice")}},
		{"neither", "", "", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scope := Scope{Tenant: "acme", Agent: tc.agent, NamespacePattern: []string{"kv/*"}, AllowedOps: []string{"*"}}
			tok, err := IssuePASETO(sec, scope, time.Minute, "", tc.opts...)
			require.NoError(t, err)
			c, err := pv.Verify(context.Background(), tok)
			require.NoError(t, err)
			assert.Equal(t, tc.want, c.Subject, "paseto")
			assert.Equal(t, tc.agent, c.Scope.Agent, "paseto")

			tok, err = IssueJWT([]byte(testHMACSecret), scope, time.Minute, "", tc.opts...)
			require.NoError(t, err)
			c, err = jv.Verify(context.Background(), tok)
			require.NoError(t, err)
			assert.Equal(t, tc.want, c.Subject, "jwt")
			assert.Equal(t, tc.agent, c.Scope.Agent, "jwt")
		})
	}
}

// Another issuer may write the agent claim and leave sub out.
func TestSubject_ClaimAbsent(t *testing.T) {
	sec, pub, err := GeneratePASETOKeyPair()
	require.NoError(t, err)
	key, err := paseto.NewV4AsymmetricSecretKeyFromHex(sec)
	require.NoError(t, err)
	tok := paseto.NewToken()
	tok.SetIssuer(tokenIssuer)
	tok.SetExpiration(time.Now().Add(time.Minute))
	for k, v := range map[string]any{"tenant": "acme", "agent": "bot", "namespaces": []string{"*"}, "ops": []string{"*"}} {
		require.NoError(t, tok.Set(k, v))
	}
	pv, err := NewPASETOVerifier(config.PASETOConfig{PublicKeyHex: pub})
	require.NoError(t, err)
	c, err := pv.Verify(context.Background(), tok.V4Sign(key, nil))
	require.NoError(t, err)
	assert.Equal(t, "bot", c.Subject)

	raw, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"iss": tokenIssuer, "exp": time.Now().Add(time.Minute).Unix(),
		"tenant": "acme", "agent": "bot", "namespaces": []string{"*"}, "ops": []string{"*"},
	}).SignedString([]byte(testHMACSecret))
	require.NoError(t, err)
	c, err = newHS256Verifier(t).Verify(context.Background(), raw)
	require.NoError(t, err)
	assert.Equal(t, "bot", c.Subject)
}

func TestFeatures_FollowsAReload(t *testing.T) {
	_, pub, err := GeneratePASETOKeyPair()
	require.NoError(t, err)
	build := func(strict bool) TokenVerifier {
		v, err := NewVerifier(config.AuthConfig{Verifier: "paseto", StrictOps: strict, PASETO: config.PASETOConfig{PublicKeyHex: pub}})
		require.NoError(t, err)
		return v
	}
	h := NewVerifierHolder(build(false))
	assert.Equal(t, []string{FeatureKeyPrefixes}, Features(h))
	h.Swap(build(true))
	assert.Equal(t, []string{FeatureKeyPrefixes, FeatureStrictOps}, Features(h))
}
