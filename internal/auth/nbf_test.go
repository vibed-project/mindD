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

// A token minted for later use is refused until then; nbf is optional, and
// malformed is not absent.
func TestPASETO_NotBefore(t *testing.T) {
	sec, pub, err := GeneratePASETOKeyPair()
	require.NoError(t, err)
	key, err := paseto.NewV4AsymmetricSecretKeyFromHex(sec)
	require.NoError(t, err)
	v, err := NewPASETOVerifier(config.PASETOConfig{PublicKeyHex: pub})
	require.NoError(t, err)

	now := time.Now()
	for _, tc := range []struct {
		name    string
		nbf     any
		wantErr string
	}{
		{"absent", nil, ""},
		{"past", now.Add(-time.Hour).Format(time.RFC3339), ""},
		{"issuer clock slightly ahead", now.Add(30 * time.Second).Format(time.RFC3339), ""},
		{"future", now.Add(10 * time.Minute).Format(time.RFC3339), "not valid before"},
		{"malformed", "tomorrow", "paseto"},
		{"wrong type", 12345, "paseto"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tok := paseto.NewToken()
			tok.SetIssuer("mindd")
			tok.SetExpiration(now.Add(time.Hour))
			claims := map[string]any{"tenant": "acme", "namespaces": []string{"*"}, "ops": []string{"*"}}
			if tc.nbf != nil {
				claims["nbf"] = tc.nbf
			}
			for k, val := range claims {
				require.NoError(t, tok.Set(k, val))
			}
			_, err := v.Verify(context.Background(), tok.V4Sign(key, nil))
			if tc.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, tc.wantErr)
		})
	}
}
