package main

import (
	"context"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/auth"
	"github.com/vibed-project/mindD/internal/config"
)

// TestTokenIssueAudience mints with --audience and checks the token against a
// verifier that requires that audience, and one that requires another.
func TestTokenIssueAudience(t *testing.T) {
	sec, pub, err := auth.GeneratePASETOKeyPair()
	require.NoError(t, err)
	issue := func(args ...string) string {
		t.Helper()
		r, w, err := os.Pipe()
		require.NoError(t, err)
		stdout := os.Stdout
		os.Stdout = w
		code := cmdTokenIssue(append([]string{"--tenant", "acme", "--ns", "kv/x", "--ops", "kv.get", "--secret-key-hex", sec}, args...))
		os.Stdout = stdout
		require.NoError(t, w.Close())
		out, err := io.ReadAll(r)
		require.NoError(t, err)
		require.Zero(t, code)
		return strings.TrimSpace(string(out))
	}
	verify := func(audience, tok string) error {
		v, err := auth.NewVerifier(config.AuthConfig{Verifier: "paseto", Audience: audience, PASETO: config.PASETOConfig{PublicKeyHex: pub}})
		require.NoError(t, err)
		_, err = v.Verify(context.Background(), tok)
		return err
	}

	tok := issue("--audience", "mindd")
	assert.NoError(t, verify("mindd", tok))
	assert.Error(t, verify("steward", tok))
	assert.NoError(t, verify("", tok), "an unset audience ignores aud")
	assert.Error(t, verify("mindd", issue()), "no --audience: no aud claim")
}
