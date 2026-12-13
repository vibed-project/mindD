package auth

import (
	"context"
	"crypto"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"hash"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/config"
)

// The helpers below build JWTs by hand rather than through golang-jwt, so a
// test controls every byte of the header, the claims and the signature,
// including the malformed and hostile ones a client can send.

var b64 = base64.RawURLEncoding

type testRSAKey struct {
	priv   *rsa.PrivateKey
	pubPEM string
	pubDER []byte
}

var (
	rsaKeysOnce sync.Once
	rsaKeys     [3]testRSAKey
)

// testKeys returns three RSA keypairs, generated once per test binary.
func testKeys(t *testing.T) [3]testRSAKey {
	t.Helper()
	rsaKeysOnce.Do(func() {
		for i := range rsaKeys {
			priv, err := rsa.GenerateKey(rand.Reader, 2048)
			if err != nil {
				panic(err)
			}
			der, err := x509.MarshalPKIXPublicKey(&priv.PublicKey)
			if err != nil {
				panic(err)
			}
			rsaKeys[i] = testRSAKey{
				priv:   priv,
				pubDER: der,
				pubPEM: string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})),
			}
		}
	})
	return rsaKeys
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return string(b)
}

// signingInput encodes a header and a raw JSON claims payload.
func signingInput(t *testing.T, header map[string]any, claimsJSON string) string {
	t.Helper()
	return b64.EncodeToString([]byte(mustJSON(t, header))) + "." + b64.EncodeToString([]byte(claimsJSON))
}

func hmacSig(h func() hash.Hash, key []byte, input string) string {
	m := hmac.New(h, key)
	m.Write([]byte(input))
	return b64.EncodeToString(m.Sum(nil))
}

func rsaSig(t *testing.T, priv *rsa.PrivateKey, hash crypto.Hash, input string) string {
	t.Helper()
	h := hash.New()
	h.Write([]byte(input))
	sig, err := rsa.SignPKCS1v15(rand.Reader, priv, hash, h.Sum(nil))
	require.NoError(t, err)
	return b64.EncodeToString(sig)
}

func signHS256(t *testing.T, key []byte, header map[string]any, claimsJSON string) string {
	t.Helper()
	in := signingInput(t, header, claimsJSON)
	return in + "." + hmacSig(sha256.New, key, in)
}

func signRS256(t *testing.T, priv *rsa.PrivateKey, header map[string]any, claimsJSON string) string {
	t.Helper()
	in := signingInput(t, header, claimsJSON)
	return in + "." + rsaSig(t, priv, crypto.SHA256, in)
}

// claims returns a valid claim set as a map; tests mutate it to build the
// invalid variants.
func claims(now time.Time) map[string]any {
	return map[string]any{
		"iss":        tokenIssuer,
		"sub":        "agent-1",
		"tenant":     "acme",
		"agent":      "agent-1",
		"namespaces": []string{"kv/a-*"},
		"ops":        []string{"kv.get"},
		"iat":        now.Unix(),
		"nbf":        now.Unix(),
		"exp":        now.Add(time.Minute).Unix(),
	}
}

func with(c map[string]any, k string, v any) map[string]any {
	out := make(map[string]any, len(c))
	for kk, vv := range c {
		out[kk] = vv
	}
	out[k] = v
	return out
}

func without(c map[string]any, k string) map[string]any {
	out := make(map[string]any, len(c))
	for kk, vv := range c {
		if kk != k {
			out[kk] = vv
		}
	}
	return out
}

var (
	hdrRS256 = map[string]any{"alg": "RS256", "typ": "JWT"}
	hdrHS256 = map[string]any{"alg": "HS256", "typ": "JWT"}
)

func newRS256Verifier(t *testing.T, pems ...string) TokenVerifier {
	t.Helper()
	v, err := NewJWTVerifier(config.JWTConfig{Alg: "RS256", PublicPEMs: pems})
	require.NoError(t, err)
	return v
}

const testHMACSecret = "test-secret-not-for-production-use-32bytes"

func newHS256Verifier(t *testing.T) TokenVerifier {
	t.Helper()
	t.Setenv("MINDD_TEST_JWT_SECRET", testHMACSecret)
	v, err := NewJWTVerifier(config.JWTConfig{Alg: "HS256", SecretEnv: "MINDD_TEST_JWT_SECRET"})
	require.NoError(t, err)
	return v
}

type jwtCase struct {
	name   string
	token  func(t *testing.T) string
	accept bool
}

func runJWTCases(t *testing.T, v TokenVerifier, cases []jwtCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cap, err := v.Verify(context.Background(), tc.token(t))
			if tc.accept {
				require.NoError(t, err)
				require.NotNil(t, cap)
				assert.Equal(t, "acme", cap.Scope.Tenant)
				return
			}
			require.Error(t, err)
			assert.Nil(t, cap)
			var ae *ErrAuth
			assert.ErrorAs(t, err, &ae, "rejections are reported as *ErrAuth")
		})
	}
}

// TestJWT_RS256_Verify covers every way a token presented to an RS256
// verifier can be rejected, plus the accepted baselines next to them.
func TestJWT_RS256_Verify(t *testing.T) {
	keys := testKeys(t)
	good, rogue := keys[0], keys[1]
	v := newRS256Verifier(t, good.pubPEM)

	// NumericDate has one-second precision, so "now" is truncated: a token
	// built with exp == now is already expired when it is verified, and one
	// built with nbf == now is already valid.
	now := time.Now().Truncate(time.Second)

	rs := func(c map[string]any) func(t *testing.T) string {
		return func(t *testing.T) string { return signRS256(t, good.priv, hdrRS256, mustJSON(t, c)) }
	}
	rsRaw := func(claimsJSON string) func(t *testing.T) string {
		return func(t *testing.T) string { return signRS256(t, good.priv, hdrRS256, claimsJSON) }
	}
	rsHdr := func(h map[string]any, c map[string]any) func(t *testing.T) string {
		return func(t *testing.T) string { return signRS256(t, good.priv, h, mustJSON(t, c)) }
	}
	static := func(s string) func(t *testing.T) string { return func(*testing.T) string { return s } }
	base := claims(now)

	cases := []jwtCase{
		{name: "baseline valid token", token: rs(base), accept: true},

		// alg: none, with and without a signature segment.
		{name: "alg none, empty signature", token: func(t *testing.T) string {
			return signingInput(t, map[string]any{"alg": "none", "typ": "JWT"}, mustJSON(t, base)) + "."
		}},
		{name: "alg none, signature kept from a valid token", token: func(t *testing.T) string {
			valid := signRS256(t, good.priv, hdrRS256, mustJSON(t, base))
			sig := valid[strings.LastIndex(valid, ".")+1:]
			return signingInput(t, map[string]any{"alg": "none"}, mustJSON(t, base)) + "." + sig
		}},
		{name: "alg None (mixed case)", token: func(t *testing.T) string {
			return signingInput(t, map[string]any{"alg": "None"}, mustJSON(t, base)) + "."
		}},
		{name: "alg missing from header", token: rsHdr(map[string]any{"typ": "JWT"}, base)},

		// Algorithm confusion: HMAC keyed with the configured RSA public key.
		{name: "HS256 keyed with the public key PEM", token: func(t *testing.T) string {
			return signHS256(t, []byte(good.pubPEM), hdrHS256, mustJSON(t, base))
		}},
		{name: "HS256 keyed with the public key DER", token: func(t *testing.T) string {
			return signHS256(t, good.pubDER, hdrHS256, mustJSON(t, base))
		}},
		{name: "HS256 header over a valid RS256 signature", token: func(t *testing.T) string {
			valid := signRS256(t, good.priv, hdrRS256, mustJSON(t, base))
			sig := valid[strings.LastIndex(valid, ".")+1:]
			return signingInput(t, hdrHS256, mustJSON(t, base)) + "." + sig
		}},
		// Same key, different RSA algorithm: only RS256 is on the allow list.
		{name: "RS512 signed with the trusted key", token: func(t *testing.T) string {
			h := map[string]any{"alg": "RS512", "typ": "JWT"}
			in := signingInput(t, h, mustJSON(t, base))
			return in + "." + rsaSig(t, good.priv, crypto.SHA512, in)
		}},

		// Wrong signature.
		{name: "signed by an untrusted key", token: func(t *testing.T) string {
			return signRS256(t, rogue.priv, hdrRS256, mustJSON(t, base))
		}},
		{name: "payload swapped under a valid signature", token: func(t *testing.T) string {
			valid := strings.Split(signRS256(t, good.priv, hdrRS256, mustJSON(t, base)), ".")
			evil := with(base, "namespaces", []string{"*"})
			valid[1] = b64.EncodeToString([]byte(mustJSON(t, evil)))
			return strings.Join(valid, ".")
		}},
		{name: "signature truncated", token: func(t *testing.T) string {
			tok := signRS256(t, good.priv, hdrRS256, mustJSON(t, base))
			return tok[:len(tok)-8]
		}},
		{name: "signature empty", token: func(t *testing.T) string {
			return signingInput(t, hdrRS256, mustJSON(t, base)) + "."
		}},

		// kid: the verifier does not select keys by kid; it tries every
		// trusted key, so trust is decided by the signature alone. An unknown
		// kid on a correctly signed token is therefore accepted, and no kid
		// value helps an untrusted signer.
		{name: "unknown kid, trusted signature (kid is ignored)", accept: true,
			token: rsHdr(map[string]any{"alg": "RS256", "kid": "no-such-key"}, base)},
		{name: "unknown kid, untrusted signature", token: func(t *testing.T) string {
			return signRS256(t, rogue.priv, map[string]any{"alg": "RS256", "kid": "no-such-key"}, mustJSON(t, base))
		}},
		{name: "kid as a path, untrusted signature", token: func(t *testing.T) string {
			return signRS256(t, rogue.priv, map[string]any{"alg": "RS256", "kid": "../../etc/passwd"}, mustJSON(t, base))
		}},
		{name: "embedded jwk header is not trusted", token: func(t *testing.T) string {
			h := map[string]any{"alg": "RS256", "jwk": map[string]any{
				"kty": "RSA",
				"n":   b64.EncodeToString(rogue.priv.N.Bytes()),
				"e":   "AQAB",
			}}
			return signRS256(t, rogue.priv, h, mustJSON(t, base))
		}},

		// exp. There is no leeway: the boundary is exact to the second.
		{name: "expired an hour ago", token: rs(with(base, "exp", now.Add(-time.Hour).Unix()))},
		{name: "expired one second ago", token: rs(with(base, "exp", now.Add(-time.Second).Unix()))},
		{name: "exp equal to now (no skew allowance)", token: rs(with(base, "exp", now.Unix()))},
		// +2s rather than +1s so a second boundary crossed between signing
		// and verifying cannot flip the result.
		{name: "exp two seconds ahead", token: rs(with(base, "exp", now.Add(2*time.Second).Unix())), accept: true},
		{name: "exp missing (required)", token: rs(without(base, "exp"))},
		{name: "exp null", token: rs(with(base, "exp", nil))},
		{name: "exp zero (1970)", token: rs(with(base, "exp", 0))},
		{name: "exp negative", token: rs(with(base, "exp", -1))},

		// nbf.
		{name: "nbf an hour ahead", token: rs(with(base, "nbf", now.Add(time.Hour).Unix()))},
		{name: "nbf two seconds ahead (no skew allowance)", token: rs(with(base, "nbf", now.Add(2*time.Second).Unix()))},
		{name: "nbf equal to now", token: rs(with(base, "nbf", now.Unix())), accept: true},
		{name: "nbf missing (optional)", token: rs(without(base, "nbf")), accept: true},

		// iat is not validated (the parser is not built with WithIssuedAt):
		// a future iat is accepted, the exp bound still applies.
		{name: "iat an hour ahead (iat not validated)", token: rs(with(base, "iat", now.Add(time.Hour).Unix())), accept: true},
		{name: "iat missing (optional)", token: rs(without(base, "iat")), accept: true},

		// Issuer is required and pinned; audience is not configured and not checked.
		{name: "wrong issuer", token: rs(with(base, "iss", "someone-else"))},
		{name: "issuer missing", token: rs(without(base, "iss"))},
		{name: "issuer empty", token: rs(with(base, "iss", ""))},
		{name: "issuer differing only in case", token: rs(with(base, "iss", strings.ToUpper(tokenIssuer)))},
		{name: "audience is not checked", token: rs(with(base, "aud", "some-other-service")), accept: true},

		// Required custom claims.
		{name: "tenant missing", token: rs(without(base, "tenant"))},
		{name: "tenant empty", token: rs(with(base, "tenant", ""))},

		// Claims with the wrong JSON type.
		{name: "exp as a non-numeric string", token: rs(with(base, "exp", "tomorrow"))},
		{name: "exp as a bool", token: rs(with(base, "exp", true))},
		{name: "exp as an object", token: rs(with(base, "exp", map[string]any{"t": 1}))},
		// encoding/json decodes a quoted number into json.Number, which is
		// how NumericDate parses; a numeric string therefore works as exp.
		{name: "exp as a numeric string (accepted, json.Number leniency)",
			token: rs(with(base, "exp", "99999999999")), accept: true},
		{name: "exp as an expired numeric string", token: rs(with(base, "exp", "1"))},
		{name: "nbf as a string", token: rs(with(base, "nbf", "soon"))},
		{name: "iss as an array", token: rs(with(base, "iss", []string{tokenIssuer}))},
		{name: "tenant as a number", token: rs(with(base, "tenant", 42))},
		{name: "tenant as an array", token: rs(with(base, "tenant", []string{"acme"}))},
		{name: "ops as an object", token: rs(with(base, "ops", map[string]any{"kv.get": true}))},
		{name: "ops as a string", token: rs(with(base, "ops", "*"))},
		{name: "ops with a non-string element", token: rs(with(base, "ops", []any{"kv.get", 1}))},
		{name: "namespaces as an object", token: rs(with(base, "namespaces", map[string]any{"*": true}))},
		{name: "namespaces as a string", token: rs(with(base, "namespaces", "*"))},
		{name: "claims as a JSON array", token: rsRaw(`["acme"]`)},
		{name: "claims as a JSON string", token: rsRaw(`"acme"`)},
		{name: "claims as null", token: rsRaw(`null`)},

		// Malformed structure.
		{name: "empty token", token: static("")},
		{name: "one segment", token: static("abc")},
		{name: "two segments", token: func(t *testing.T) string { return signingInput(t, hdrRS256, mustJSON(t, base)) }},
		{name: "four segments", token: func(t *testing.T) string {
			return signRS256(t, good.priv, hdrRS256, mustJSON(t, base)) + ".extra"
		}},
		{name: "JWE-like five segments", token: static("a.b.c.d.e")},
		{name: "only dots", token: static("..")},
		{name: "header not base64url", token: func(t *testing.T) string {
			tok := strings.Split(signRS256(t, good.priv, hdrRS256, mustJSON(t, base)), ".")
			return "!!!." + tok[1] + "." + tok[2]
		}},
		{name: "payload not base64url", token: func(t *testing.T) string {
			tok := strings.Split(signRS256(t, good.priv, hdrRS256, mustJSON(t, base)), ".")
			return tok[0] + ".%%%." + tok[2]
		}},
		{name: "signature not base64url", token: func(t *testing.T) string {
			tok := strings.Split(signRS256(t, good.priv, hdrRS256, mustJSON(t, base)), ".")
			return tok[0] + "." + tok[1] + ".***"
		}},
		{name: "padded base64 segments", token: func(t *testing.T) string {
			tok := strings.Split(signRS256(t, good.priv, hdrRS256, mustJSON(t, base)), ".")
			for i := range tok {
				for len(tok[i])%4 != 0 {
					tok[i] += "="
				}
			}
			return strings.Join(tok, ".")
		}},
		{name: "header not JSON", token: func(t *testing.T) string {
			in := b64.EncodeToString([]byte("not json")) + "." + b64.EncodeToString([]byte(mustJSON(t, base)))
			return in + "." + rsaSig(t, good.priv, crypto.SHA256, in)
		}},
		{name: "payload not JSON (validly signed)", token: rsRaw("not json")},
		{name: "payload truncated JSON (validly signed)", token: rsRaw(`{"tenant":"acme"`)},
		{name: "leading whitespace", token: func(t *testing.T) string {
			return " " + signRS256(t, good.priv, hdrRS256, mustJSON(t, base))
		}},

		// Size. The verifier has no length limit of its own; transport limits
		// (gRPC header list size, HTTP MaxHeaderBytes) bound what reaches it.
		// An oversized garbage token must still fail cleanly.
		{name: "1 MiB garbage token", token: static(strings.Repeat("A", 1<<20) + "." + strings.Repeat("B", 1<<10) + ".C")},
		{name: "1 MiB payload, untrusted signature", token: func(t *testing.T) string {
			big := with(base, "pad", strings.Repeat("x", 1<<20))
			return signRS256(t, rogue.priv, hdrRS256, mustJSON(t, big))
		}},
	}
	runJWTCases(t, v, cases)
}

// TestJWT_HS256_Verify covers the HS256 configuration: other algorithms and
// other secrets must not get through.
func TestJWT_HS256_Verify(t *testing.T) {
	keys := testKeys(t)
	v := newHS256Verifier(t)
	now := time.Now().Truncate(time.Second)
	base := claims(now)
	secret := []byte(testHMACSecret)

	cases := []jwtCase{
		{name: "baseline valid token", accept: true, token: func(t *testing.T) string {
			return signHS256(t, secret, hdrHS256, mustJSON(t, base))
		}},
		{name: "token minted by IssueJWT", accept: true, token: func(t *testing.T) string {
			tok, err := IssueJWT(secret, Scope{Tenant: "acme", NamespacePattern: []string{"kv/*"}}, time.Minute, "id")
			require.NoError(t, err)
			return tok
		}},
		{name: "wrong secret", token: func(t *testing.T) string {
			return signHS256(t, []byte("a-different-secret-of-the-same-size!!!!!!!"), hdrHS256, mustJSON(t, base))
		}},
		{name: "empty secret", token: func(t *testing.T) string {
			return signHS256(t, []byte{}, hdrHS256, mustJSON(t, base))
		}},
		{name: "alg none", token: func(t *testing.T) string {
			return signingInput(t, map[string]any{"alg": "none"}, mustJSON(t, base)) + "."
		}},
		{name: "HS384 with the right secret", token: func(t *testing.T) string {
			h := map[string]any{"alg": "HS384"}
			in := signingInput(t, h, mustJSON(t, base))
			return in + "." + hmacSig(sha512.New384, secret, in)
		}},
		{name: "RS256 token", token: func(t *testing.T) string {
			return signRS256(t, keys[0].priv, hdrRS256, mustJSON(t, base))
		}},
		{name: "expired", token: func(t *testing.T) string {
			return signHS256(t, secret, hdrHS256, mustJSON(t, with(base, "exp", now.Unix())))
		}},
		{name: "exp missing", token: func(t *testing.T) string {
			return signHS256(t, secret, hdrHS256, mustJSON(t, without(base, "exp")))
		}},
		{name: "wrong issuer", token: func(t *testing.T) string {
			return signHS256(t, secret, hdrHS256, mustJSON(t, with(base, "iss", "x")))
		}},
		{name: "IssueJWT with negative ttl", token: func(t *testing.T) string {
			tok, err := IssueJWT(secret, Scope{Tenant: "acme"}, -time.Minute, "")
			require.NoError(t, err)
			return tok
		}},
	}
	runJWTCases(t, v, cases)
}

func TestJWT_ClaimsMapToCapability(t *testing.T) {
	keys := testKeys(t)
	v := newRS256Verifier(t, keys[0].pubPEM)
	now := time.Now().Truncate(time.Second)
	c := with(claims(now), "jti", "tid-7")

	got, err := v.Verify(context.Background(), signRS256(t, keys[0].priv, hdrRS256, mustJSON(t, c)))
	require.NoError(t, err)
	assert.Equal(t, Scope{
		Tenant:           "acme",
		Agent:            "agent-1",
		NamespacePattern: []string{"kv/a-*"},
		AllowedOps:       []string{"kv.get"},
	}, got.Scope)
	assert.Equal(t, "agent-1", got.Subject)
	assert.Equal(t, tokenIssuer, got.Issuer)
	assert.Equal(t, "tid-7", got.TokenID)
	assert.True(t, got.IssuedAt.Equal(now))
	assert.True(t, got.ExpiresAt.Equal(now.Add(time.Minute)))

	// A token that omits namespaces and ops verifies, but grants nothing.
	bare := without(without(claims(now), "namespaces"), "ops")
	got, err = v.Verify(context.Background(), signRS256(t, keys[0].priv, hdrRS256, mustJSON(t, bare)))
	require.NoError(t, err)
	assert.False(t, got.PermitsNamespace("kv", "a-1"))
	assert.False(t, got.PermitsOp(OpKVGet))
}

// TestJWT_ScopeFromVerifiedToken checks that the scope a verified token
// carries is enforced as written: a namespace prefix grant does not reach a
// sibling prefix, and a qualified op does not reach other blocks.
func TestJWT_ScopeFromVerifiedToken(t *testing.T) {
	keys := testKeys(t)
	v := newRS256Verifier(t, keys[0].pubPEM)
	tok := signRS256(t, keys[0].priv, hdrRS256, mustJSON(t, claims(time.Now())))

	got, err := v.Verify(context.Background(), tok)
	require.NoError(t, err)
	assert.True(t, got.PermitsNamespace("kv", "a-1"))
	assert.False(t, got.PermitsNamespace("kv", "b"))
	assert.False(t, got.PermitsNamespace("kv", "a"))
	assert.False(t, got.PermitsNamespace("episodic", "a-1"))
	assert.True(t, got.PermitsOp(OpKVGet))
	assert.False(t, got.PermitsOp(OpKVPut))
	assert.False(t, got.PermitsOp(OpAdminInspect))
}

// TestJWT_KeyRotation walks the documented rotation: trust old and new during
// the overlap, then SIGHUP to a verifier without the old key.
func TestJWT_KeyRotation(t *testing.T) {
	keys := testKeys(t)
	oldK, newK, rogue := keys[0], keys[1], keys[2]
	c := mustJSON(t, claims(time.Now()))
	oldTok := signRS256(t, oldK.priv, hdrRS256, c)
	newTok := signRS256(t, newK.priv, hdrRS256, c)
	rogueTok := signRS256(t, rogue.priv, hdrRS256, c)
	ctx := context.Background()

	// Before: only the old key.
	h := NewVerifierHolder(newRS256Verifier(t, oldK.pubPEM))
	_, err := h.Verify(ctx, oldTok)
	require.NoError(t, err)
	_, err = h.Verify(ctx, newTok)
	require.Error(t, err)

	// Overlap: new key first, old key still trusted. Both orders work.
	for _, pems := range [][]string{{newK.pubPEM, oldK.pubPEM}, {oldK.pubPEM, newK.pubPEM}} {
		h.Swap(newRS256Verifier(t, pems...))
		_, err = h.Verify(ctx, oldTok)
		require.NoError(t, err)
		_, err = h.Verify(ctx, newTok)
		require.NoError(t, err)
		_, err = h.Verify(ctx, rogueTok)
		require.Error(t, err)
	}

	// The singular public_pem and the list are merged.
	h.Swap(func() TokenVerifier {
		v, err := NewJWTVerifier(config.JWTConfig{Alg: "RS256", PublicPEM: oldK.pubPEM, PublicPEMs: []string{newK.pubPEM}})
		require.NoError(t, err)
		return v
	}())
	_, err = h.Verify(ctx, oldTok)
	require.NoError(t, err)
	_, err = h.Verify(ctx, newTok)
	require.NoError(t, err)

	// After: old key dropped.
	h.Swap(newRS256Verifier(t, newK.pubPEM))
	_, err = h.Verify(ctx, oldTok)
	require.Error(t, err)
	_, err = h.Verify(ctx, newTok)
	require.NoError(t, err)
	_, err = h.Verify(ctx, rogueTok)
	require.Error(t, err)
}

func TestNewJWTVerifier_Config(t *testing.T) {
	keys := testKeys(t)
	dir := t.TempDir()
	pemPath := filepath.Join(dir, "pub.pem")
	require.NoError(t, os.WriteFile(pemPath, []byte(keys[0].pubPEM), 0o600))

	edPub, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	edDER, err := x509.MarshalPKIXPublicKey(edPub)
	require.NoError(t, err)
	edPEM := string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: edDER}))
	junkPEM := string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: []byte("junk")}))
	notPEMPath := filepath.Join(dir, "not.pem")
	require.NoError(t, os.WriteFile(notPEMPath, []byte("hello"), 0o600))

	t.Setenv("MINDD_TEST_EMPTY_SECRET", "")

	tests := []struct {
		name    string
		cfg     config.JWTConfig
		wantErr string
	}{
		{name: "RS256 from a file path", cfg: config.JWTConfig{Alg: "RS256", PublicPEM: pemPath}},
		{name: "RS256 inline PEM", cfg: config.JWTConfig{Alg: "RS256", PublicPEM: keys[0].pubPEM}},
		{name: "RS256 without keys", cfg: config.JWTConfig{Alg: "RS256"}, wantErr: "public_pem or public_pems required"},
		{name: "RS256 missing file", cfg: config.JWTConfig{Alg: "RS256", PublicPEM: filepath.Join(dir, "nope.pem")}, wantErr: "load public_pem[0]"},
		{name: "RS256 file not PEM", cfg: config.JWTConfig{Alg: "RS256", PublicPEM: notPEMPath}, wantErr: "not PEM-encoded"},
		{name: "RS256 PEM not a key", cfg: config.JWTConfig{Alg: "RS256", PublicPEM: junkPEM}, wantErr: "parse public key 0"},
		{name: "RS256 Ed25519 key", cfg: config.JWTConfig{Alg: "RS256", PublicPEM: edPEM}, wantErr: "is not RSA"},
		{name: "RS256 one bad key in the list", cfg: config.JWTConfig{Alg: "RS256", PublicPEMs: []string{keys[0].pubPEM, edPEM}}, wantErr: "public_pem[1] is not RSA"},
		{name: "HS256 without secret_env", cfg: config.JWTConfig{Alg: "HS256"}, wantErr: "secret_env required"},
		{name: "HS256 empty secret", cfg: config.JWTConfig{Alg: "HS256", SecretEnv: "MINDD_TEST_EMPTY_SECRET"}, wantErr: "is empty"},
		{name: "HS256 unset secret", cfg: config.JWTConfig{Alg: "HS256", SecretEnv: "MINDD_TEST_UNSET_SECRET_XYZ"}, wantErr: "is empty"},
		{name: "alg none", cfg: config.JWTConfig{Alg: "none"}, wantErr: "unsupported alg"},
		{name: "alg ES256 (unsupported)", cfg: config.JWTConfig{Alg: "ES256", PublicPEM: keys[0].pubPEM}, wantErr: "unsupported alg"},
		{name: "alg EdDSA (unsupported)", cfg: config.JWTConfig{Alg: "EdDSA", PublicPEM: edPEM}, wantErr: "unsupported alg"},
		{name: "alg lower-case", cfg: config.JWTConfig{Alg: "rs256", PublicPEM: keys[0].pubPEM}, wantErr: "unsupported alg"},
		{name: "alg empty", cfg: config.JWTConfig{}, wantErr: "unsupported alg"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v, err := NewJWTVerifier(tt.cfg)
			if tt.wantErr == "" {
				require.NoError(t, err)
				require.NotNil(t, v)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
			assert.Nil(t, v)
		})
	}
}

func TestNewVerifier_Dispatch(t *testing.T) {
	keys := testKeys(t)
	_, pub, err := GeneratePASETOKeyPair()
	require.NoError(t, err)

	v, err := NewVerifier(config.AuthConfig{Verifier: "jwt", JWT: config.JWTConfig{Alg: "RS256", PublicPEM: keys[0].pubPEM}})
	require.NoError(t, err)
	assert.IsType(t, &jwtVerifier{}, v)

	v, err = NewVerifier(config.AuthConfig{Verifier: "paseto", PASETO: config.PASETOConfig{PublicKeyHex: pub}})
	require.NoError(t, err)
	assert.IsType(t, &pasetoVerifier{}, v)

	_, err = NewVerifier(config.AuthConfig{Verifier: "none"})
	require.Error(t, err)
}

func TestNewVerifier_StrictOps(t *testing.T) {
	sec, pub, err := GeneratePASETOKeyPair()
	require.NoError(t, err)
	mint := func(ops ...string) string {
		tok, err := IssuePASETO(sec, Scope{Tenant: "acme", NamespacePattern: []string{"kv/*"}, AllowedOps: ops}, time.Minute, "")
		require.NoError(t, err)
		return tok
	}
	cfg := config.AuthConfig{Verifier: "paseto", PASETO: config.PASETOConfig{PublicKeyHex: pub}}
	loose, err := NewVerifier(cfg)
	require.NoError(t, err)
	cfg.StrictOps = true
	strict, err := NewVerifier(cfg)
	require.NoError(t, err)

	for _, ok := range [][]string{{"kv.get", "kv.put"}, {"kv.*"}, {"*"}, {"admin.inspect", "lease.*"}} {
		_, err := strict.Verify(context.Background(), mint(ok...))
		assert.NoErrorf(t, err, "%q", ok)
	}
	bare := mint("kv.get", "put", "scan")
	_, err = strict.Verify(context.Background(), bare)
	require.ErrorIs(t, err, ErrBareOp)
	assert.ErrorContains(t, err, "put, scan", "names the offending grants")

	c, err := loose.Verify(context.Background(), bare)
	require.NoError(t, err, "without strict_ops a bare verb is accepted, as before")
	assert.True(t, c.PermitsOp(OpKVPut))

	_, err = strict.Verify(context.Background(), "v4.public.garbage")
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrBareOp, "the wrapped verifier's own errors come through")
}

func TestIssueJWT_RequiresTenant(t *testing.T) {
	_, err := IssueJWT([]byte(testHMACSecret), Scope{}, time.Minute, "")
	require.Error(t, err)
}
