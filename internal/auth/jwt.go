package auth

import (
	"context"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/vibed-project/mindD/internal/config"
)

type jwtVerifier struct {
	issuer   string
	audience string
	alg      string
	secret   []byte
	pubs     []*rsa.PublicKey
}

// NewJWTVerifier accepts tokens of the built-in issuer.
func NewJWTVerifier(cfg config.JWTConfig) (TokenVerifier, error) {
	v, err := newJWTVerifier(tokenIssuer, "", cfg)
	if err != nil {
		return nil, err
	}
	return v, nil
}

func newJWTVerifier(issuer, audience string, cfg config.JWTConfig) (*jwtVerifier, error) {
	v := &jwtVerifier{issuer: issuer, audience: audience, alg: cfg.Alg}
	switch cfg.Alg {
	case "HS256":
		if cfg.SecretEnv == "" {
			return nil, fmt.Errorf("jwt: secret_env required for HS256")
		}
		s := os.Getenv(cfg.SecretEnv)
		if s == "" {
			return nil, fmt.Errorf("jwt: env var %q is empty", cfg.SecretEnv)
		}
		v.secret = []byte(s)
	case "RS256":
		pems := cfg.AllPublicPEMs()
		if len(pems) == 0 {
			return nil, fmt.Errorf("jwt: public_pem or public_pems required for RS256")
		}
		for i, spec := range pems {
			pubBytes, err := loadPEM(spec)
			if err != nil {
				return nil, fmt.Errorf("jwt: load public_pem[%d]: %w", i, err)
			}
			block, _ := pem.Decode(pubBytes)
			if block == nil {
				return nil, fmt.Errorf("jwt: public_pem[%d] not PEM-encoded", i)
			}
			pubAny, err := x509.ParsePKIXPublicKey(block.Bytes)
			if err != nil {
				return nil, fmt.Errorf("jwt: parse public key %d: %w", i, err)
			}
			rsaPub, ok := pubAny.(*rsa.PublicKey)
			if !ok {
				return nil, fmt.Errorf("jwt: public_pem[%d] is not RSA", i)
			}
			v.pubs = append(v.pubs, rsaPub)
		}
	default:
		return nil, fmt.Errorf("jwt: unsupported alg %q (HS256|RS256)", cfg.Alg)
	}
	return v, nil
}

// keyIDs names the keys by a digest, so that an HS256 secret cannot leak
// through them.
func (v *jwtVerifier) keyIDs() []string {
	if v.alg == "HS256" {
		return []string{fmt.Sprintf("hs256:%x", sha256.Sum256(v.secret))}
	}
	ids := make([]string, len(v.pubs))
	for i, pub := range v.pubs {
		ids[i] = fmt.Sprintf("rs256:%x", sha256.Sum256(x509.MarshalPKCS1PublicKey(pub)))
	}
	return ids
}

func loadPEM(spec string) ([]byte, error) {
	if strings.HasPrefix(spec, "-----BEGIN") {
		return []byte(spec), nil
	}
	return os.ReadFile(spec) //nolint:gosec // spec is an operator-configured key-file path
}

type jwtClaims struct {
	Tenant     string   `json:"tenant"`
	Agent      string   `json:"agent,omitempty"`
	Namespaces []string `json:"namespaces"`
	Ops        []string `json:"ops"`
	// KeyPrefixes is kept raw so that a claim that is present but null or
	// empty is told apart from one that is absent.
	KeyPrefixes json.RawMessage `json:"key_prefixes,omitempty"`
	jwt.RegisteredClaims
}

func (v *jwtVerifier) Verify(_ context.Context, token string) (*Capability, error) {
	popts := []jwt.ParserOption{
		jwt.WithValidMethods([]string{v.alg}),
		jwt.WithIssuer(v.issuer),
		jwt.WithExpirationRequired(),
	}
	if v.audience != "" {
		// A string or a list naming it; a token without aud is refused.
		popts = append(popts, jwt.WithAudience(v.audience))
	}
	parser := jwt.NewParser(popts...)

	var (
		tok    *jwt.Token
		err    error
		claims = &jwtClaims{}
	)
	switch v.alg {
	case "HS256":
		tok, err = parser.ParseWithClaims(token, claims, func(_ *jwt.Token) (any, error) {
			return v.secret, nil
		})
	case "RS256":
		// Try each rotation key until one verifies.
		var lastErr error
		for _, pub := range v.pubs {
			c := &jwtClaims{}
			t, perr := parser.ParseWithClaims(token, c, func(_ *jwt.Token) (any, error) {
				return pub, nil
			})
			if perr == nil {
				tok, claims = t, c
				err = nil
				break
			}
			lastErr = perr
		}
		if tok == nil {
			err = lastErr
		}
	}
	if err != nil {
		return nil, authErr("jwt: %v", err)
	}
	if !tok.Valid {
		return nil, authErr("jwt: token invalid")
	}
	if claims.Tenant == "" {
		return nil, authErr("jwt: tenant claim missing")
	}

	c := &Capability{
		Subject: subjectOr(claims.Subject, claims.Agent),
		Issuer:  claims.Issuer,
		TokenID: claims.ID,
		Scope: Scope{
			Tenant:           claims.Tenant,
			Agent:            claims.Agent,
			NamespacePattern: claims.Namespaces,
			AllowedOps:       claims.Ops,
		},
	}
	if len(claims.KeyPrefixes) > 0 {
		var kp KeyPrefixes
		if err := json.Unmarshal(claims.KeyPrefixes, &kp); err != nil {
			return nil, authErr("jwt: %v", err)
		}
		if kp == nil {
			kp = KeyPrefixes{} // a null claim is malformed, not absent
		}
		if err := kp.Validate(); err != nil {
			return nil, authErr("jwt: %v", err)
		}
		c.Scope.KeyPrefixes = kp
	}
	if claims.IssuedAt != nil {
		c.IssuedAt = claims.IssuedAt.Time
	}
	if claims.ExpiresAt != nil {
		c.ExpiresAt = claims.ExpiresAt.Time
	}
	return c, nil
}

// IssueJWT mints an HS256 JWT carrying the given scope. Dev-mode only.
func IssueJWT(secret []byte, scope Scope, ttl time.Duration, tokenID string, opts ...IssueOption) (string, error) {
	if scope.Tenant == "" {
		return "", fmt.Errorf("jwt: tenant required")
	}
	now := time.Now().UTC()
	o := newIssueOptions(opts)
	claims := &jwtClaims{
		Tenant:     scope.Tenant,
		Agent:      scope.Agent,
		Namespaces: scope.NamespacePattern,
		Ops:        scope.AllowedOps,
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    o.issuer,
			Subject:   subjectOr(o.subject, scope.Agent),
			Audience:  audienceClaim(o.audience),
			ID:        tokenID,
			IssuedAt:  jwt.NewNumericDate(now),
			NotBefore: jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(ttl)),
		},
	}
	if scope.KeyPrefixes != nil {
		if err := scope.KeyPrefixes.Validate(); err != nil {
			return "", fmt.Errorf("jwt: %w", err)
		}
		raw, err := json.Marshal(scope.KeyPrefixes)
		if err != nil {
			return "", err
		}
		claims.KeyPrefixes = raw
	}
	t := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	return t.SignedString(secret)
}

func audienceClaim(aud string) jwt.ClaimStrings {
	if aud == "" {
		return nil
	}
	return jwt.ClaimStrings{aud}
}
