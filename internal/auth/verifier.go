package auth

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/vibed-project/mindD/internal/config"
)

// TokenVerifier decodes and validates a bearer token, returning the capability.
type TokenVerifier interface {
	Verify(ctx context.Context, token string) (*Capability, error)
}

// keyedVerifier is a verifier of one token format, bound to one issuer.
type keyedVerifier interface {
	TokenVerifier
	// keyIDs identifies its keys, for comparison only.
	keyIDs() []string
}

// NewVerifier builds the verifier configured in cfg: the built-in issuer's,
// and those in cfg.Issuers. With cfg.StrictOps it also rejects tokens that
// grant a bare verb (see StrictOps).
func NewVerifier(cfg config.AuthConfig) (TokenVerifier, error) {
	var (
		builtin keyedVerifier
		err     error
	)
	switch cfg.Verifier {
	case "paseto":
		builtin, err = newPASETOVerifier(tokenIssuer, cfg.Audience, cfg.PASETO)
	case "jwt":
		builtin, err = newJWTVerifier(tokenIssuer, cfg.Audience, cfg.JWT)
	default:
		return nil, fmt.Errorf("unknown verifier %q", cfg.Verifier)
	}
	if err != nil {
		return nil, err
	}
	var v TokenVerifier = builtin
	if len(cfg.Issuers) > 0 {
		if v, err = newIssuersVerifier(builtin, cfg.Issuers); err != nil {
			return nil, err
		}
	}
	if cfg.StrictOps {
		v = StrictOps(v)
	}
	return v, nil
}

// StrictOps wraps v so that a token granting a bare verb ("get" rather than
// "kv.get", "kv.*" or "*") is rejected as a whole: such a grant reaches that
// verb in every block, including blocks added after the token was issued.
func StrictOps(v TokenVerifier) TokenVerifier { return strictOps{v} }

type strictOps struct{ next TokenVerifier }

// Token restrictions a server can enforce, as Admin/WhoAmI reports them.
const (
	FeatureKeyPrefixes = "key_prefixes"
	FeatureStrictOps   = "strict_ops"
)

// Features lists the token restrictions that are enforced while v verifies
// tokens. It looks through a VerifierHolder, so it follows a reload.
func Features(v TokenVerifier) []string {
	for {
		if h, ok := v.(*VerifierHolder); ok {
			v = h.Verifier()
			continue
		}
		if u, ok := v.(interface{ Unwrap() TokenVerifier }); ok {
			v = u.Unwrap()
			continue
		}
		break
	}
	features := []string{FeatureKeyPrefixes}
	if _, ok := v.(strictOps); ok {
		features = append(features, FeatureStrictOps)
	}
	return features
}

// IssueOption sets an optional claim of a token that IssuePASETO or IssueJWT
// mints.
type IssueOption func(*issueOptions)

type issueOptions struct{ subject, issuer, audience string }

// WithSubject names the principal the agent acts for (claim sub). Without it,
// or with "", the subject is the agent.
func WithSubject(subject string) IssueOption {
	return func(o *issueOptions) { o.subject = subject }
}

// WithIssuer mints for an issuer configured in auth.issuers (claim iss), whose
// key must then sign the token. Without it, or with "", the token is the
// built-in issuer's.
func WithIssuer(issuer string) IssueOption {
	return func(o *issueOptions) { o.issuer = issuer }
}

// WithAudience names the service the token is for (claim aud). Without it, or
// with "", the token has no aud claim.
func WithAudience(audience string) IssueOption {
	return func(o *issueOptions) { o.audience = audience }
}

// audienceOK reports whether an aud claim, a string or a list of strings,
// names want. An empty want accepts anything.
func audienceOK(aud any, want string) bool {
	switch a := aud.(type) {
	case string:
		return a == want
	case []any:
		for _, v := range a {
			if s, ok := v.(string); ok && s == want {
				return true
			}
		}
	}
	return false
}

func newIssueOptions(opts []IssueOption) issueOptions {
	var o issueOptions
	for _, opt := range opts {
		opt(&o)
	}
	if o.issuer == "" {
		o.issuer = tokenIssuer
	}
	return o
}

// subjectOr is the subject of a token: its sub claim, or its agent without one.
func subjectOr(subject, agent string) string {
	if subject == "" {
		return agent
	}
	return subject
}

// ErrBareOp is returned for a token rejected by StrictOps.
var ErrBareOp = errors.New("token grants a bare op; auth.strict_ops requires <block>.<verb>, <block>.* or *")

func (s strictOps) Verify(ctx context.Context, token string) (*Capability, error) {
	c, err := s.next.Verify(ctx, token)
	if err != nil {
		return nil, err
	}
	if bare := BareOps(c.Scope.AllowedOps); len(bare) > 0 {
		return nil, fmt.Errorf("%w: %s", ErrBareOp, strings.Join(bare, ", "))
	}
	return c, nil
}
