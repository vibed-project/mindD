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

// NewVerifier builds the verifier configured in cfg. With cfg.StrictOps it
// also rejects tokens that grant a bare verb (see StrictOps).
func NewVerifier(cfg config.AuthConfig) (TokenVerifier, error) {
	var (
		v   TokenVerifier
		err error
	)
	switch cfg.Verifier {
	case "paseto":
		v, err = NewPASETOVerifier(cfg.PASETO)
	case "jwt":
		v, err = NewJWTVerifier(cfg.JWT)
	default:
		return nil, fmt.Errorf("unknown verifier %q", cfg.Verifier)
	}
	if err != nil || !cfg.StrictOps {
		return v, err
	}
	return StrictOps(v), nil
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
	if h, ok := v.(*VerifierHolder); ok {
		v = h.Verifier()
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

type issueOptions struct{ subject string }

// WithSubject names the principal the agent acts for (claim sub). Without it,
// or with "", the subject is the agent.
func WithSubject(subject string) IssueOption {
	return func(o *issueOptions) { o.subject = subject }
}

// issueSubject is the sub claim for a token minted for agent with opts.
func issueSubject(agent string, opts []IssueOption) string {
	var o issueOptions
	for _, opt := range opts {
		opt(&o)
	}
	return subjectOr(o.subject, agent)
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
