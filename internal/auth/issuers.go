package auth

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/vibed-project/mindD/internal/config"
)

// issuersVerifier accepts tokens of the built-in issuer and of every
// configured one. Each issuer's verifier checks the signature against that
// issuer's keys and the iss claim against its name, so a key only ever speaks
// for the issuer it is configured under.
type issuersVerifier struct {
	builtin TokenVerifier
	issuers []limitedIssuer
}

// limitedIssuer is a configured issuer with the limits on its tokens.
type limitedIssuer struct {
	keyedVerifier
	tenants []string
	maxTTL  time.Duration
}

func newIssuersVerifier(builtin keyedVerifier, cfgs []config.IssuerConfig) (*issuersVerifier, error) {
	out := &issuersVerifier{builtin: builtin}
	// A key under two issuers would let its holder choose whose limits apply.
	owner := map[string]string{}
	for _, id := range builtin.keyIDs() {
		owner[id] = tokenIssuer
	}
	for _, c := range cfgs {
		var (
			v   keyedVerifier
			err error
		)
		switch {
		case c.PASETO != nil:
			v, err = newPASETOVerifier(c.Name, c.Audience, *c.PASETO)
		case c.JWT != nil:
			v, err = newJWTVerifier(c.Name, c.Audience, *c.JWT)
		default:
			err = fmt.Errorf("no keys")
		}
		if err != nil {
			return nil, fmt.Errorf("issuer %q: %w", c.Name, err)
		}
		for _, id := range v.keyIDs() {
			if other, taken := owner[id]; taken && other != c.Name {
				return nil, fmt.Errorf("issuers %q and %q share a key: each issuer needs its own", other, c.Name)
			}
			owner[id] = c.Name
		}
		out.issuers = append(out.issuers, limitedIssuer{keyedVerifier: v, tenants: c.Tenants, maxTTL: c.MaxTTL})
	}
	return out, nil
}

func (v *issuersVerifier) Verify(ctx context.Context, token string) (*Capability, error) {
	c, err := v.builtin.Verify(ctx, token)
	if err == nil {
		return c, nil
	}
	reasons := []string{err.Error()}
	for _, iss := range v.issuers {
		c, err := iss.Verify(ctx, token)
		if err != nil {
			if !slices.Contains(reasons, err.Error()) {
				reasons = append(reasons, err.Error())
			}
			continue
		}
		// The token is this issuer's: no other one can accept it.
		if err := iss.check(c, time.Now()); err != nil {
			return nil, err
		}
		return c, nil
	}
	return nil, authErr("no trusted issuer accepts the token: %s", strings.Join(reasons, "; "))
}

// clockSkew is how far an issuer's clock may run ahead of this server's.
const clockSkew = time.Minute

// check holds a verified token to the issuer's limits.
func (i limitedIssuer) check(c *Capability, now time.Time) error {
	if !slices.ContainsFunc(i.tenants, func(p string) bool { return matchNamespace(p, c.Scope.Tenant) }) {
		return authErr("issuer %q may not assert tenant %q", c.Issuer, c.Scope.Tenant)
	}
	if c.IssuedAt.IsZero() || c.ExpiresAt.IsZero() {
		return authErr("issuer %q: tokens need iat and exp, its max_ttl is %s", c.Issuer, i.maxTTL)
	}
	// The second bound catches an iat in the future, which would make a long
	// lifetime look short.
	if c.ExpiresAt.Sub(c.IssuedAt) > i.maxTTL || c.ExpiresAt.Sub(now) > i.maxTTL+clockSkew {
		return authErr("issuer %q: token lifetime is over its max_ttl %s", c.Issuer, i.maxTTL)
	}
	return nil
}
