package config

import (
	"fmt"
	"sort"
	"strings"
)

// SharedTenancy reports why this configuration trusts tokens for more than one
// tenant, or "" when nothing in it says so. It looks at auth.issuers: an
// issuer that may assert a tenant pattern ("*" or a prefix with a trailing
// "*"), or issuers that between them name more than one tenant.
//
// The built-in issuer (auth.paseto, auth.jwt) can sign a token for any tenant,
// but whether it does is not in the configuration; the auth interceptor warns
// when such tokens for a second tenant arrive (see auth.WatchTenants).
func (c *Config) SharedTenancy() string {
	named := map[string]bool{}
	for _, iss := range c.Auth.Issuers {
		for _, t := range iss.Tenants {
			if strings.HasSuffix(t, "*") {
				return fmt.Sprintf("auth.issuers %q may assert any tenant matching %q", iss.Name, t)
			}
			named[t] = true
		}
	}
	if len(named) < 2 {
		return ""
	}
	names := make([]string, 0, len(named))
	for t := range named {
		names = append(names, t)
	}
	sort.Strings(names)
	return fmt.Sprintf("auth.issuers name %d tenants (%s)", len(names), strings.Join(names, ", "))
}

// CheckTenancy applies tenant_isolation_required. It returns an error when the
// configuration trusts several tenants, tenant_isolation is off and the flag
// is on; otherwise the reason to warn about, or "".
func (c *Config) CheckTenancy() (warning string, err error) {
	if c.TenantIsolation {
		return "", nil
	}
	why := c.SharedTenancy()
	if why == "" {
		return "", nil
	}
	if c.TenantIsolationRequired {
		return "", fmt.Errorf("tenant_isolation is off but %s: tenants would share one store. "+
			"Set tenant_isolation: true before the first write, or turn off tenant_isolation_required", why)
	}
	return why, nil
}
