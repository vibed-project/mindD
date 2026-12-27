package config

import (
	"errors"
	"fmt"
	"path"
	"strings"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// SPIFFEConfig turns on workload identity with SPIFFE. mindD takes its
// X.509-SVID and trust bundle from the Workload API, rotating them as they
// arrive, serves the gRPC TCP listener and the HTTP/JSON gateway over mTLS,
// and admits only the peers in AllowedPeers. An SVID identifies the calling
// service, not a tenant or a Run: every data call still needs a capability
// token.
type SPIFFEConfig struct {
	// TrustDomain is the trust domain peers must belong to, e.g.
	// "example.org". Required.
	TrustDomain string `koanf:"trust_domain"`
	// Socket is the Workload API address, e.g.
	// "unix:///run/spire/agent/public/api.sock". Empty means the
	// SPIFFE_ENDPOINT_SOCKET environment variable.
	Socket string `koanf:"socket"`
	// AllowedPeers are the SPIFFE IDs that may connect. "*" matches one path
	// segment: "spiffe://example.org/hived/*/keeper". Required.
	AllowedPeers []string `koanf:"allowed_peers"`
	// Admins are SPIFFE IDs, in the same form, that may call the Admin
	// service (admin.inspect) without a token. Empty means none.
	Admins []string `koanf:"admins"`
}

func (s *SPIFFEConfig) validate(srv ServerConfig) error {
	if s == nil {
		return nil
	}
	td, err := spiffeid.TrustDomainFromString(s.TrustDomain)
	if err != nil {
		return fmt.Errorf("trust_domain: %w", err)
	}
	if len(s.AllowedPeers) == 0 {
		return errors.New("allowed_peers required: the SPIFFE IDs that may connect")
	}
	if err := spiffePatterns(td, s.AllowedPeers); err != nil {
		return fmt.Errorf("allowed_peers: %w", err)
	}
	if err := spiffePatterns(td, s.Admins); err != nil {
		return fmt.Errorf("admins: %w", err)
	}
	if srv.GRPC.TLS != nil && srv.GRPC.TLS.CertFile != "" {
		return errors.New("server.grpc.tls is set too: SPIFFE serves the gRPC listener with its SVID; remove one")
	}
	if srv.HTTP.TLS != nil && srv.HTTP.TLS.CertFile != "" {
		return errors.New("server.http.tls is set too: SPIFFE serves the gateway with its SVID; remove one")
	}
	return nil
}

func spiffePatterns(td spiffeid.TrustDomain, patterns []string) error {
	prefix := td.IDString() + "/"
	for _, p := range patterns {
		if !strings.HasPrefix(p, prefix) {
			return fmt.Errorf("%q is not a SPIFFE ID in trust domain %s", p, td)
		}
		if _, err := path.Match(p, ""); err != nil {
			return fmt.Errorf("%q: %w", p, err)
		}
	}
	return nil
}
