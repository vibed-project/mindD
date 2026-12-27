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
	// TokenOnly, if set, opens a second gRPC listener, HTTP/JSON gateway or
	// both for callers that have no SVID, such as hiveD Cells. Off by default.
	TokenOnly *TokenOnlyConfig `koanf:"token_only"`
}

// TokenOnlyConfig is the token-only listener of a SPIFFE-mode mindD. It serves
// TLS without asking for a client certificate, so a caller needs no SVID, and
// every call there needs a capability token: an admin SVID gives nothing on
// it. The mTLS listeners keep refusing every peer without an allowed SVID.
type TokenOnlyConfig struct {
	// GRPCTCP is the address of the token-only gRPC listener, e.g.
	// "0.0.0.0:7778". Empty: none.
	GRPCTCP string `koanf:"grpc_tcp"`
	// HTTPAddr is the address of the token-only HTTP/JSON gateway, e.g.
	// "0.0.0.0:8081". Empty: none.
	HTTPAddr string `koanf:"http_addr"`
	// TLS names a server certificate and key to serve on these listeners,
	// for example one with a DNS name that callers without the trust bundle
	// can verify. Unset: mindD serves its X.509-SVID. A client CA is not
	// allowed: these listeners ask for no client certificate.
	TLS *TLSConfig `koanf:"tls"`
}

func (t *TokenOnlyConfig) validate(srv ServerConfig) error {
	if t == nil {
		return nil
	}
	if t.GRPCTCP == "" && t.HTTPAddr == "" {
		return errors.New("grpc_tcp or http_addr required")
	}
	taken := map[string]string{}
	for _, a := range []struct{ key, addr string }{
		{"server.grpc.tcp", srv.GRPC.TCP},
		{"server.http.addr", srv.HTTP.Addr},
		{"grpc_tcp", t.GRPCTCP},
		{"http_addr", t.HTTPAddr},
	} {
		if a.addr == "" {
			continue
		}
		if other, ok := taken[a.addr]; ok {
			return fmt.Errorf("%s is %q, the same address as %s: the token-only listener needs its own port", a.key, a.addr, other)
		}
		taken[a.addr] = a.key
	}
	if c := t.TLS; c != nil {
		switch {
		case c.ClientCAFile != "" || c.RequireClientCert:
			return errors.New("tls: client_ca_file and require_client_cert are not allowed: the token-only listener asks for no client certificate")
		case (c.CertFile == "") != (c.KeyFile == ""):
			return errors.New("tls: cert_file and key_file required together")
		}
	}
	return nil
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
	if err := s.TokenOnly.validate(srv); err != nil {
		return fmt.Errorf("token_only: %w", err)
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
