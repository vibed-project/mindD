package server

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"path"
	"strings"

	"github.com/spiffe/go-spiffe/v2/bundle/x509bundle"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"github.com/spiffe/go-spiffe/v2/spiffetls/tlsconfig"
	"github.com/spiffe/go-spiffe/v2/svid/x509svid"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"

	"github.com/vibed-project/mindD/internal/auth"
	"github.com/vibed-project/mindD/internal/config"
)

// SPIFFE serves the TCP listeners over mTLS with X.509-SVIDs and names the
// peers that may connect. An SVID identifies the calling service, not a
// tenant or a Run: data still needs a capability token. Only the peers in
// Admins may call the Admin service with their SVID alone.
type SPIFFE struct {
	// SVID and Bundle are usually one workloadapi.X509Source, which rotates
	// both as the Workload API delivers them.
	SVID   x509svid.Source
	Bundle x509bundle.Source
	// TrustDomain is the only trust domain peers may come from.
	TrustDomain spiffeid.TrustDomain
	// AllowedPeers and Admins are SPIFFE IDs; "*" in a pattern matches one
	// path segment (path.Match).
	AllowedPeers []string
	Admins       []string
	// TokenOnly, if set, adds listeners for callers without an SVID: TLS
	// with no client certificate, a capability token on every call, and no
	// admin access by SVID.
	TokenOnly *config.TokenOnlyConfig
}

// SPIFFEIssuer is the issuer a capability derived from an admin SVID names.
const SPIFFEIssuer = "spiffe"

func matchAny(patterns []string, id spiffeid.ID) bool {
	s := id.String()
	for _, p := range patterns {
		if ok, _ := path.Match(p, s); ok {
			return true
		}
	}
	return false
}

// authorizer admits a verified SVID from the trust domain whose ID matches
// AllowedPeers.
func (s *SPIFFE) authorizer() tlsconfig.Authorizer {
	return func(id spiffeid.ID, _ [][]*x509.Certificate) error {
		if !id.MemberOf(s.TrustDomain) {
			return fmt.Errorf("peer %s is not in trust domain %s", id, s.TrustDomain)
		}
		if !matchAny(s.AllowedPeers, id) {
			return fmt.Errorf("peer %s is not in spiffe.allowed_peers", id)
		}
		return nil
	}
}

// serverTLS is the listener's tls.Config: the current SVID, and a client SVID
// required, verified against the bundle and authorized.
func (s *SPIFFE) serverTLS(protos []string) *tls.Config {
	c := tlsconfig.MTLSServerConfig(s.SVID, s.Bundle, s.authorizer())
	c.MinVersion = tls.VersionTLS13
	c.NextProtos = protos
	return c
}

// SPIFFEHTTPTLS returns the tls.Config of the HTTP/JSON gateway under SPIFFE.
func SPIFFEHTTPTLS(s *SPIFFE) *tls.Config { return s.serverTLS([]string{"h2", "http/1.1"}) }

// peerID returns the SPIFFE ID of the verified client certificate on ctx.
func peerID(ctx context.Context) (spiffeid.ID, *tls.ConnectionState, bool) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return spiffeid.ID{}, nil, false
	}
	info, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(info.State.PeerCertificates) == 0 {
		return spiffeid.ID{}, nil, false
	}
	id, err := x509svid.IDFromCert(info.State.PeerCertificates[0])
	if err != nil {
		return spiffeid.ID{}, nil, false
	}
	return id, &info.State, true
}

// adminCapability is the capability of a call to the Admin service that
// carries no token, when its peer's SVID matches Admins: admin.inspect and
// nothing else, until the certificate expires. Every other call, and every
// call with a token, is decided by the token as before.
func (s *SPIFFE) adminCapability(ctx context.Context, method string) *auth.Capability {
	if !strings.HasPrefix(method, "/mindd.admin.v1.Admin/") || len(s.Admins) == 0 {
		return nil
	}
	// A token-only listener asks for no client certificate, so its calls
	// have no SVID; say so here as well, so that it stays true.
	if tokenOnlyListener(ctx) != "" {
		return nil
	}
	id, st, ok := peerID(ctx)
	if !ok || !id.MemberOf(s.TrustDomain) || !matchAny(s.Admins, id) {
		return nil
	}
	leaf := st.PeerCertificates[0]
	return &auth.Capability{
		Scope: auth.Scope{
			Agent: id.String(), NamespacePattern: []string{"*"}, AllowedOps: []string{string(auth.OpAdminInspect)},
		},
		IssuedAt: leaf.NotBefore, ExpiresAt: leaf.NotAfter,
		Subject: id.String(), Issuer: SPIFFEIssuer,
	}
}

// peerTLSCreds lets gRPC see the TLS state of connections that the TCP
// listener has already wrapped in TLS, so the peer's SVID reaches the call's
// context. Other connections (UDS, in process) pass through as insecure, as
// they do without SPIFFE.
type peerTLSCreds struct{}

type plainInfo struct{ credentials.CommonAuthInfo }

func (plainInfo) AuthType() string { return "insecure" }

func (peerTLSCreds) ServerHandshake(c net.Conn) (net.Conn, credentials.AuthInfo, error) {
	tc, ok := c.(*tls.Conn)
	if !ok {
		if m, ok := c.(*markedConn); ok {
			return c, tokenOnlyPlainInfo{credentials.CommonAuthInfo{SecurityLevel: credentials.NoSecurity}, m.name}, nil
		}
		return c, plainInfo{credentials.CommonAuthInfo{SecurityLevel: credentials.NoSecurity}}, nil
	}
	if err := tc.Handshake(); err != nil {
		return nil, nil, err
	}
	if m, ok := tc.NetConn().(*markedConn); ok {
		return tc, tokenOnlyTLSInfo{credentials.CommonAuthInfo{SecurityLevel: credentials.PrivacyAndIntegrity}, m.name}, nil
	}
	return tc, credentials.TLSInfo{
		State:          tc.ConnectionState(),
		CommonAuthInfo: credentials.CommonAuthInfo{SecurityLevel: credentials.PrivacyAndIntegrity},
	}, nil
}

func (peerTLSCreds) ClientHandshake(context.Context, string, net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return nil, nil, errors.New("server-side credentials")
}

func (peerTLSCreds) Info() credentials.ProtocolInfo {
	return credentials.ProtocolInfo{SecurityProtocol: "tls"}
}

func (peerTLSCreds) Clone() credentials.TransportCredentials { return peerTLSCreds{} }

func (peerTLSCreds) OverrideServerName(string) error { return nil } //nolint:staticcheck // required by the interface
