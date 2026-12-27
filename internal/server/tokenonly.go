package server

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffetls/tlsconfig"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/test/bufconn"
)

// Listener names the access log gives calls that came through a token-only
// listener (the "listener" field). Calls through the other listeners carry
// no such field, as before.
const (
	ListenerTokenOnlyGRPC = "token-only-grpc" //nolint:gosec // a listener name, not a credential
	ListenerTokenOnlyHTTP = "token-only-http" //nolint:gosec // a listener name, not a credential
)

// SecurityTokenOnly is the "security" of a token-only listener's log line:
// TLS, no client certificate, a capability token on every call.
const SecurityTokenOnly = "tls-token-only"

// markedListener tags every connection it accepts with the listener's name,
// so that peerTLSCreds can tell a call from a token-only listener apart.
type markedListener struct {
	net.Listener
	name string
}

type markedConn struct {
	net.Conn
	name string
}

func (l markedListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &markedConn{Conn: c, name: l.name}, nil
}

// tokenOnlyTLSInfo is the AuthInfo of a call on the token-only gRPC
// listener. It is deliberately not a credentials.TLSInfo, so code that looks
// for a peer certificate finds none.
type tokenOnlyTLSInfo struct {
	credentials.CommonAuthInfo
	listener string
}

func (tokenOnlyTLSInfo) AuthType() string { return "tls" }

// Listener names the token-only listener the call came through.
func (i tokenOnlyTLSInfo) Listener() string { return i.listener }

// tokenOnlyPlainInfo is the AuthInfo of a call from the token-only HTTP/JSON
// gateway, which reaches the gRPC server in process.
type tokenOnlyPlainInfo struct {
	credentials.CommonAuthInfo
	listener string
}

func (tokenOnlyPlainInfo) AuthType() string { return "insecure" }

func (i tokenOnlyPlainInfo) Listener() string { return i.listener }

// tokenOnlyListener returns the name of the token-only listener a call came
// through, or "" for any other listener.
func tokenOnlyListener(ctx context.Context) string {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return ""
	}
	if l, ok := p.AuthInfo.(interface{ Listener() string }); ok {
		return l.Listener()
	}
	return ""
}

// TokenOnlyTLS returns the tls.Config of a token-only listener: the
// certificate files in cfg.TLS when set, else mindD's current X.509-SVID. It
// never asks for a client certificate.
func TokenOnlyTLS(s *SPIFFE, protos []string, log *slog.Logger) (*tls.Config, error) {
	if s == nil || s.TokenOnly == nil {
		return nil, errors.New("token-only listener: server.spiffe.token_only is not set")
	}
	var c *tls.Config
	if TLSOn(s.TokenOnly.TLS) {
		if s.TokenOnly.TLS.ClientCAFile != "" || s.TokenOnly.TLS.RequireClientCert {
			return nil, errors.New("token-only listener: a client CA is not allowed")
		}
		files, err := newCertFiles(s.TokenOnly.TLS, log)
		if err != nil {
			return nil, fmt.Errorf("token-only listener: %w", err)
		}
		c = files.serverConfig(protos)
	} else {
		c = tlsconfig.TLSServerConfig(s.SVID)
		c.MinVersion = tls.VersionTLS13
		c.NextProtos = protos
	}
	c.ClientAuth = tls.NoClientCert
	return c, nil
}

// startTokenOnly opens the token-only gRPC listener when it is configured.
func (s *Server) startTokenOnly() (net.Listener, error) {
	t := s.spiffe.TokenOnly
	tc, err := TokenOnlyTLS(s.spiffe, []string{"h2"}, s.log)
	if err != nil {
		return nil, err
	}
	lis, err := net.Listen("tcp", t.GRPCTCP)
	if err != nil {
		return nil, fmt.Errorf("listen tcp %s (token-only): %w", t.GRPCTCP, err)
	}
	lis = tls.NewListener(markedListener{Listener: lis, name: ListenerTokenOnlyGRPC}, tc)
	s.listeners = append(s.listeners, lis)
	s.log.Info(
		"listening",
		slog.String("transport", "tcp"),
		slog.String("purpose", "token-only"),
		slog.String("addr", t.GRPCTCP),
		slog.String("security", SecurityTokenOnly),
	)
	return lis, nil
}

// inProcessTokenOnly is InProcess for the token-only HTTP/JSON gateway: its
// calls reach the gRPC server marked as coming from that gateway.
func (s *Server) inProcessTokenOnly() func(context.Context, string) (net.Conn, error) {
	lis := bufconn.Listen(1 << 20)
	_ = s.ServeListener(markedListener{Listener: lis, name: ListenerTokenOnlyHTTP})
	return func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }
}

// TokenOnlyGateway returns the token-only HTTP/JSON gateway, ready for
// ListenAndServeTLS("", ""), or nil when server.spiffe.token_only.http_addr
// is not set. It reaches the gRPC server in process, so its calls pass the
// same interceptors as every other call.
func (s *Server) TokenOnlyGateway(ctx context.Context) (*http.Server, error) {
	if s.spiffe == nil || s.spiffe.TokenOnly == nil || s.spiffe.TokenOnly.HTTPAddr == "" {
		return nil, nil
	}
	tc, err := TokenOnlyTLS(s.spiffe, []string{"h2", "http/1.1"}, s.log)
	if err != nil {
		return nil, err
	}
	mux, err := NewHTTPGateway(ctx, "passthrough:///token-only", grpc.WithContextDialer(s.inProcessTokenOnly()))
	if err != nil {
		return nil, fmt.Errorf("token-only http gateway: %w", err)
	}
	addr := s.spiffe.TokenOnly.HTTPAddr
	s.log.Info(
		"listening",
		slog.String("transport", "http"),
		slog.String("purpose", "token-only gateway"),
		slog.String("addr", addr),
		slog.String("security", SecurityTokenOnly),
	)
	return &http.Server{Addr: addr, Handler: mux, TLSConfig: tc, ReadHeaderTimeout: 5 * time.Second}, nil
}

// tokenOnlyOn reports whether a token-only gRPC listener is configured.
func (s *Server) tokenOnlyOn() bool {
	return s.spiffe != nil && s.spiffe.TokenOnly != nil && s.spiffe.TokenOnly.GRPCTCP != ""
}
