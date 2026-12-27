// Package config reads the configuration of the context plane's binaries.
//
// It is strict: an unknown field is an error, so a misspelled key cannot
// silently leave a setting at its default. Secrets never appear in the file;
// it names the environment variable or file that holds them.
package config

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"github.com/spiffe/go-spiffe/v2/spiffetls/tlsconfig"
	"github.com/spiffe/go-spiffe/v2/workloadapi"

	"github.com/vibed-project/mindD/pkg/client"
)

// Duration is a time.Duration that reads as "30s" or "5m" in YAML.
type Duration time.Duration

// UnmarshalYAML implements yaml.Unmarshaler.
func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	var s string
	if err := n.Decode(&s); err != nil {
		return err
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("line %d: %q is not a duration like 30s or 5m", n.Line, s)
	}
	*d = Duration(v)
	return nil
}

// Mindd says how to reach the mindd server and with what credential.
type Mindd struct {
	// Addr is a gRPC target, for example "dns:///mindd:7777".
	Addr string `yaml:"addr"`
	// TokenEnv names the environment variable holding the capability token.
	TokenEnv string `yaml:"token_env"`
	// TokenFile is a file holding the token. It is read again on every call, so
	// a rotated token takes effect without a restart. Set exactly one of
	// TokenEnv and TokenFile.
	TokenFile string `yaml:"token_file"`
	TLS       TLS    `yaml:"tls"`
	// Timeout is the default deadline of a call. Zero means none.
	Timeout Duration `yaml:"timeout"`
}

// TLS configures the transport. The default is TLS with the system's roots.
type TLS struct {
	// CAFile is a PEM bundle that signed the server's certificate.
	CAFile string `yaml:"ca_file"`
	// Insecure turns TLS off. For local development.
	Insecure bool `yaml:"insecure"`
	// SPIFFE connects over mTLS with this process's X.509-SVID from the
	// SPIFFE Workload API, for a mindd that serves with server.spiffe.
	SPIFFE *SPIFFE `yaml:"spiffe"`
}

// SPIFFE is the client side of SPIFFE mTLS.
type SPIFFE struct {
	// Socket is the Workload API address. Empty means SPIFFE_ENDPOINT_SOCKET.
	Socket string `yaml:"socket"`
	// ServerID is the SPIFFE ID mindd must present, e.g.
	// "spiffe://example.org/mindd/prod". Required.
	ServerID string `yaml:"server_id"`
}

// Validate reports a connection that cannot work.
func (m Mindd) Validate() error { return m.validate(true) }

// validate checks the connection; a token source is required only when the
// binary calls mindd with a token of its own.
func (m Mindd) validate(ownToken bool) error {
	var errs []error
	if m.Addr == "" {
		errs = append(errs, errors.New("mindd.addr is required"))
	}
	switch {
	case !ownToken:
	case m.TokenEnv == "" && m.TokenFile == "":
		errs = append(errs, errors.New("mindd needs token_env or token_file"))
	case m.TokenEnv != "" && m.TokenFile != "":
		errs = append(errs, errors.New("mindd.token_env and mindd.token_file are both set; choose one"))
	}
	if m.TLS.Insecure && m.TLS.CAFile != "" {
		errs = append(errs, errors.New("mindd.tls: ca_file and insecure are both set; choose one"))
	}
	if s := m.TLS.SPIFFE; s != nil {
		if m.TLS.Insecure || m.TLS.CAFile != "" {
			errs = append(errs, errors.New("mindd.tls.spiffe: ca_file and insecure do not apply with spiffe; remove them"))
		}
		if _, err := spiffeid.FromString(s.ServerID); err != nil {
			errs = append(errs, fmt.Errorf("mindd.tls.spiffe.server_id: %w", err))
		}
	}
	if m.Timeout < 0 {
		errs = append(errs, errors.New("mindd.timeout must not be negative"))
	}
	return errors.Join(errs...)
}

// Options turns the connection into client options. It reads the CA file but
// not the token, which is read on use. Without token_env and token_file the
// client has no token source: every call must carry its own. With
// tls.spiffe, use Connect.
func (m Mindd) Options() ([]client.Option, error) {
	if m.TLS.SPIFFE != nil {
		return nil, errors.New("mindd.tls.spiffe needs the Workload API: use Connect")
	}
	return m.options(nil)
}

// Connect is Options, and with tls.spiffe also connects to the SPIFFE Workload
// API and waits for this process's first SVID. release closes that
// connection; call it after the client is closed.
func (m Mindd) Connect(ctx context.Context) (opts []client.Option, release func(), err error) {
	s := m.TLS.SPIFFE
	if s == nil {
		opts, err = m.options(nil)
		return opts, func() {}, err
	}
	id, err := spiffeid.FromString(s.ServerID)
	if err != nil {
		return nil, nil, fmt.Errorf("mindd.tls.spiffe.server_id: %w", err)
	}
	var wopts []workloadapi.ClientOption
	if s.Socket != "" {
		wopts = append(wopts, workloadapi.WithAddr(s.Socket))
	}
	wctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	src, err := workloadapi.NewX509Source(wctx, workloadapi.WithClientOptions(wopts...))
	if err != nil {
		return nil, nil, fmt.Errorf("mindd.tls.spiffe: no SVID from the Workload API: %w", err)
	}
	tc := tlsconfig.MTLSClientConfig(src, src, tlsconfig.AuthorizeID(id))
	tc.MinVersion = tls.VersionTLS13
	opts, err = m.options(tc)
	if err != nil {
		_ = src.Close()
		return nil, nil, err
	}
	return opts, func() { _ = src.Close() }, nil
}

func (m Mindd) options(spiffeTLS *tls.Config) ([]client.Option, error) {
	var opts []client.Option
	switch {
	case spiffeTLS != nil:
		opts = append(opts, client.WithTLS(spiffeTLS))
	case m.TLS.Insecure:
		opts = append(opts, client.WithInsecure())
	case m.TLS.CAFile != "":
		pem, err := os.ReadFile(m.TLS.CAFile)
		if err != nil {
			return nil, fmt.Errorf("mindd.tls.ca_file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("mindd.tls.ca_file %s holds no certificate", m.TLS.CAFile)
		}
		opts = append(opts, client.WithTLS(&tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}))
	default:
		opts = append(opts, client.WithTLS(nil))
	}
	switch {
	case m.TokenEnv != "":
		opts = append(opts, client.WithTokenSource(client.EnvToken(m.TokenEnv)))
	case m.TokenFile != "":
		opts = append(opts, client.WithTokenSource(client.FileToken(m.TokenFile)))
	}
	if m.Timeout > 0 {
		opts = append(opts, client.WithDefaultTimeout(time.Duration(m.Timeout)))
	}
	return opts, nil
}

// Observability configures logs and metrics.
type Observability struct {
	Logging Logging `yaml:"logging"`
	Metrics Metrics `yaml:"metrics"`
}

// Logging is the log level ("debug", "info", "warn", "error") and format
// ("json" or "text"). Both have defaults.
type Logging struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

// Metrics serves Prometheus metrics at Addr. An empty Addr turns them off.
type Metrics struct {
	Addr string `yaml:"addr"`
	Path string `yaml:"path"`
}

// decode reads strict YAML into v.
func decode(data []byte, v any) error {
	dec := yaml.NewDecoder(strings.NewReader(string(data)))
	dec.KnownFields(true)
	if err := dec.Decode(v); err != nil {
		return err
	}
	return nil
}
