package server

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/vibed-project/mindD/internal/config"
)

// recheck is how often the files are looked at again, at most.
const recheck = time.Second

// certFiles serves the certificate, key and client CA named in a TLSConfig and
// reads them again when they change, so a rotated certificate (cert-manager,
// a renewed Secret) is served without a restart. A change that does not load,
// such as a certificate written before its key, keeps the last good pair and
// is tried again on the next check.
type certFiles struct {
	cfg config.TLSConfig
	log *slog.Logger
	now func() time.Time

	mu      sync.Mutex
	cert    *tls.Certificate
	pool    *x509.CertPool
	stamp   string
	checked time.Time
}

func newCertFiles(cfg *config.TLSConfig, log *slog.Logger) (*certFiles, error) {
	if cfg.CertFile == "" || cfg.KeyFile == "" {
		return nil, errors.New("tls: cert_file and key_file required")
	}
	c := &certFiles{cfg: *cfg, log: log, now: time.Now}
	stamp, err := c.fileStamp()
	if err != nil {
		return nil, err
	}
	if err := c.load(stamp); err != nil {
		return nil, err
	}
	return c, nil
}

// fileStamp identifies the files' current contents by size and mtime.
func (c *certFiles) fileStamp() (string, error) {
	var s string
	for _, p := range []string{c.cfg.CertFile, c.cfg.KeyFile, c.cfg.ClientCAFile} {
		if p == "" {
			continue
		}
		fi, err := os.Stat(p)
		if err != nil {
			return "", fmt.Errorf("tls: %w", err)
		}
		s += fmt.Sprintf("%s:%d:%d;", p, fi.Size(), fi.ModTime().UnixNano())
	}
	return s, nil
}

func (c *certFiles) load(stamp string) error {
	cert, err := tls.LoadX509KeyPair(c.cfg.CertFile, c.cfg.KeyFile)
	if err != nil {
		return fmt.Errorf("load keypair: %w", err)
	}
	var pool *x509.CertPool
	if c.cfg.ClientCAFile != "" {
		caPEM, err := os.ReadFile(c.cfg.ClientCAFile)
		if err != nil {
			return fmt.Errorf("read client_ca_file: %w", err)
		}
		pool = x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return errors.New("client_ca_file: no PEM blocks parsed")
		}
	}
	c.cert, c.pool, c.stamp = &cert, pool, stamp
	return nil
}

// current returns the certificate and client CA pool to use now.
func (c *certFiles) current() (*tls.Certificate, *x509.CertPool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if now := c.now(); now.Sub(c.checked) >= recheck {
		c.checked = now
		stamp, err := c.fileStamp()
		if err == nil && stamp != c.stamp {
			err = c.load(stamp)
			if err == nil && c.log != nil {
				c.log.Info("tls certificate reloaded", slog.String("cert_file", c.cfg.CertFile))
			}
		}
		if err != nil && c.log != nil {
			c.log.Warn("tls certificate not reloaded; serving the previous one",
				slog.String("cert_file", c.cfg.CertFile), slog.String("err", err.Error()))
		}
	}
	return c.cert, c.pool
}

// serverConfig returns a tls.Config that hands out the current files on
// every handshake. TLS 1.3 only; protos are the ALPN protocols offered.
func (c *certFiles) serverConfig(protos []string) *tls.Config {
	conn := func() *tls.Config {
		cert, pool := c.current()
		out := &tls.Config{
			Certificates: []tls.Certificate{*cert},
			MinVersion:   tls.VersionTLS13,
			NextProtos:   protos,
		}
		if pool != nil {
			out.ClientCAs = pool
			out.ClientAuth = tls.VerifyClientCertIfGiven
			if c.cfg.RequireClientCert {
				out.ClientAuth = tls.RequireAndVerifyClientCert
			}
		}
		return out
	}
	return &tls.Config{
		MinVersion: tls.VersionTLS13,
		NextProtos: protos,
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			return conn(), nil
		},
		// Set too, so that code checking for a certificate source finds one.
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			cert, _ := c.current()
			return cert, nil
		},
	}
}

// TLSMode names the security of a listener for its log line.
func TLSMode(cfg *config.TLSConfig) string {
	switch {
	case !TLSOn(cfg):
		return "plaintext"
	case cfg.ClientCAFile != "":
		return "mtls"
	default:
		return "tls"
	}
}

// TLSOn reports whether cfg turns TLS on.
func TLSOn(cfg *config.TLSConfig) bool { return cfg != nil && cfg.CertFile != "" }

// HTTPTLS returns the tls.Config of the HTTP/JSON gateway: the same settings
// and reloading as the gRPC listener, offering HTTP/2 and HTTP/1.1.
func HTTPTLS(cfg *config.TLSConfig, log *slog.Logger) (*tls.Config, error) {
	files, err := newCertFiles(cfg, log)
	if err != nil {
		return nil, err
	}
	return files.serverConfig([]string{"h2", "http/1.1"}), nil
}
