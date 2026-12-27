package config

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/testenv/spiffetest"
)

const valid = `
mindd:
  addr: "dns:///mindd:7777"
  token_env: MINDD_INGEST_TOKEN
  tls: { ca_file: "" }
state: { kv: ingest-state, lease: ingest-locks, audit: ingest-audit }
observability:
  logging: { level: info, format: json }
  metrics: { addr: ":9092" }
sources:
  - name: docs
    connector: fs
    options: { root: /data/docs }
    interval: 10m
    pipeline: { name: text, options: { chunk_chars: 1200 } }
    targets: { artifact: raw, semantic: knowledge, graph: entities }
    limits: { max_item_bytes: 1048576, workers: 2, lease_ttl: 45s }
`

func write(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "ingest.yaml")
	require.NoError(t, os.WriteFile(p, []byte(body), 0o600))
	return p
}

func TestLoadIngest(t *testing.T) {
	c, err := LoadIngest(write(t, valid))
	require.NoError(t, err)
	assert.Equal(t, "dns:///mindd:7777", c.Mindd.Addr)
	s, ok := c.Source("docs")
	require.True(t, ok)
	assert.Equal(t, 10*time.Minute, time.Duration(s.Interval))
	assert.Equal(t, 45*time.Second, time.Duration(s.Limits.LeaseTTL))
	assert.Equal(t, "/data/docs", s.Options["root"])
	assert.EqualValues(t, 1200, s.Pipeline.Options["chunk_chars"])
	_, ok = c.Source("nope")
	assert.False(t, ok)
}

func TestLoadIngest_Listen(t *testing.T) {
	c, err := LoadIngest(write(t, strings.Replace(valid, "sources:", "listen: { http: \":8082\", tls: { cert_file: /c.pem, key_file: /k.pem } }\nsources:", 1)))
	require.NoError(t, err)
	assert.Equal(t, IngestListen{HTTP: ":8082", TLS: ServerTLS{CertFile: "/c.pem", KeyFile: "/k.pem"}}, c.Listen)
}

func TestLoadIngest_Defaults(t *testing.T) {
	c, err := LoadIngest(write(t, strings.Replace(valid, "    interval: 10m\n", "", 1)))
	require.NoError(t, err)
	assert.Equal(t, 5*time.Minute, time.Duration(c.Sources[0].Interval))
}

func TestLoadIngest_Rejects(t *testing.T) {
	cases := map[string]struct{ from, to, want string }{
		"unknown field":      {"token_env: MINDD_INGEST_TOKEN", "token_env: MINDD_INGEST_TOKEN\n  tokn: x", "tokn"},
		"unknown source key": {"    connector: fs\n", "    connector: fs\n    schedul: 5m\n", "schedul"},
		"no token":           {"  token_env: MINDD_INGEST_TOKEN\n", "", "token_env or token_file"},
		"two tokens":         {"token_env: MINDD_INGEST_TOKEN", "token_env: A\n  token_file: /x", "choose one"},
		"insecure and ca":    {"tls: { ca_file: \"\" }", "tls: { ca_file: /ca.pem, insecure: true }", "ca_file and insecure"},
		"no address":         {`addr: "dns:///mindd:7777"`, `addr: ""`, "mindd.addr is required"},
		"missing state":      {"audit: ingest-audit", "audit: \"\"", "state.audit is required"},
		"bad name":           {"name: docs", "name: Docs!", "must match"},
		"bad duration":       {"interval: 10m", "interval: soon", "not a duration"},
		"bad on_delete":      {"    connector: fs\n", "    connector: fs\n    on_delete: shred\n", "on_delete"},
		"negative limit":     {"workers: 2", "workers: -1", "must not be negative"},
		"no semantic target": {"semantic: knowledge, ", "", "targets.artifact and targets.semantic"},
		"no connector":       {"    connector: fs\n", "", "connector is required"},
		"tls without key":    {"sources:", "listen: { http: \":8082\", tls: { cert_file: /c.pem } }\nsources:", "cert_file and key_file go together"},
		"tls without http":   {"sources:", "listen: { tls: { cert_file: /c.pem, key_file: /k.pem } }\nsources:", "listen.http is not"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			require.Contains(t, valid, tc.from, "the test's own edit must apply")
			_, err := LoadIngest(write(t, strings.Replace(valid, tc.from, tc.to, 1)))
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}

func TestLoadIngest_DuplicateSourceAndAllErrorsAtOnce(t *testing.T) {
	body := strings.Replace(valid, "sources:\n", "sources:\n  - { name: docs, connector: fs, pipeline: { name: text }, targets: { artifact: a, semantic: s } }\n", 1)
	body = strings.Replace(body, "audit: ingest-audit", `audit: ""`, 1)
	_, err := LoadIngest(write(t, body))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "used by another source")
	assert.Contains(t, err.Error(), "state.audit is required", "every problem is reported, not only the first")
}

func TestLoadIngest_NoSourcesAndMissingFile(t *testing.T) {
	_, err := LoadIngest(write(t, strings.Split(valid, "sources:")[0]))
	assert.ErrorContains(t, err, "at least one source")
	_, err = LoadIngest(filepath.Join(t.TempDir(), "missing.yaml"))
	assert.Error(t, err)
}

func TestMindd_Options(t *testing.T) {
	m := Mindd{Addr: "x:1", TokenEnv: "T", TLS: TLS{Insecure: true}, Timeout: Duration(time.Second)}
	opts, err := m.Options()
	require.NoError(t, err)
	assert.Len(t, opts, 3)

	m = Mindd{Addr: "x:1", TokenFile: "/t", TLS: TLS{CAFile: filepath.Join(t.TempDir(), "none.pem")}}
	_, err = m.Options()
	assert.ErrorContains(t, err, "ca_file")

	bad := write(t, "not a certificate")
	m.TLS.CAFile = bad
	_, err = m.Options()
	assert.ErrorContains(t, err, "holds no certificate")
}

func TestMindd_SPIFFE(t *testing.T) {
	m := Mindd{Addr: "x:1", TokenEnv: "T", TLS: TLS{SPIFFE: &SPIFFE{ServerID: "spiffe://example.org/mindd/prod"}}}
	require.NoError(t, m.Validate())
	_, err := m.Options()
	assert.ErrorContains(t, err, "use Connect", "Options cannot open the Workload API")

	m.TLS.SPIFFE.ServerID = "https://example.org/mindd"
	assert.ErrorContains(t, m.Validate(), "server_id")
	m.TLS.SPIFFE.ServerID = "spiffe://example.org/mindd/prod"
	m.TLS.Insecure = true
	assert.ErrorContains(t, m.Validate(), "do not apply with spiffe")

	// No Workload API at the socket: Connect fails and says why.
	m.TLS.Insecure = false
	m.TLS.SPIFFE.Socket = "unix://" + filepath.Join(t.TempDir(), "none.sock")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, _, err = m.Connect(ctx)
	assert.ErrorContains(t, err, "no SVID from the Workload API")

	// Without SPIFFE, Connect is Options with nothing to release.
	m = Mindd{Addr: "x:1", TokenEnv: "T", TLS: TLS{Insecure: true}}
	opts, release, err := m.Connect(context.Background())
	require.NoError(t, err)
	release()
	assert.Len(t, opts, 2)
}

func TestMindd_SPIFFEConnect(t *testing.T) {
	ca := spiffetest.NewCA(t, "example.org")
	api := spiffetest.StartWorkloadAPI(t, ca.SVID(t, "/mindd-context/test", time.Now().Add(time.Hour)), ca.Bundle())
	m := Mindd{Addr: "x:1", TLS: TLS{SPIFFE: &SPIFFE{Socket: api.Addr, ServerID: "spiffe://example.org/mindd/prod"}}}
	require.NoError(t, m.validate(false))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	opts, release, err := m.Connect(ctx)
	require.NoError(t, err)
	defer release()
	assert.Len(t, opts, 1, "the SPIFFE transport; no token source")
}
