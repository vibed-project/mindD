package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
	"github.com/vibed-project/mindD/internal/ingest"
	"github.com/vibed-project/mindD/internal/testenv"
)

// listing is a connector over a fixed set of texts. Its cursor says whether
// they have been offered.
type listing struct{ texts map[string]string }

func (l listing) Discover(_ context.Context, cursor string, yield func(ingest.Item) error) (string, error) {
	if cursor == "done" {
		return cursor, nil
	}
	for _, id := range []string{"a.txt", "b.txt"} {
		if err := yield(ingest.Item{ID: id, Rev: "r1", URI: "mem://" + id, ContentType: "text/plain"}); err != nil {
			return "", err
		}
	}
	return "done", nil
}

func (l listing) Fetch(_ context.Context, it ingest.Item) (io.ReadCloser, error) {
	return io.NopCloser(strings.NewReader(l.texts[it.ID])), nil
}

type lines struct{}

func (lines) Extract(_ context.Context, _ ingest.Item, r io.Reader) (ingest.Document, error) {
	b, _ := io.ReadAll(r)
	var d ingest.Document
	for _, l := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		d.Blocks = append(d.Blocks, ingest.Block{Kind: "line", Text: l})
	}
	return d, nil
}

func (lines) Shape(_ context.Context, _ ingest.Item, d ingest.Document) (ingest.Batch, error) {
	var b ingest.Batch
	for _, bl := range d.Blocks {
		b.Records = append(b.Records, &semanticv1.Record{Content: bl.Text})
	}
	return b, nil
}

var once sync.Once

func register() {
	once.Do(func() {
		ingest.RegisterConnector("listing", func(_ context.Context, o map[string]any) (ingest.Connector, error) {
			if _, bad := o["nope"]; bad {
				return nil, fmt.Errorf("unknown option nope")
			}
			return listing{texts: map[string]string{"a.txt": "first line\nsecond line", "b.txt": "only line"}}, nil
		})
		ingest.RegisterPipeline("lines", func(map[string]any) (ingest.Pipeline, error) {
			return ingest.Pipeline{Extractor: lines{}, Shaper: lines{}, Version: "1"}, nil
		})
	})
}

type fixture struct {
	srv  *testenv.Env
	cfg  string
	out  *bytes.Buffer
	errw *bytes.Buffer
}

// newFixture starts a server and writes an ingest.yaml pointing at it.
func newFixture(t *testing.T, mutate func(string) string) *fixture {
	t.Helper()
	register()
	srv := testenv.New(t)
	t.Setenv("TEST_INGEST_TOKEN", srv.Token(testenv.IngestScope()))
	body := fmt.Sprintf(`
mindd:
  addr: %q
  token_env: TEST_INGEST_TOKEN
  tls: { insecure: true }
state: { kv: state, lease: locks, audit: audit }
observability:
  logging: { level: error, format: json }
sources:
  - name: docs
    connector: listing
    interval: 50ms
    pipeline: { name: lines }
    targets: { artifact: raw, semantic: docs, graph: knowledge }
`, srv.Addr)
	if mutate != nil {
		body = mutate(body)
	}
	path := filepath.Join(t.TempDir(), "ingest.yaml")
	require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
	return &fixture{srv: srv, cfg: path, out: &bytes.Buffer{}, errw: &bytes.Buffer{}}
}

func (f *fixture) run(t *testing.T, args ...string) int {
	t.Helper()
	f.out.Reset()
	f.errw.Reset()
	return run(t.Context(), args, f.out, f.errw)
}

func (f *fixture) records(t *testing.T) int {
	t.Helper()
	c := f.srv.Client(testenv.AdminScope())
	n := 0
	for _, err := range c.ScanRecords(t.Context(), &semanticv1.ScanRequest{Namespace: "docs"}) {
		require.NoError(t, err)
		n++
	}
	return n
}

func TestVersionAndUsage(t *testing.T) {
	f := &fixture{out: &bytes.Buffer{}, errw: &bytes.Buffer{}}
	assert.Equal(t, 0, f.run(t, "--version"))
	assert.Contains(t, f.out.String(), "mindd-ingest")

	assert.Equal(t, 2, f.run(t))
	assert.Contains(t, f.errw.String(), "usage:")
	assert.Equal(t, 2, f.run(t, "run"))
	assert.Contains(t, f.errw.String(), "--config is required")
	assert.Equal(t, 2, f.run(t, "--config", "x.yaml", "frobnicate"))
	assert.Contains(t, f.errw.String(), `unknown command "frobnicate"`)
	assert.Equal(t, 1, f.run(t, "--config", filepath.Join(t.TempDir(), "missing.yaml"), "validate"))
}

func TestSync(t *testing.T) {
	f := newFixture(t, nil)
	require.Equal(t, 0, f.run(t, "--config", f.cfg, "sync", "docs"), f.errw.String())
	assert.Contains(t, f.out.String(), "docs: discovered 2, indexed 2")
	assert.Equal(t, 3, f.records(t))

	// A second pass finds nothing new.
	require.Equal(t, 0, f.run(t, "--config", f.cfg, "sync", "docs", "--retry-failed"), f.errw.String())
	assert.Contains(t, f.out.String(), "discovered 0")
	assert.Equal(t, 3, f.records(t))

	// The flags may come first, and --once is accepted.
	require.Equal(t, 0, f.run(t, "--config", f.cfg, "sync", "--once", "--retry-failed", "docs"), f.errw.String())
}

func TestSync_Errors(t *testing.T) {
	f := newFixture(t, nil)
	assert.Equal(t, 2, f.run(t, "--config", f.cfg, "sync"))
	assert.Contains(t, f.errw.String(), "needs the name of a source")
	assert.Equal(t, 2, f.run(t, "--config", f.cfg, "sync", "nosuch"))
	assert.Contains(t, f.errw.String(), `no source named "nosuch"`)
	assert.Equal(t, 2, f.run(t, "--config", f.cfg, "sync", "docs", "other"))

	// A token the server rejects is an error, not a hang.
	t.Setenv("TEST_INGEST_TOKEN", "not-a-token")
	assert.Equal(t, 1, f.run(t, "--config", f.cfg, "sync", "docs"))
	assert.NotEmpty(t, f.errw.String())
	assert.Equal(t, 0, f.records(t))
}

func TestValidate(t *testing.T) {
	f := newFixture(t, nil)
	require.Equal(t, 0, f.run(t, "--config", f.cfg, "validate", "--sample", "2"), f.errw.String())
	out := f.out.String()
	assert.Contains(t, out, "docs: ok")
	assert.Contains(t, out, `a.txt: 2 chunks, 0 nodes, 0 edges: "first line"`)
	assert.Contains(t, out, `b.txt: 1 chunks`)
	assert.Equal(t, 0, f.records(t), "validate writes nothing")
}

func TestValidate_Problems(t *testing.T) {
	t.Run("unknown connector", func(t *testing.T) {
		f := newFixture(t, func(s string) string { return strings.Replace(s, "connector: listing", "connector: ftp", 1) })
		assert.Equal(t, 1, f.run(t, "--config", f.cfg, "validate"))
		assert.Contains(t, f.out.String(), `unknown connector "ftp"`)
	})
	t.Run("connector rejects an option", func(t *testing.T) {
		f := newFixture(t, func(s string) string {
			return strings.Replace(s, "    interval: 50ms\n", "    interval: 50ms\n    options: { nope: 1 }\n", 1)
		})
		assert.Equal(t, 1, f.run(t, "--config", f.cfg, "validate"))
		assert.Contains(t, f.out.String(), "unknown option nope")
	})
	t.Run("namespace the server lacks", func(t *testing.T) {
		f := newFixture(t, func(s string) string { return strings.Replace(s, "semantic: docs", "semantic: ghost", 1) })
		assert.Equal(t, 1, f.run(t, "--config", f.cfg, "validate"))
		assert.Contains(t, f.out.String(), `semantic namespace "ghost"`)
	})
	t.Run("token without access", func(t *testing.T) {
		f := newFixture(t, nil)
		scope := testenv.IngestScope()
		scope.NamespacePattern = []string{"kv/state"}
		t.Setenv("TEST_INGEST_TOKEN", f.srv.Token(scope))
		assert.Equal(t, 1, f.run(t, "--config", f.cfg, "validate"))
		assert.Contains(t, f.out.String(), "not allowed")
	})
	t.Run("bad config", func(t *testing.T) {
		f := newFixture(t, func(s string) string { return strings.Replace(s, "name: docs", "name: Docs!", 1) })
		assert.Equal(t, 1, f.run(t, "--config", f.cfg, "validate"))
		assert.Contains(t, f.errw.String(), "must match")
	})
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = l.Close() }()
	return l.Addr().String()
}

// run syncs on its interval, serves metrics and stops when told to.
func TestRun(t *testing.T) {
	metrics := freeAddr(t)
	f := newFixture(t, func(s string) string {
		return strings.Replace(s, "  logging:", fmt.Sprintf("  metrics: { addr: %q }\n  logging:", metrics), 1)
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan int, 1)
	go func() { done <- run(ctx, []string{"--config", f.cfg, "run"}, f.out, f.errw) }()

	require.Eventually(t, func() bool { return f.records(t) == 3 }, 10*time.Second, 25*time.Millisecond)

	var body string
	require.Eventually(t, func() bool {
		resp, err := http.Get("http://" + metrics + "/metrics")
		if err != nil {
			return false
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		body = string(b)
		return strings.Contains(body, "mindd_ingest_lag_seconds{")
	}, 10*time.Second, 25*time.Millisecond, "metrics are served")
	assert.Regexp(t, `mindd_ingest_items_total\{[^}]*outcome="indexed"[^}]*source="docs"[^}]*\} 2`, body)
	assert.Contains(t, body, "mindd_ingest_step_duration_seconds_bucket")

	cancel()
	select {
	case code := <-done:
		assert.Equal(t, 0, code, f.errw.String())
	case <-time.After(10 * time.Second):
		t.Fatal("run did not stop")
	}
}
