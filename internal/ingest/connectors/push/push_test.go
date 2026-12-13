package push_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
	"github.com/vibed-project/mindD/internal/ingest"
	_ "github.com/vibed-project/mindD/internal/ingest/builtin" // the text pipeline
	"github.com/vibed-project/mindD/internal/ingest/connectors/push"
	"github.com/vibed-project/mindD/internal/testenv"
	"github.com/vibed-project/mindD/pkg/client"
)

const secret = "push-secret-0123456789"

type plane struct {
	t      *testing.T
	url    string
	reader *client.Client
	eng    *ingest.Engine
}

func newPlane(t *testing.T, options map[string]any, limits func(*ingest.Config)) *plane {
	t.Helper()
	t.Setenv("PUSH_TOKEN", secret)
	srv := testenv.New(t)
	cfg := ingest.Config{
		Source: "docs", Artifact: testenv.Artifact, Semantic: testenv.Semantic,
		State: testenv.State, Lease: testenv.Lease, Audit: testenv.Audit, LeaseTTL: time.Second,
	}
	if limits != nil {
		limits(&cfg)
	}
	if options == nil {
		options = map[string]any{"token_env": "PUSH_TOKEN"}
	}
	eng, err := (&ingest.Service{Client: srv.Client(testenv.IngestScope())}).Engine(context.Background(), ingest.Spec{
		Config: cfg, Connector: "push", ConnectorOptions: options, Pipeline: "text",
	})
	require.NoError(t, err)
	h, err := push.Handler([]*ingest.Engine{eng}, nil)
	require.NoError(t, err)
	hs := httptest.NewServer(h)
	t.Cleanup(hs.Close)
	return &plane{t: t, url: hs.URL, reader: srv.Client(testenv.AdminScope()), eng: eng}
}

// do sends one request and decodes the answer.
func (p *plane) do(method, path, body string, header map[string]string) (int, push.Response, http.Header) {
	p.t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), method, p.url+path, strings.NewReader(body))
	require.NoError(p.t, err)
	req.Header.Set("Authorization", "Bearer "+secret)
	for k, v := range header {
		if v == "" {
			req.Header.Del(k)
		} else {
			req.Header.Set(k, v)
		}
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(p.t, err)
	defer func() { _ = resp.Body.Close() }()
	var r push.Response
	require.NoError(p.t, json.NewDecoder(resp.Body).Decode(&r))
	return resp.StatusCode, r, resp.Header
}

func (p *plane) put(id, body string, header map[string]string) (int, push.Response) {
	p.t.Helper()
	if header == nil {
		header = map[string]string{}
	}
	if _, ok := header["Content-Type"]; !ok {
		header["Content-Type"] = "text/markdown; charset=utf-8"
	}
	code, r, _ := p.do(http.MethodPut, "/v1/sources/docs/items/"+id, body, header)
	return code, r
}

func (p *plane) live() []*semanticv1.Record {
	p.t.Helper()
	var out []*semanticv1.Record
	for r, err := range p.reader.ScanRecords(context.Background(), &semanticv1.ScanRequest{Namespace: testenv.Semantic}) {
		require.NoError(p.t, err)
		out = append(out, r)
	}
	return out
}

func TestPushLifecycle(t *testing.T) {
	p := newPlane(t, nil, nil)
	guide := "# Backups\n\nThe nightly backup runs at two.\n"

	code, r := p.put("handbook/ops guide.md", guide, nil)
	require.Equal(t, http.StatusOK, code, r.Error)
	assert.Equal(t, push.Response{
		Source: "docs", ID: "handbook/ops guide.md", Outcome: "indexed",
		Revision: "sha256:" + sha(guide),
	}, r)
	recs := p.live()
	require.Len(t, recs, 1)
	assert.Equal(t, "push://docs/handbook/ops%20guide.md", recs[0].GetUri())
	assert.Equal(t, "Backups", recs[0].GetMetadata()["title"])

	code, r = p.put("handbook/ops guide.md", guide, nil)
	assert.Equal(t, http.StatusOK, code)
	assert.Equal(t, "unchanged", r.Outcome, "the same bytes again change nothing")

	code, r = p.put("handbook/ops guide.md", "# Backups\n\nThe nightly backup runs at three.\n", nil)
	assert.Equal(t, http.StatusOK, code)
	assert.Equal(t, "indexed", r.Outcome)
	recs = p.live()
	require.Len(t, recs, 1, "the old revision is retired")
	assert.Contains(t, recs[0].GetContent(), "three")

	code, r, _ = p.do(http.MethodDelete, "/v1/sources/docs/items/handbook/ops%20guide.md", "", nil)
	assert.Equal(t, http.StatusOK, code)
	assert.Equal(t, "deleted", r.Outcome)
	assert.Empty(t, p.live())

	code, r, _ = p.do(http.MethodDelete, "/v1/sources/docs/items/never-pushed.md", "", nil)
	assert.Equal(t, http.StatusOK, code)
	assert.Equal(t, "unchanged", r.Outcome, "deleting what is not there is not an error")
}

func TestPushHeaders(t *testing.T) {
	p := newPlane(t, map[string]any{"token_env": "PUSH_TOKEN", "uri_base": "https://wiki.example.com/pages/"}, nil)

	// The sender's revision is used as given: the same revision with other
	// bytes is taken as unchanged.
	code, r := p.put("a.md", "# A\n\none", map[string]string{"X-Mindd-Revision": "v1"})
	require.Equal(t, http.StatusOK, code, r.Error)
	assert.Equal(t, "v1", r.Revision)
	_, r = p.put("a.md", "# A\n\ntwo", map[string]string{"X-Mindd-Revision": "v1"})
	assert.Equal(t, "unchanged", r.Outcome)

	_, r = p.put("b.md", "# B\n\nbee", nil)
	assert.Equal(t, "indexed", r.Outcome)
	_, r = p.put("c.txt", "see", map[string]string{"X-Mindd-Uri": "https://elsewhere.example.com/c"})
	assert.Equal(t, "indexed", r.Outcome)
	// No Content-Type: named from the extension.
	_, r = p.put("d.md", "# D\n\ndee", map[string]string{"Content-Type": ""})
	assert.Equal(t, "indexed", r.Outcome)

	uris := map[string]string{}
	for _, rec := range p.live() {
		uris[rec.GetDocId()] = rec.GetUri()
	}
	assert.ElementsMatch(t, []string{
		"https://wiki.example.com/pages/a.md", "https://wiki.example.com/pages/b.md",
		"https://elsewhere.example.com/c", "https://wiki.example.com/pages/d.md",
	}, values(uris))
}

func TestPushRefusals(t *testing.T) {
	p := newPlane(t, nil, func(c *ingest.Config) { c.MaxItemBytes = 64 })

	code, r, h := p.do(http.MethodPut, "/v1/sources/docs/items/a.md", "x", map[string]string{"Authorization": "Bearer wrong-secret-0123456789"})
	assert.Equal(t, http.StatusUnauthorized, code)
	assert.Equal(t, `Bearer realm="mindd-ingest"`, h.Get("WWW-Authenticate"))
	assert.NotEmpty(t, r.Error)
	code, _, _ = p.do(http.MethodPut, "/v1/sources/docs/items/a.md", "x", map[string]string{"Authorization": ""})
	assert.Equal(t, http.StatusUnauthorized, code)
	code, _, _ = p.do(http.MethodPut, "/v1/sources/docs/items/a.md", "x", map[string]string{"Authorization": secret})
	assert.Equal(t, http.StatusUnauthorized, code, "the scheme is required")

	code, _, _ = p.do(http.MethodPut, "/v1/sources/other/items/a.md", "x", nil)
	assert.Equal(t, http.StatusNotFound, code)

	code, r = p.put("big.md", strings.Repeat("x", 65), nil)
	assert.Equal(t, http.StatusRequestEntityTooLarge, code)
	assert.Contains(t, r.Error, "max_item_bytes 64")

	code, _ = p.put("bad%01id.md", "x", nil)
	assert.Equal(t, http.StatusBadRequest, code, "a control character in the id")

	code, r = p.put("broken.pdf", "not a pdf", map[string]string{"Content-Type": "application/pdf"})
	assert.Equal(t, http.StatusUnprocessableEntity, code, "content the pipeline cannot read: pushing it again will not help")
	assert.Equal(t, "failed", r.Outcome)
	assert.NotEmpty(t, r.Error)

	assert.Empty(t, p.live())
}

func TestPushOptions(t *testing.T) {
	t.Setenv("SHORT", "short")
	t.Setenv("EMPTY", "")
	for name, c := range map[string]struct {
		o    push.Options
		want string
	}{
		"no token_env": {push.Options{}, "token_env is required"},
		"empty":        {push.Options{TokenEnv: "EMPTY"}, "EMPTY is empty"},
		"short":        {push.Options{TokenEnv: "SHORT"}, "shorter than 16"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := push.New(c.o)
			require.Error(t, err)
			assert.Contains(t, err.Error(), c.want)
		})
	}
}

func TestFetchOutsideAPushFails(t *testing.T) {
	t.Setenv("PUSH_TOKEN", secret)
	c, err := push.New(push.Options{TokenEnv: "PUSH_TOKEN"})
	require.NoError(t, err)
	_, err = c.Fetch(context.Background(), ingest.Item{ID: "a.md", Rev: "v1"})
	require.Error(t, err)
	assert.True(t, ingest.IsPermanent(err), "retrying cannot bring the content back")

	next, err := c.Discover(context.Background(), "cur", func(ingest.Item) error { return errors.New("never called") })
	require.NoError(t, err)
	assert.Equal(t, "cur", next)
}

// Run never syncs a push source: it hands it to Serve.
func TestRunServesPushSources(t *testing.T) {
	t.Setenv("PUSH_TOKEN", secret)
	srv := testenv.New(t)
	sp := ingest.Spec{
		Config: ingest.Config{
			Source: "docs", Artifact: testenv.Artifact, Semantic: testenv.Semantic,
			State: testenv.State, Lease: testenv.Lease, Audit: testenv.Audit, LeaseTTL: time.Second,
		},
		Connector: "push", ConnectorOptions: map[string]any{"token_env": "PUSH_TOKEN"}, Pipeline: "text",
		Interval: time.Millisecond,
	}
	svc := &ingest.Service{Client: srv.Client(testenv.IngestScope())}
	assert.ErrorContains(t, svc.Run(context.Background(), []ingest.Spec{sp}), "nothing serves them")

	got := make(chan []string, 1)
	svc.Serve = func(_ context.Context, pushed []*ingest.Engine) error {
		var names []string
		for _, e := range pushed {
			names = append(names, e.Config.Source)
		}
		got <- names
		return errors.New("listener failed")
	}
	assert.ErrorContains(t, svc.Run(context.Background(), []ingest.Spec{sp}), "listener failed", "Serve's error ends Run")
	assert.Equal(t, []string{"docs"}, <-got)
}

func values(m map[string]string) []string {
	var out []string
	for _, v := range m {
		out = append(out, v)
	}
	return out
}

func sha(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// A push waits for a worker before its body is read: with one worker, a
// second push is not answered while the first holds the slot.
func TestPushWaitsForAWorker(t *testing.T) {
	p := newPlane(t, nil, func(c *ingest.Config) { c.Workers = 1 })
	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.Close() }) // runs before the server closes, so a failure cannot hang it
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPut, p.url+"/v1/sources/docs/items/slow.md", pr)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+secret)
	// With Expect: 100-continue the client sends no body until the handler
	// starts reading it, which it does only once it holds the worker slot.
	// So the write below returns only after the first push holds the slot.
	req.Header.Set("Expect", "100-continue")
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.ExpectContinueTimeout = time.Minute
	t.Cleanup(tr.CloseIdleConnections)
	first := make(chan int, 1)
	go func() {
		resp, err := (&http.Client{Transport: tr}).Do(req)
		if err != nil {
			first <- 0
			return
		}
		_ = resp.Body.Close()
		first <- resp.StatusCode
	}()
	_, err = pw.Write([]byte("# Slow\n\n")) // the first push now holds the slot, reading
	require.NoError(t, err)

	second := make(chan int, 1)
	go func() {
		code, _ := p.put("fast.md", "# Fast\n\nquick", nil)
		second <- code
	}()
	select {
	case <-second:
		t.Fatal("the second push was served while the only worker was busy")
	case <-time.After(300 * time.Millisecond):
	}
	require.NoError(t, pw.Close())
	assert.Equal(t, http.StatusOK, <-first)
	assert.Equal(t, http.StatusOK, <-second)
}
