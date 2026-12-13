//go:build e2e

// Package e2e runs the M1 exit criterion against a running stack (docker
// compose --profile context; scripts/e2e-m1.sh starts it): a PDF and a
// Markdown file are dropped into a bucket, and an MCP host connected over
// HTTP asks a question and gets passages with their source documents, limited
// to what its token allows. It also measures intake and recall latency for
// the plan's performance targets, and reports them without asserting: CI
// timing is too noisy to gate on.
//
// The fake embedder carries no meaning, so this proves the path, not the
// quality of retrieval.
package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	contextv1 "github.com/vibed-project/mindD/gen/mindd/context/v1"
	"github.com/vibed-project/mindD/internal/ingest/extract/extracttest"
	"github.com/vibed-project/mindD/internal/mcptools"
	"github.com/vibed-project/mindD/internal/s3compat"
)

type stack struct {
	s3Endpoint, bucket string
	httpURL, grpcAddr  string
	token, narrowToken string
	intakeTimeout      time.Duration
	benchCalls         int
}

func env(t *testing.T) stack {
	t.Helper()
	get := func(k, def string) string {
		if v := os.Getenv(k); v != "" {
			return v
		}
		return def
	}
	s := stack{
		s3Endpoint:    get("MINDD_E2E_S3_ENDPOINT", "localhost:8333"),
		bucket:        get("MINDD_E2E_BUCKET", "docs"),
		httpURL:       get("MINDD_E2E_CONTEXT_HTTP", "http://localhost:7781"),
		grpcAddr:      get("MINDD_E2E_CONTEXT_GRPC", "localhost:7780"),
		token:         os.Getenv("MINDD_E2E_TOKEN"),
		narrowToken:   os.Getenv("MINDD_E2E_NARROW_TOKEN"),
		intakeTimeout: 3 * time.Minute,
		benchCalls:    200,
	}
	if s.token == "" || s.narrowToken == "" {
		t.Skip("MINDD_E2E_TOKEN and MINDD_E2E_NARROW_TOKEN are not set; run scripts/e2e-m1.sh")
	}
	return s
}

type bearer struct {
	token string
	next  http.RoundTripper
}

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+b.token)
	return b.next.RoundTrip(r)
}

// host connects to /mcp as an MCP host configured with a URL and a token.
func host(t *testing.T, s stack, token string) *mcp.ClientSession {
	t.Helper()
	tr := &mcp.StreamableClientTransport{
		Endpoint:   s.httpURL + "/mcp",
		HTTPClient: &http.Client{Transport: bearer{token, http.DefaultTransport}, Timeout: 30 * time.Second},
		MaxRetries: -1,
	}
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "e2e-host", Version: "1"}, nil).Connect(context.Background(), tr, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cs.Close() })
	return cs
}

func recall(t *testing.T, cs *mcp.ClientSession, query string) mcptools.RecallOutput {
	t.Helper()
	res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{
		Name: "context_recall", Arguments: map[string]any{"query": query, "max_items": 20, "lanes": []string{"semantic"}},
	})
	require.NoError(t, err)
	require.False(t, res.IsError, "%v", res.Content)
	var out mcptools.RecallOutput
	raw, err := json.Marshal(res.StructuredContent)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &out))
	return out
}

// word is a made-up word, unique to this run, put in both documents and used
// as the query: the sparse half of hybrid search matches it exactly.
func word() string {
	const letters = "abcdefghijklmnopqrstuvwxyz"
	b := []byte("zq")
	for range 10 {
		b = append(b, letters[rand.IntN(len(letters))]) //nolint:gosec // not a secret
	}
	return string(b)
}

func TestM1ExitCriterion(t *testing.T) {
	s := env(t)
	ctx := context.Background()
	w := word()
	run := fmt.Sprintf("e2e-%d", time.Now().UnixNano())
	files := map[string][]byte{
		run + "/runbook.md": []byte("# Rotating keys\n\nThe " + w + " procedure rotates the signing keys every ninety days.\n\n" +
			"Operators run it from the admin host and record it in the change log.\n"),
		run + "/handbook.pdf": extracttest.PDF(t, "Operator handbook",
			[]string{"Chapter one covers installation."},
			[]string{"The " + w + " checklist is kept by the on-call engineer.", "It is reviewed every quarter."}),
	}

	// 1. Drop the files into the bucket.
	bucket, err := s3compat.NewClient(ctx, s3compat.Config{
		Endpoint: s.s3Endpoint, Bucket: s.bucket, PathStyle: true, Credentials: aws.AnonymousCredentials{},
	})
	require.NoError(t, err)
	dropped := time.Now()
	for key, body := range files {
		_, err := bucket.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key), Body: strings.NewReader(string(body))})
		require.NoError(t, err, key)
	}

	// 2. An MCP host asks until both documents answer.
	cs := host(t, s, s.token)
	want := []string{"s3://" + s.bucket + "/" + run + "/runbook.md", "s3://" + s.bucket + "/" + run + "/handbook.pdf"}
	var out mcptools.RecallOutput
	deadline := time.Now().Add(s.intakeTimeout)
	for {
		out = recall(t, cs, w)
		if found(out, want) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("after %s the bucket's documents were not recalled; got %+v", s.intakeTimeout, out.Items)
		}
		time.Sleep(time.Second)
	}
	intake := time.Since(dropped)

	// 3. The passages carry their source document.
	for _, it := range out.Items {
		if !slices.Contains(want, it.URI) {
			continue
		}
		assert.Equal(t, "passage", it.Kind, it.URI)
		assert.Equal(t, "source", it.Origin, it.URI)
		assert.Contains(t, it.Text, w, it.URI)
		assert.NotEmpty(t, it.Title, it.URI)
		require.NotEmpty(t, it.DerivedFrom, it.URI)
		src := it.DerivedFrom[0]
		assert.Equal(t, "artifact", src.Block, it.URI)
		if strings.HasSuffix(it.URI, ".pdf") {
			assert.Equal(t, "Operator handbook", it.Title)
			// Both pages fit in one passage; the word is on page 2.
			assert.Contains(t, []string{"page=2", "page=1-2"}, src.Fragment)
		} else {
			assert.Equal(t, "Rotating keys", it.Title)
			assert.True(t, strings.HasPrefix(src.Fragment, "lines="), src.Fragment)
		}
	}

	// 4. A token that may not read the documents gets none of them, and is
	// told which namespace it could not read.
	narrow := recall(t, host(t, s, s.narrowToken), w)
	for _, it := range narrow.Items {
		assert.NotContains(t, want, it.URI, "the narrow token must not see the documents")
	}
	assert.True(t, slices.ContainsFunc(narrow.Warnings, func(w mcptools.RecallWarning) bool {
		return w.Namespace == "docs" && w.Code == "PERMISSION_DENIED"
	}), "a warning names the docs namespace: %+v", narrow.Warnings)

	// 5. Performance, reported.
	report(t, s, w, intake)
}

func found(out mcptools.RecallOutput, uris []string) bool {
	for _, u := range uris {
		if !slices.ContainsFunc(out.Items, func(it mcptools.RecallItem) bool { return it.URI == u }) {
			return false
		}
	}
	return true
}

// report measures Recall over gRPC with explain on: the whole call as the
// client sees it, and the overhead above the slowest lane, which includes the
// loopback round trip and so bounds the in-process overhead from above.
func report(t *testing.T, s stack, query string, intake time.Duration) {
	t.Helper()
	conn, err := grpc.NewClient(s.grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	c := contextv1.NewContextClient(conn)
	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+s.token)
	req := &contextv1.RecallRequest{Query: query, Explain: true}

	var total, overhead []time.Duration
	for i := range s.benchCalls + 10 {
		start := time.Now()
		resp, err := c.Recall(ctx, req)
		took := time.Since(start)
		require.NoError(t, err)
		if i < 10 {
			continue // warm up
		}
		var slowest time.Duration
		for _, l := range resp.GetExplain().GetLanes() {
			slowest = max(slowest, l.GetLatency().AsDuration())
		}
		total = append(total, took)
		overhead = append(overhead, took-slowest)
	}
	pct := func(d []time.Duration, p float64) time.Duration {
		d = slices.Clone(d)
		slices.Sort(d)
		return d[min(len(d)-1, int(float64(len(d))*p))]
	}
	ms := func(d time.Duration) string { return fmt.Sprintf("%.1f ms", float64(d.Microseconds())/1000) }
	target := 20 * time.Millisecond
	verdict := "within"
	if pct(overhead, 0.95) > target {
		verdict = "over"
	}
	lines := []string{
		"### M1 exit criterion: " + map[bool]string{false: "passed", true: "FAILED"}[t.Failed()],
		"",
		"| Measure | Value |",
		"|---|---|",
		fmt.Sprintf("| Intake: dropped in the bucket → recallable over MCP (2 files, ingest interval 5s) | %s |", intake.Round(100*time.Millisecond)),
		fmt.Sprintf("| Recall over gRPC, %d calls: p50 / p95 | %s / %s |", len(total), ms(pct(total, 0.5)), ms(pct(total, 0.95))),
		fmt.Sprintf("| Overhead above the slowest lane, incl. loopback: p50 / p95 | %s / %s (%s the 20 ms target) |", ms(pct(overhead, 0.5)), ms(pct(overhead, 0.95)), verdict),
	}
	for _, l := range lines {
		t.Log(l)
	}
	if f := os.Getenv("GITHUB_STEP_SUMMARY"); f != "" {
		if fh, err := os.OpenFile(f, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0o600); err == nil { //nolint:gosec // CI's summary file
			_, _ = fmt.Fprintln(fh, strings.Join(lines, "\n"))
			_ = fh.Close()
		}
	}
}
