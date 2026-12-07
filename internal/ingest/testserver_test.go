package ingest_test

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	artifactv1 "github.com/vibed-project/mindD/gen/mindd/artifact/v1"
	commonv1 "github.com/vibed-project/mindD/gen/mindd/common/v1"
	episodicv1 "github.com/vibed-project/mindD/gen/mindd/episodic/v1"
	graphv1 "github.com/vibed-project/mindD/gen/mindd/graph/v1"
	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
	"github.com/vibed-project/mindD/internal/ingest"
	"github.com/vibed-project/mindD/internal/testenv"
	"github.com/vibed-project/mindD/pkg/client"
)

// env is a real mindd, in process, with two clients: one holding the narrow
// token an ingest deployment would get, one for the test to look at what the
// first wrote.
type env struct {
	t      *testing.T
	ingest *client.Client // the pipeline's client
	admin  *client.Client // the test's view
}

func newEnv(t *testing.T) *env {
	t.Helper()
	srv := testenv.New(t)
	return &env{t: t, ingest: srv.Client(testenv.IngestScope()), admin: srv.Client(testenv.AdminScope())}
}

func baseConfig() ingest.Config {
	return ingest.Config{
		Source: "docs", Artifact: "raw", Semantic: "docs", Graph: "knowledge",
		State: "state", Lease: "locks", Audit: "audit",
		PipelineDigest: "v1", Workers: 3, LeaseTTL: time.Second,
	}
}

// newEngine wires a source into the env.
func (e *env) newEngine(cfg ingest.Config, src *fakeSource) *ingest.Engine {
	e.t.Helper()
	require.NoError(e.t, cfg.Validate())
	return &ingest.Engine{
		Client: e.ingest, Config: cfg, Connector: src,
		Extractor: paragraphs{}, Shaper: &nodeShaper{},
		Sink: &ingest.MindSink{Client: e.ingest, Semantic: cfg.Semantic, Graph: cfg.Graph},
	}
}

// live returns the ids of the live records of the semantic namespace, by document.
func (e *env) live() map[string][]string {
	e.t.Helper()
	out := map[string][]string{}
	for r, err := range e.admin.ScanRecords(context.Background(), &semanticv1.ScanRequest{Namespace: "docs"}) {
		require.NoError(e.t, err)
		out[r.GetDocId()] = append(out[r.GetDocId()], r.GetId())
	}
	for _, ids := range out {
		slices.Sort(ids)
	}
	return out
}

// all returns every record, retired ones included.
func (e *env) all() []*semanticv1.Record {
	e.t.Helper()
	var out []*semanticv1.Record
	for r, err := range e.admin.ScanRecords(context.Background(), &semanticv1.ScanRequest{Namespace: "docs", IncludeInvalidated: true}) {
		require.NoError(e.t, err)
		out = append(out, r)
	}
	return out
}

// liveRecords iterates over the live records.
func (e *env) liveRecords() func(yield func(*semanticv1.Record) bool) {
	return func(yield func(*semanticv1.Record) bool) {
		for r, err := range e.admin.ScanRecords(context.Background(), &semanticv1.ScanRequest{Namespace: "docs"}) {
			require.NoError(e.t, err)
			if !yield(r) {
				return
			}
		}
	}
}

func (e *env) auditEvents() []string {
	e.t.Helper()
	var out []string
	for ev, err := range e.admin.RangeEvents(context.Background(), &episodicv1.RangeRequest{Namespace: "audit"}) {
		require.NoError(e.t, err)
		out = append(out, string(ev.GetPayload()))
	}
	return out
}

func (e *env) nodeIDs(ids ...string) (found []string) {
	e.t.Helper()
	for _, id := range ids {
		n, err := e.admin.Graph().GetNode(context.Background(), &graphv1.GetNodeRequest{Namespace: "knowledge", Id: id})
		if err == nil && n.GetId() != "" {
			found = append(found, id)
		}
	}
	return found
}

func (e *env) artifacts() []string {
	e.t.Helper()
	var out []string
	for m, err := range e.admin.ListArtifacts(context.Background(), &artifactv1.ListRequest{Namespace: "raw"}) {
		require.NoError(e.t, err)
		out = append(out, m.GetId())
	}
	return out
}

// fakeSource is a connector over an in-memory list of items.
type fakeSource struct {
	mu    sync.Mutex
	seq   int
	items map[string]*fakeItem
	// failFetch makes Fetch fail for these ids.
	failFetch map[string]error
}

type fakeItem struct {
	item Item
	body string
	seq  int
}

type Item = ingest.Item

func newFakeSource() *fakeSource {
	return &fakeSource{items: map[string]*fakeItem{}, failFetch: map[string]error{}}
}

// put adds or changes an item. The revision is the body's own text.
func (s *fakeSource) put(id, body string, acl ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	s.items[id] = &fakeItem{
		item: Item{ID: id, Rev: "r:" + body, URI: "fake://" + id, ContentType: "text/plain", Size: int64(len(body)), ACL: acl},
		body: body, seq: s.seq,
	}
}

func (s *fakeSource) remove(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	it := s.items[id]
	s.items[id] = &fakeItem{item: Item{ID: id, Rev: fmt.Sprintf("deleted:%d", s.seq), Deleted: true, URI: it.item.URI}, seq: s.seq}
}

func (s *fakeSource) Discover(ctx context.Context, cursor string, yield func(Item) error) (string, error) {
	s.mu.Lock()
	var due []*fakeItem
	var after int
	if cursor != "" {
		fmt.Sscanf(cursor, "%d", &after)
	}
	for _, it := range s.items {
		if it.seq > after {
			due = append(due, it)
		}
	}
	s.mu.Unlock()
	slices.SortFunc(due, func(a, b *fakeItem) int { return a.seq - b.seq })
	last := after
	for _, it := range due {
		if err := yield(it.item); err != nil {
			if err == ingest.ErrStopDiscovery {
				return fmt.Sprint(last), nil
			}
			return "", err
		}
		last = it.seq
	}
	return fmt.Sprint(last), nil
}

func (s *fakeSource) Fetch(_ context.Context, it Item) (io.ReadCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.failFetch[it.ID]; err != nil {
		return nil, err
	}
	return io.NopCloser(strings.NewReader(s.items[it.ID].body)), nil
}

// paragraphs splits text on blank lines. Its failure modes are set by tests.
type paragraphs struct{ fail error }

func (p paragraphs) Extract(_ context.Context, _ Item, r io.Reader) (ingest.Document, error) {
	if p.fail != nil {
		return ingest.Document{}, p.fail
	}
	b, err := io.ReadAll(r)
	if err != nil {
		return ingest.Document{}, err
	}
	var d ingest.Document
	for i, para := range strings.Split(strings.TrimSpace(string(b)), "\n\n") {
		if para = strings.TrimSpace(para); para != "" {
			d.Blocks = append(d.Blocks, ingest.Block{Kind: "paragraph", Text: para, Locator: fmt.Sprintf("para=%d", i)})
		}
	}
	return d, nil
}

// nodeShaper makes one record per block, and a graph node for the document and
// one for its first word, joined by an edge.
type nodeShaper struct{ noGraph bool }

func (s *nodeShaper) Shape(_ context.Context, it Item, d ingest.Document) (ingest.Batch, error) {
	var b ingest.Batch
	for _, bl := range d.Blocks {
		b.Records = append(b.Records, &semanticv1.Record{
			Content:     bl.Text,
			DerivedFrom: []*commonv1.Ref{{Fragment: bl.Locator}},
		})
	}
	if !s.noGraph && len(d.Blocks) > 0 {
		topic := "topic-" + strings.Fields(d.Blocks[0].Text)[0]
		b.Nodes = []*graphv1.Node{{Id: "doc-" + it.ID, Labels: []string{"Document"}}, {Id: topic, Labels: []string{"Topic"}}}
		b.Edges = []*graphv1.Edge{{Id: "about-" + it.ID, Type: "ABOUT", From: "doc-" + it.ID, To: topic}}
	}
	return b, nil
}
