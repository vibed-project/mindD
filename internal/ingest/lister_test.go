package ingest_test

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/ingest"
)

// fakeLister is a Lister over an in-memory set of files: no change feed, the
// whole listing every pass, deletions only by absence.
type fakeLister struct {
	mu    sync.Mutex
	files map[string]string
	// shuffle lists out of order, to check that the engine refuses that.
	shuffle bool
	listed  int // items yielded in total
}

func newFakeLister(files ...string) *fakeLister {
	l := &fakeLister{files: map[string]string{}}
	for _, f := range files {
		l.files[f] = "text of " + f
	}
	return l
}

func (l *fakeLister) ListsEverything() {}

func (l *fakeLister) set(id, body string) { l.mu.Lock(); l.files[id] = body; l.mu.Unlock() }
func (l *fakeLister) del(id string)       { l.mu.Lock(); delete(l.files, id); l.mu.Unlock() }

func (l *fakeLister) Discover(_ context.Context, cursor string, yield func(ingest.Item) error) (string, error) {
	l.mu.Lock()
	var ids []string
	for id := range l.files {
		if id > cursor {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	if l.shuffle {
		slices.Reverse(ids)
	}
	items := make([]ingest.Item, len(ids))
	for i, id := range ids {
		items[i] = ingest.Item{ID: id, Rev: "r:" + l.files[id], ContentType: "text/plain"}
	}
	l.mu.Unlock()
	last := ""
	for _, it := range items {
		if err := yield(it); err != nil {
			if errors.Is(err, ingest.ErrStopDiscovery) {
				return last, nil
			}
			return "", err
		}
		l.mu.Lock()
		l.listed++
		l.mu.Unlock()
		last = it.ID
	}
	return "", nil
}

func (l *fakeLister) Fetch(_ context.Context, it ingest.Item) (io.ReadCloser, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	body, ok := l.files[it.ID]
	if !ok {
		return nil, errors.New("gone")
	}
	return io.NopCloser(strings.NewReader(body)), nil
}

func (e *env) listerEngine(cfg ingest.Config, l *fakeLister) *ingest.Engine {
	e.t.Helper()
	require.NoError(e.t, cfg.Validate())
	return &ingest.Engine{
		Client: e.ingest, Config: cfg, Connector: l,
		Extractor: paragraphs{}, Shaper: &nodeShaper{noGraph: true},
		Sink: &ingest.MindSink{Client: e.ingest, Semantic: cfg.Semantic, Graph: cfg.Graph},
	}
}

func liveDocs(env *env) int { return len(env.live()) }

func TestLister_NoticesDeletions(t *testing.T) {
	env := newEnv(t)
	l := newFakeLister("a", "b", "c")
	eng := env.listerEngine(baseConfig(), l)

	res := sync1(t, eng, ingest.SyncOptions{})
	assert.Equal(t, 3, res.Indexed)
	assert.Equal(t, 3, liveDocs(env))

	// A full listing of unchanged items changes nothing.
	res = sync1(t, eng, ingest.SyncOptions{})
	assert.Equal(t, 3, res.Unchanged)
	assert.Zero(t, res.Deleted)

	// b disappears from the listing: it is processed as deleted.
	l.del("b")
	res = sync1(t, eng, ingest.SyncOptions{})
	assert.Equal(t, 1, res.Deleted)
	assert.Equal(t, 2, res.Unchanged)
	assert.Equal(t, 2, liveDocs(env))
	assert.Contains(t, env.auditEvents()[3], `"outcome":"deleted"`)

	// Its absence is not news a second time.
	res = sync1(t, eng, ingest.SyncOptions{})
	assert.Zero(t, res.Deleted)

	// It comes back, unchanged, and is indexed again; then goes again.
	l.set("b", "text of b")
	res = sync1(t, eng, ingest.SyncOptions{})
	assert.Equal(t, 1, res.Indexed)
	assert.Equal(t, 3, liveDocs(env))
	l.del("b")
	res = sync1(t, eng, ingest.SyncOptions{})
	assert.Equal(t, 1, res.Deleted)
	assert.Len(t, env.auditEvents(), 6, "both deletions are audited, though the revision is the same")
}

// With max_items_per_run a pass spans several runs. Each run sweeps only the
// range it listed, so an item another run will list is never taken for gone.
func TestLister_PagedPassSweepsItsRange(t *testing.T) {
	env := newEnv(t)
	l := newFakeLister("a", "b", "c", "d", "e")
	cfg := baseConfig()
	cfg.MaxItemsPerRun = 2
	eng := env.listerEngine(cfg, l)

	for range 3 {
		sync1(t, eng, ingest.SyncOptions{})
	}
	require.Equal(t, 5, liveDocs(env))

	// A new pass: run 1 lists a, b. Meanwhile a and d go.
	l.del("a")
	l.del("d")
	res := sync1(t, eng, ingest.SyncOptions{}) // lists b, c: range (start, c]
	assert.True(t, res.More)
	assert.Equal(t, 1, res.Deleted, "a lies in the range listed; d does not yet")
	assert.Equal(t, 4, liveDocs(env))

	res = sync1(t, eng, ingest.SyncOptions{}) // lists e: range (c, end)
	assert.False(t, res.More)
	assert.Equal(t, 1, res.Deleted, "d is in this run's range")
	assert.Equal(t, 3, liveDocs(env))
}

func TestLister_EmptyListingDeletesNothing(t *testing.T) {
	env := newEnv(t)
	l := newFakeLister("a", "b")
	eng := env.listerEngine(baseConfig(), l)
	sync1(t, eng, ingest.SyncOptions{})

	l.del("a")
	l.del("b")
	_, err := eng.Sync(context.Background(), ingest.SyncOptions{})
	require.ErrorContains(t, err, "listed no items but 2 are indexed")
	assert.Equal(t, 2, liveDocs(env), "a listing that comes back empty is not trusted")
}

func TestLister_OutOfOrderIsRefused(t *testing.T) {
	env := newEnv(t)
	l := newFakeLister("a", "b", "c")
	eng := env.listerEngine(baseConfig(), l)
	sync1(t, eng, ingest.SyncOptions{})

	l.shuffle = true
	l.del("b")
	_, err := eng.Sync(context.Background(), ingest.SyncOptions{})
	require.ErrorContains(t, err, "ascending order")
	assert.Equal(t, 3, liveDocs(env), "nothing is swept after a listing the engine cannot trust")
}

// Sample shows what the pipeline makes of the first items and never sweeps.
func TestLister_SampleWritesNothing(t *testing.T) {
	env := newEnv(t)
	l := newFakeLister("a", "b")
	eng := env.listerEngine(baseConfig(), l)
	items, err := eng.Sample(context.Background(), 1)
	require.NoError(t, err)
	require.Len(t, items, 1)
	assert.Equal(t, "a", items[0].Item.ID)
	assert.Zero(t, liveDocs(env))
}
