package ingest_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/auth"
	"github.com/vibed-project/mindD/internal/ingest"
	"github.com/vibed-project/mindD/internal/testenv"
)

var (
	regOnce sync.Once
	sources sync.Map // name -> *fakeSource, for the registered factories below
)

// register installs a connector and a pipeline backed by the fakes of these
// tests. The registry is global, so it is done once.
func register() {
	regOnce.Do(func() {
		ingest.RegisterConnector("fake", func(_ context.Context, o map[string]any) (ingest.Connector, error) {
			name, _ := o["source"].(string)
			s, ok := sources.Load(name)
			if !ok {
				return nil, fmt.Errorf("no fake source %q", name)
			}
			return s.(*fakeSource), nil
		})
		ingest.RegisterPipeline("paras", func(o map[string]any) (ingest.Pipeline, error) {
			if _, bad := o["nope"]; bad {
				return ingest.Pipeline{}, fmt.Errorf("unknown option nope")
			}
			v, _ := o["v"].(string)
			return ingest.Pipeline{Extractor: paragraphs{}, Shaper: &nodeShaper{}, Version: v}, nil
		})
	})
}

func spec(source string) ingest.Spec {
	cfg := baseConfig()
	cfg.Source = source
	return ingest.Spec{
		Config: cfg, Connector: "fake", ConnectorOptions: map[string]any{"source": source},
		Pipeline: "paras", Interval: 40 * time.Millisecond,
	}
}

func eventually(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	require.Eventually(t, cond, 10*time.Second, 20*time.Millisecond, msg)
}

func TestRegistry(t *testing.T) {
	register()
	assert.Contains(t, ingest.Connectors(), "fake")
	assert.Contains(t, ingest.Pipelines(), "paras")
	assert.Panics(t, func() { ingest.RegisterConnector("fake", nil) })
	assert.Panics(t, func() { ingest.RegisterPipeline("paras", nil) })

	env := newEnv(t)
	sources.Store("reg", newFakeSource())
	sources.Store("Bad Name", newFakeSource())
	svc := &ingest.Service{Client: env.ingest}
	sp := spec("reg")
	sp.Connector = "nosuch"
	_, err := svc.Engine(context.Background(), sp)
	assert.ErrorContains(t, err, `unknown connector "nosuch" (this build has: fake`)
	sp = spec("reg")
	sp.Pipeline = "nosuch"
	_, err = svc.Engine(context.Background(), sp)
	assert.ErrorContains(t, err, `unknown pipeline "nosuch"`)
	sp = spec("reg")
	sp.PipelineOptions = map[string]any{"nope": 1}
	_, err = svc.Engine(context.Background(), sp)
	assert.ErrorContains(t, err, "unknown option nope")
	sp = spec("Bad Name")
	_, err = svc.Engine(context.Background(), sp)
	assert.ErrorContains(t, err, "must match")
}

// Run syncs again and again until its context ends, and picks up changes.
func TestService_Run(t *testing.T) {
	register()
	env := newEnv(t)
	src := newFakeSource()
	src.put("a.md", "alpha")
	sources.Store("run1", src)
	svc := &ingest.Service{Client: env.ingest}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- svc.Run(ctx, []ingest.Spec{spec("run1")}) }()

	eventually(t, func() bool { return len(env.contents()) == 1 }, "the first document is indexed")
	src.put("b.md", "beta")
	eventually(t, func() bool { return len(env.contents()) == 2 }, "a later change is picked up on the next interval")
	src.remove("a.md")
	eventually(t, func() bool { return len(env.contents()) == 1 }, "a removal is picked up")

	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop when its context ended")
	}
}

// A failing source does not stop the others, and a bad spec stops Run before
// it starts anything.
func TestService_RunIsolatesSources(t *testing.T) {
	register()
	env := newEnv(t)
	good := newFakeSource()
	good.put("g.md", "good one")
	bad := newFakeSource()
	bad.put("x.md", "bad one")
	bad.failFetch["x.md"] = assert.AnError
	sources.Store("good", good)
	sources.Store("bad", bad)
	svc := &ingest.Service{Client: env.ingest}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- svc.Run(ctx, []ingest.Spec{spec("bad"), spec("good")}) }()
	eventually(t, func() bool { return len(env.contents()) == 1 }, "the good source is indexed although the other fails")
	cancel()
	require.NoError(t, <-done)

	bogus := spec("good")
	bogus.Connector = "nosuch"
	assert.Error(t, svc.Run(context.Background(), []ingest.Spec{spec("good"), bogus}))
}

// A source left over from max_items_per_run is not made to wait for the interval.
func TestService_RunDoesNotIdleWhileMoreWaits(t *testing.T) {
	register()
	env := newEnv(t)
	src := newFakeSource()
	for i := range 6 {
		src.put(fmt.Sprintf("f%d.md", i), fmt.Sprintf("text %d", i))
	}
	sources.Store("many", src)
	sp := spec("many")
	sp.Config.MaxItemsPerRun = 2
	sp.Interval = time.Hour // only the "more waiting" rule can finish this in time
	svc := &ingest.Service{Client: env.ingest}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = svc.Run(ctx, []ingest.Spec{sp}) }()
	eventually(t, func() bool { return len(env.contents()) == 6 }, "all six items are indexed without waiting an hour")
}

// New pipeline options make every item be processed again.
func TestService_PipelineVersionReprocesses(t *testing.T) {
	register()
	env := newEnv(t)
	src := newFakeSource()
	src.put("a.md", "alpha")
	sources.Store("ver", src)
	svc := &ingest.Service{Client: env.ingest}

	sp := spec("ver")
	sp.PipelineOptions = map[string]any{"v": "1"}
	e, err := svc.Engine(context.Background(), sp)
	require.NoError(t, err)
	res, err := e.Sync(context.Background(), ingest.SyncOptions{})
	require.NoError(t, err)
	assert.Equal(t, 1, res.Indexed)

	out, err := e.Process(context.Background(), src.items["a.md"].item, false)
	require.NoError(t, err)
	assert.Equal(t, ingest.OutcomeUnchanged, out)

	sp.PipelineOptions = map[string]any{"v": "2"}
	e2, err := svc.Engine(context.Background(), sp)
	require.NoError(t, err)
	out, err = e2.Process(context.Background(), src.items["a.md"].item, false)
	require.NoError(t, err)
	assert.Equal(t, ingest.OutcomeIndexed, out, "a new pipeline version reprocesses an unchanged item")
}

// Sample shows what would be made and writes nothing.
func TestSample(t *testing.T) {
	env := newEnv(t)
	src := newFakeSource()
	src.put("a.md", "alpha one\n\nalpha two")
	src.put("b.md", "  beta   with\n  odd   spacing  ")
	src.put("c.md", "gamma")
	eng := env.newEngine(baseConfig(), src)

	got, err := eng.Sample(context.Background(), 2)
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, 2, got[0].Chunks)
	assert.Equal(t, 2, got[0].Nodes)
	assert.Equal(t, 1, got[0].Edges)
	assert.Equal(t, "alpha one", got[0].Preview)
	assert.Equal(t, "beta with odd spacing", got[1].Preview)

	assert.Empty(t, env.all(), "nothing was written")
	assert.Empty(t, env.artifacts())
	assert.Empty(t, env.auditEvents())
	res := sync1(t, eng, ingest.SyncOptions{})
	assert.Equal(t, 3, res.Indexed, "and no cursor or state was left behind")
}

func TestSample_ReportsPerItemErrors(t *testing.T) {
	env := newEnv(t)
	src := newFakeSource()
	src.put("a.md", "p1\n\np2\n\np3")
	src.put("b.md", "fine")
	src.failFetch["b.md"] = assert.AnError
	cfg := baseConfig()
	cfg.MaxChunksPerItem = 2
	got, err := env.newEngine(cfg, src).Sample(context.Background(), 10)
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.ErrorContains(t, got[0].Err, "max_chunks_per_item")
	assert.ErrorContains(t, got[1].Err, "fetch")
}

// Probe finds, before the first sync, a token or namespace that cannot work.
func TestProbe(t *testing.T) {
	srv := testenv.New(t)
	src := newFakeSource()
	mk := func(scope auth.Scope, mut func(*ingest.Config)) []ingest.Problem {
		cfg := baseConfig()
		if mut != nil {
			mut(&cfg)
		}
		require.NoError(t, cfg.Validate())
		eng := &ingest.Engine{Client: srv.Client(scope), Config: cfg, Connector: src}
		return eng.Probe(context.Background())
	}

	assert.Empty(t, mk(testenv.IngestScope(), nil))

	// A token without artifact access: only artifact is reported.
	narrow := testenv.IngestScope()
	narrow.NamespacePattern = []string{"semantic/docs", "graph/knowledge", "kv/state", "lease/locks", "episodic/audit"}
	problems := mk(narrow, nil)
	require.Len(t, problems, 1)
	assert.Equal(t, "artifact", problems[0].Block)
	assert.ErrorContains(t, problems[0].Err, "not allowed")

	// A namespace the server does not have.
	problems = mk(testenv.AdminScope(), func(c *ingest.Config) { c.Semantic = "ghost" })
	require.Len(t, problems, 1)
	assert.Equal(t, "ghost", problems[0].Namespace)

	// A graph is optional.
	assert.Empty(t, mk(testenv.IngestScope(), func(c *ingest.Config) { c.Graph = "" }))
}
