package ingest_test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/ingest"
)

var allSteps = []string{
	ingest.StepPending, ingest.StepArtifact, ingest.StepUpsert, ingest.StepIntent,
	ingest.StepGraph, ingest.StepRetire, ingest.StepAudit, ingest.StepCommit,
}

// crashAfter makes the first run of step stop the process, like a kill -9.
func crashAfter(e *ingest.Engine, step string) *atomic.Bool {
	var fired atomic.Bool
	e.Hooks.AfterStep = func(s string) error {
		if s == step && fired.CompareAndSwap(false, true) {
			return ingest.ErrInjectedCrash
		}
		return nil
	}
	return &fired
}

// contents returns the text of every live record.
func (e *env) contents() []string {
	e.t.Helper()
	var out []string
	for r := range e.liveRecords() {
		out = append(out, r.GetContent())
	}
	return out
}

// assertConverged checks the end state every crash must lead to: only the
// newest text is live, its graph entries are the only ones left, and the audit
// trail has one event per revision that was indexed.
func assertConverged(t *testing.T, env *env, wantLive []string, wantTopic string, staleTopics []string, wantEvents int) {
	t.Helper()
	assert.ElementsMatch(t, wantLive, env.contents(), "live records")
	assert.NotEmpty(t, env.nodeIDs("doc-a.md", wantTopic), "current graph entries")
	assert.Equal(t, []string{"doc-a.md", wantTopic}, env.nodeIDs("doc-a.md", wantTopic))
	assert.Empty(t, env.nodeIDs(staleTopics...), "graph entries of older revisions are removed")
	assert.Len(t, env.auditEvents(), wantEvents, "audit events")
}

// A crash after any step of a first index is repaired by running again.
func TestCrash_FirstIndex(t *testing.T) {
	for _, step := range allSteps {
		t.Run(step, func(t *testing.T) {
			env := newEnv(t)
			src := newFakeSource()
			src.put("a.md", "alpha one\n\nalpha two")

			eng := env.newEngine(baseConfig(), src)
			fired := crashAfter(eng, step)
			_, err := eng.Sync(context.Background(), ingest.SyncOptions{})
			require.ErrorIs(t, err, ingest.ErrInjectedCrash)
			require.True(t, fired.Load(), "the step ran")

			res, err := env.newEngine(baseConfig(), src).Sync(context.Background(), ingest.SyncOptions{})
			require.NoError(t, err)
			assert.Equal(t, 1, res.Discovered, "the cursor did not move past the crash")
			assertConverged(t, env, []string{"alpha one", "alpha two"}, "topic-alpha", nil, 1)
			assert.Len(t, env.all(), 2, "the rerun reused the crashed attempt's ids")
			assert.Len(t, env.artifacts(), 1)

			// And it stays converged.
			res, err = env.newEngine(baseConfig(), src).Sync(context.Background(), ingest.SyncOptions{})
			require.NoError(t, err)
			assert.Zero(t, res.Discovered)
			assert.Len(t, env.auditEvents(), 1)
		})
	}
}

// A crash after any step of replacing a revision leaves exactly the new
// revision live once it is run again.
func TestCrash_ChangedRevision(t *testing.T) {
	for _, step := range allSteps {
		t.Run(step, func(t *testing.T) {
			env := newEnv(t)
			src := newFakeSource()
			src.put("a.md", "alpha one\n\nalpha two")
			_, err := env.newEngine(baseConfig(), src).Sync(context.Background(), ingest.SyncOptions{})
			require.NoError(t, err)

			src.put("a.md", "beta changed")
			eng := env.newEngine(baseConfig(), src)
			crashAfter(eng, step)
			_, err = eng.Sync(context.Background(), ingest.SyncOptions{})
			require.ErrorIs(t, err, ingest.ErrInjectedCrash)

			_, err = env.newEngine(baseConfig(), src).Sync(context.Background(), ingest.SyncOptions{})
			require.NoError(t, err)
			assertConverged(t, env, []string{"beta changed"}, "topic-beta", []string{"topic-alpha"}, 2)
			assert.Len(t, env.all(), 3, "two retired, one live; none duplicated")
		})
	}
}

// The source moves on while a crashed revision is half written: the half
// written one must not stay live for good (P6).
func TestCrash_SourceMovesOn(t *testing.T) {
	for _, step := range []string{ingest.StepUpsert, ingest.StepIntent, ingest.StepGraph, ingest.StepRetire, ingest.StepAudit} {
		t.Run(step, func(t *testing.T) {
			env := newEnv(t)
			src := newFakeSource()
			src.put("a.md", "alpha one")
			_, err := env.newEngine(baseConfig(), src).Sync(context.Background(), ingest.SyncOptions{})
			require.NoError(t, err)

			src.put("a.md", "beta two") // revision 2 crashes
			eng := env.newEngine(baseConfig(), src)
			crashAfter(eng, step)
			_, err = eng.Sync(context.Background(), ingest.SyncOptions{})
			require.ErrorIs(t, err, ingest.ErrInjectedCrash)

			src.put("a.md", "gamma three") // by the time we run again it is revision 3
			_, err = env.newEngine(baseConfig(), src).Sync(context.Background(), ingest.SyncOptions{})
			require.NoError(t, err)

			assert.Equal(t, []string{"gamma three"}, env.contents(), "revision 2 must not stay live")
			assert.Equal(t, []string{"doc-a.md", "topic-gamma"}, env.nodeIDs("doc-a.md", "topic-gamma"))
			assert.Empty(t, env.nodeIDs("topic-alpha", "topic-beta"))
			assert.Len(t, env.all(), 3)
		})
	}
}

// A crash while handling a deletion is repaired too.
func TestCrash_Delete(t *testing.T) {
	for _, step := range []string{ingest.StepRetire, ingest.StepAudit, ingest.StepCommit} {
		t.Run(step, func(t *testing.T) {
			env := newEnv(t)
			src := newFakeSource()
			src.put("a.md", "alpha one")
			_, err := env.newEngine(baseConfig(), src).Sync(context.Background(), ingest.SyncOptions{})
			require.NoError(t, err)

			src.remove("a.md")
			eng := env.newEngine(baseConfig(), src)
			crashAfter(eng, step)
			_, err = eng.Sync(context.Background(), ingest.SyncOptions{})
			require.ErrorIs(t, err, ingest.ErrInjectedCrash)

			res, err := env.newEngine(baseConfig(), src).Sync(context.Background(), ingest.SyncOptions{})
			require.NoError(t, err)
			assert.Equal(t, 1, res.Discovered)
			assert.Empty(t, env.contents())
			assert.Empty(t, env.nodeIDs("doc-a.md", "topic-alpha"))
			assert.Len(t, env.auditEvents(), 2, "one for the index, one for the delete")
		})
	}
}

// A failure that is not a crash (the connector is down) is noted in the item's
// state and does not damage what is already live.
func TestFailure_KeepsLiveRevision(t *testing.T) {
	env := newEnv(t)
	src := newFakeSource()
	src.put("a.md", "alpha one")
	eng := env.newEngine(baseConfig(), src)
	sync1(t, eng, ingest.SyncOptions{})

	src.put("a.md", "beta two")
	src.failFetch["a.md"] = assert.AnError
	res := sync1(t, eng, ingest.SyncOptions{})
	assert.Equal(t, 1, res.Retry)
	assert.Equal(t, []string{"alpha one"}, env.contents(), "the old revision stays live while the new one cannot be fetched")

	delete(src.failFetch, "a.md")
	res = sync1(t, eng, ingest.SyncOptions{})
	assert.Equal(t, 1, res.Retried)
	assert.Equal(t, []string{"beta two"}, env.contents())
}
