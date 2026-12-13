package telemetry_test

import (
	"io"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/config"
	"github.com/vibed-project/mindD/internal/ingest"
	"github.com/vibed-project/mindD/internal/obs"
	"github.com/vibed-project/mindD/internal/plane/telemetry"
)

func scrape(t *testing.T, ms *obs.MetricsSetup) string {
	t.Helper()
	rec := httptest.NewRecorder()
	ms.HTTPHandler.ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	b, err := io.ReadAll(rec.Result().Body)
	require.NoError(t, err)
	return string(b)
}

// The series have the names the operator documentation promises.
func TestIngestMetrics(t *testing.T) {
	ms, err := obs.SetupMetrics(config.MetricsConfig{Exporter: "prometheus"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = ms.Shutdown(t.Context()) })
	m, err := telemetry.NewIngest(ms.MeterProvider)
	require.NoError(t, err)

	m.Item("docs", ingest.OutcomeIndexed)
	m.Item("docs", ingest.OutcomeIndexed)
	m.Item("docs", ingest.OutcomeFailed)
	m.Bytes("docs", 2048)
	m.Step("docs", "upsert", 120*time.Millisecond)
	m.Synced("docs")

	out := scrape(t, ms)
	assert.Contains(t, out, `mindd_ingest_items_total{`)
	assert.Regexp(t, `mindd_ingest_items_total\{[^}]*outcome="indexed"[^}]*source="docs"[^}]*\} 2`, out)
	assert.Regexp(t, `mindd_ingest_items_total\{[^}]*outcome="failed"[^}]*\} 1`, out)
	assert.Regexp(t, `mindd_ingest_bytes_total\{[^}]*source="docs"[^}]*\} 2048`, out)
	assert.Regexp(t, `mindd_ingest_step_duration_seconds_count\{[^}]*source="docs"[^}]*step="upsert"[^}]*\} 1`, out)
	assert.Regexp(t, `mindd_ingest_lag_seconds\{[^}]*source="docs"[^}]*\} [0-9.e-]+`, out)
}

// A source that has never synced reports no lag, rather than a misleading zero.
func TestIngestMetrics_NoLagBeforeFirstSync(t *testing.T) {
	ms, err := obs.SetupMetrics(config.MetricsConfig{Exporter: "prometheus"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = ms.Shutdown(t.Context()) })
	m, err := telemetry.NewIngest(ms.MeterProvider)
	require.NoError(t, err)
	m.Item("docs", ingest.OutcomeUnchanged)
	assert.NotContains(t, scrape(t, ms), "mindd_ingest_lag_seconds{")
}

func TestContextMetrics(t *testing.T) {
	ms, err := obs.SetupMetrics(config.MetricsConfig{Exporter: "prometheus"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = ms.Shutdown(t.Context()) })
	m, err := telemetry.NewContext(ms.MeterProvider)
	require.NoError(t, err)

	m.Lane("semantic", 20*time.Millisecond, "OK")
	m.Lane("graph", 5*time.Millisecond, "PERMISSION_DENIED")
	m.Recall(30*time.Millisecond, map[string]int{"passage": 3, "entity": 1}, 4)
	m.Recall(10*time.Millisecond, map[string]int{}, 0)

	out := scrape(t, ms)
	assert.Regexp(t, `mindd_context_recall_duration_seconds_count\{[^}]*lane="semantic"[^}]*\} 1`, out)
	assert.Regexp(t, `mindd_context_recall_duration_seconds_count\{[^}]*lane="all"[^}]*\} 2`, out)
	assert.Regexp(t, `mindd_context_recall_items_total\{[^}]*kind="passage"[^}]*\} 3`, out)
	assert.Regexp(t, `mindd_context_recall_empty_total\{[^}]*\} 1`, out)
	assert.Regexp(t, `mindd_context_lane_errors_total\{[^}]*code="PERMISSION_DENIED"[^}]*lane="graph"[^}]*\} 1`, out)
	assert.NotRegexp(t, `mindd_context_lane_errors_total\{[^}]*lane="semantic"`, out)
	assert.Regexp(t, `mindd_context_budget_dropped_total\{[^}]*\} 4`, out)
}
