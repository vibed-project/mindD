// Package telemetry measures the context plane's binaries.
package telemetry

import (
	"context"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/vibed-project/mindD/internal/ingest"
)

// Ingest records the pipeline's measurements. It implements ingest.Recorder.
//
// With the Prometheus exporter the series are
//
//	mindd_ingest_items_total{source,outcome}
//	mindd_ingest_bytes_total{source}
//	mindd_ingest_step_duration_seconds{source,step}
//	mindd_ingest_lag_seconds{source}
//
// The lag is the time since the source last synced without error, so a source
// that keeps failing or whose syncs stop shows a growing value. It is absent
// until the first success.
type Ingest struct {
	items metric.Int64Counter
	bytes metric.Int64Counter
	steps metric.Float64Histogram

	mu     sync.Mutex
	synced map[string]time.Time
	now    func() time.Time
}

var _ ingest.Recorder = (*Ingest)(nil)

// NewIngest registers the instruments on mp. A no-op provider makes every call
// do nothing.
func NewIngest(mp metric.MeterProvider) (*Ingest, error) {
	m := mp.Meter("mindd/ingest")
	items, err := m.Int64Counter("mindd.ingest.items",
		metric.WithDescription("Items processed, by source and outcome (indexed, unchanged, deleted, retry, failed)."))
	if err != nil {
		return nil, err
	}
	bytes, err := m.Int64Counter("mindd.ingest.bytes",
		metric.WithDescription("Raw bytes fetched and stored, by source."))
	if err != nil {
		return nil, err
	}
	steps, err := m.Float64Histogram("mindd.ingest.step.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Time spent in each step of the pipeline."),
		metric.WithExplicitBucketBoundaries(0.005, 0.025, 0.1, 0.5, 2, 10, 60))
	if err != nil {
		return nil, err
	}
	t := &Ingest{items: items, bytes: bytes, steps: steps, synced: map[string]time.Time{}, now: time.Now}
	lag, err := m.Float64ObservableGauge("mindd.ingest.lag",
		metric.WithUnit("s"),
		metric.WithDescription("Seconds since the source last synced without error."))
	if err != nil {
		return nil, err
	}
	_, err = m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		t.mu.Lock()
		defer t.mu.Unlock()
		for src, at := range t.synced {
			o.ObserveFloat64(lag, t.now().Sub(at).Seconds(), metric.WithAttributes(attribute.String("source", src)))
		}
		return nil
	}, lag)
	if err != nil {
		return nil, err
	}
	return t, nil
}

func (t *Ingest) Item(source string, outcome ingest.Outcome) {
	t.items.Add(context.Background(), 1, metric.WithAttributes(
		attribute.String("source", source), attribute.String("outcome", string(outcome))))
}

func (t *Ingest) Bytes(source string, n int64) {
	t.bytes.Add(context.Background(), n, metric.WithAttributes(attribute.String("source", source)))
}

func (t *Ingest) Step(source, step string, d time.Duration) {
	t.steps.Record(context.Background(), d.Seconds(), metric.WithAttributes(
		attribute.String("source", source), attribute.String("step", step)))
}

func (t *Ingest) Synced(source string) {
	t.mu.Lock()
	t.synced[source] = t.now()
	t.mu.Unlock()
}
