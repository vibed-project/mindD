package telemetry

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/vibed-project/mindD/internal/recall"
)

// Context records recall's measurements. It implements recall.Recorder.
//
// With the Prometheus exporter the series are
//
//	mindd_context_recall_duration_seconds{lane}   lane="all" is the whole call
//	mindd_context_recall_items_total{kind}
//	mindd_context_recall_empty_total
//	mindd_context_lane_errors_total{lane,code}
//	mindd_context_budget_dropped_total
//	mindd_context_token_checks_total{result}     cached, verified, rejected, error, unsupported
type Context struct {
	duration metric.Float64Histogram
	items    metric.Int64Counter
	empty    metric.Int64Counter
	errors   metric.Int64Counter
	dropped  metric.Int64Counter
	checks   metric.Int64Counter
}

var _ recall.Recorder = (*Context)(nil)

// NewContext registers the instruments on mp. A no-op provider makes every
// call do nothing.
func NewContext(mp metric.MeterProvider) (*Context, error) {
	m := mp.Meter("mindd/context")
	var c Context
	var err error
	if c.duration, err = m.Float64Histogram("mindd.context.recall.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Time a recall took, by lane in each namespace, and as a whole (lane=all)."),
		metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5)); err != nil {
		return nil, err
	}
	if c.items, err = m.Int64Counter("mindd.context.recall.items",
		metric.WithDescription("Items returned, by kind.")); err != nil {
		return nil, err
	}
	if c.empty, err = m.Int64Counter("mindd.context.recall.empty",
		metric.WithDescription("Recalls that returned no item.")); err != nil {
		return nil, err
	}
	if c.errors, err = m.Int64Counter("mindd.context.lane.errors",
		metric.WithDescription("Lane reads that failed, by lane and gRPC code.")); err != nil {
		return nil, err
	}
	if c.checks, err = m.Int64Counter("mindd.context.token.checks",
		metric.WithDescription("Caller tokens checked at the edge, by result.")); err != nil {
		return nil, err
	}
	if c.dropped, err = m.Int64Counter("mindd.context.budget.dropped",
		metric.WithDescription("Candidates left out because the budget was full.")); err != nil {
		return nil, err
	}
	return &c, nil
}

// Lane implements recall.Recorder.
func (c *Context) Lane(lane string, d time.Duration, code string) {
	ctx := context.Background()
	c.duration.Record(ctx, d.Seconds(), metric.WithAttributes(attribute.String("lane", lane)))
	if code != "OK" {
		c.errors.Add(ctx, 1, metric.WithAttributes(attribute.String("lane", lane), attribute.String("code", code)))
	}
}

// Recall implements recall.Recorder.
func (c *Context) Recall(d time.Duration, kinds map[string]int, dropped int) {
	ctx := context.Background()
	c.duration.Record(ctx, d.Seconds(), metric.WithAttributes(attribute.String("lane", "all")))
	total := 0
	for kind, n := range kinds {
		c.items.Add(ctx, int64(n), metric.WithAttributes(attribute.String("kind", kind)))
		total += n
	}
	if total == 0 {
		c.empty.Add(ctx, 1)
	}
	if dropped > 0 {
		c.dropped.Add(ctx, int64(dropped))
	}
}

// TokenCheck counts one check of a caller's token at the edge.
func (c *Context) TokenCheck(result string) {
	c.checks.Add(context.Background(), 1, metric.WithAttributes(attribute.String("result", result)))
}
