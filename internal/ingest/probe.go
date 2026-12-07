package ingest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	artifactv1 "github.com/vibed-project/mindD/gen/mindd/artifact/v1"
	graphv1 "github.com/vibed-project/mindD/gen/mindd/graph/v1"
	kvv1 "github.com/vibed-project/mindD/gen/mindd/kv/v1"
	leasev1 "github.com/vibed-project/mindD/gen/mindd/lease/v1"
	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
)

// Problem is something that will stop a source from working.
type Problem struct {
	Namespace string
	Block     string
	Err       error
}

func (p Problem) Error() string {
	return fmt.Sprintf("%s namespace %q: %v", p.Block, p.Namespace, p.Err)
}

// Probe checks, with read-only calls, that the token reaches every namespace
// the source uses. It cannot test the audit namespace: the ingest token may
// only append to it, and a probe must not write.
func (e *Engine) Probe(ctx context.Context) []Problem {
	cfg := e.Config
	var out []Problem
	check := func(block, ns string, call func(ctx context.Context) error) {
		if ns == "" {
			return
		}
		err := e.do(ctx, call)
		// A missing key or node means the namespace answered; a missing
		// namespace does not.
		if err != nil && (status.Code(err) != codes.NotFound || strings.Contains(status.Convert(err).Message(), "not configured")) {
			out = append(out, Problem{Namespace: ns, Block: block, Err: describe(err)})
		}
	}
	check("kv", cfg.State, func(ctx context.Context) error {
		_, err := e.Client.KV().Get(ctx, &kvv1.GetRequest{Namespace: cfg.State, Key: cfg.cursorKey()})
		return err
	})
	check("lease", cfg.Lease, func(ctx context.Context) error {
		_, err := e.Client.Lease().Inspect(ctx, &leasev1.InspectRequest{Namespace: cfg.Lease, Key: cfg.leaseKey()})
		return err
	})
	check("artifact", cfg.Artifact, func(ctx context.Context) error {
		s, err := e.Client.Artifact().List(ctx, &artifactv1.ListRequest{Namespace: cfg.Artifact, Limit: 1})
		if err != nil {
			return err
		}
		return drain(s.Recv)
	})
	check("semantic", cfg.Semantic, func(ctx context.Context) error {
		s, err := e.Client.Semantic().Scan(ctx, &semanticv1.ScanRequest{Namespace: cfg.Semantic, Limit: 1})
		if err != nil {
			return err
		}
		return drain(s.Recv)
	})
	check("graph", cfg.Graph, func(ctx context.Context) error {
		_, err := e.Client.Graph().GetNode(ctx, &graphv1.GetNodeRequest{Namespace: cfg.Graph, Id: "mindd-ingest-probe"})
		return err
	})
	return out
}

// drain reads a stream to its end, so that a refusal that arrives after the
// first message is not missed.
func drain[T any](recv func() (*T, error)) error {
	for {
		if _, err := recv(); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

// describe turns a gRPC refusal into words an operator can act on.
func describe(err error) error {
	switch status.Code(err) {
	case codes.PermissionDenied:
		return fmt.Errorf("the token is not allowed here (%s)", status.Convert(err).Message())
	case codes.Unauthenticated:
		return fmt.Errorf("the server did not accept the token (%s)", status.Convert(err).Message())
	case codes.Unavailable:
		return fmt.Errorf("the server is not reachable (%s)", status.Convert(err).Message())
	}
	if m := status.Convert(err).Message(); strings.Contains(m, "not configured") {
		return fmt.Errorf("the server has no such namespace")
	}
	return err
}

// SampleItem is what the pipeline would make of one item. Nothing is written.
type SampleItem struct {
	Item    Item
	Chunks  int
	Nodes   int
	Edges   int
	Preview string // the start of the first chunk
	Err     error
}

// Sample runs up to n items from the start of the source through the
// connector, extractor and shaper, and reports what they would produce.
// It writes nothing and reads no state, so it is safe to run beside a live
// deployment, and it shows the mapping before the first real sync.
func (e *Engine) Sample(ctx context.Context, n int) ([]SampleItem, error) {
	var items []Item
	_, err := e.Connector.Discover(ctx, "", func(it Item) error {
		if len(items) >= n {
			return ErrStopDiscovery
		}
		if !it.Deleted {
			items = append(items, it)
		}
		return nil
	})
	if err != nil && !errors.Is(err, ErrStopDiscovery) {
		return nil, fmt.Errorf("discover: %w", err)
	}
	out := make([]SampleItem, 0, len(items))
	for _, it := range items {
		s := SampleItem{Item: it}
		s.Err = e.sample(ctx, it, &s)
		out = append(out, s)
	}
	return out, nil
}

func (e *Engine) sample(ctx context.Context, it Item, s *SampleItem) error {
	rc, err := e.Connector.Fetch(ctx, it)
	if err != nil {
		return fmt.Errorf("fetch: %w", err)
	}
	defer func() { _ = rc.Close() }()
	data, err := io.ReadAll(io.LimitReader(rc, e.Config.MaxItemBytes+1))
	if err != nil {
		return fmt.Errorf("fetch: %w", err)
	}
	if int64(len(data)) > e.Config.MaxItemBytes {
		return fmt.Errorf("item is over max_item_bytes %d", e.Config.MaxItemBytes)
	}
	doc, err := e.Extractor.Extract(ctx, it, strings.NewReader(string(data)))
	if err != nil {
		return fmt.Errorf("extract: %w", err)
	}
	b, err := e.Shaper.Shape(ctx, it, doc)
	if err != nil {
		return fmt.Errorf("shape: %w", err)
	}
	s.Chunks, s.Nodes, s.Edges = len(b.Records), len(b.Nodes), len(b.Edges)
	if len(b.Records) > 0 {
		s.Preview = preview(b.Records[0].GetContent())
	}
	if s.Chunks > e.Config.MaxChunksPerItem {
		return fmt.Errorf("item makes %d chunks, over max_chunks_per_item %d", s.Chunks, e.Config.MaxChunksPerItem)
	}
	return nil
}

func preview(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > 80 {
		return string(r[:80]) + "…"
	}
	return s
}
