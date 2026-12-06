package ingest

import (
	"context"
	"fmt"
	"maps"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/vibed-project/mindD/gen/mindd/common/v1"
	graphv1 "github.com/vibed-project/mindD/gen/mindd/graph/v1"
	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
	"github.com/vibed-project/mindD/pkg/client"
)

// maxRefs is how many derived_from references one record may carry.
const maxRefs = 16

// finish gives a shaper's output its identity and lineage, and checks its size.
func (e *Engine) finish(b *Batch, it Item, docID string, p Pending, anchor *commonv1.Ref) error {
	if len(b.Records) > e.Config.MaxChunksPerItem {
		return Permanent(fmt.Errorf("item made %d chunks, over max_chunks_per_item %d", len(b.Records), e.Config.MaxChunksPerItem))
	}
	for i, r := range b.Records {
		if r == nil {
			return Permanent(fmt.Errorf("shaper returned a nil record at %d", i))
		}
		r.Id = fmt.Sprintf("%s.%s.%d", docID, p.DocRev, i)
		r.DocId = docID
		r.ChunkIndex = uint32(i)
		r.Uri = it.URI
		if r.ContentType == "" {
			r.ContentType = it.ContentType
		}
		meta := maps.Clone(r.Metadata)
		if meta == nil {
			meta = map[string]string{}
		}
		meta["doc_id"], meta["doc_rev"], meta["source"] = docID, p.DocRev, e.Config.Source
		r.Metadata = meta
		refs, err := anchored(r.DerivedFrom, anchor)
		if err != nil {
			return Permanent(fmt.Errorf("record %d: %w", i, err))
		}
		r.DerivedFrom = refs
	}
	for _, n := range b.Nodes {
		if n == nil || n.Id == "" {
			return Permanent(fmt.Errorf("shaper returned a graph node without an id"))
		}
		refs, err := anchored(n.DerivedFrom, anchor)
		if err != nil {
			return Permanent(fmt.Errorf("node %q: %w", n.Id, err))
		}
		n.DerivedFrom = refs
	}
	for _, ed := range b.Edges {
		if ed == nil || ed.Id == "" {
			return Permanent(fmt.Errorf("shaper returned a graph edge without an id"))
		}
	}
	if (len(b.Nodes)+len(b.Edges) > 0) && e.Config.Graph == "" {
		return Permanent(fmt.Errorf("the pipeline produced graph entries but the source has no graph namespace"))
	}
	return nil
}

// anchored completes refs: an entry with no block stands for the raw artifact.
func anchored(refs []*commonv1.Ref, anchor *commonv1.Ref) ([]*commonv1.Ref, error) {
	out := make([]*commonv1.Ref, 0, len(refs)+1)
	for _, r := range refs {
		if r.GetBlock() != "" {
			out = append(out, r)
			continue
		}
		c := proto.Clone(anchor).(*commonv1.Ref)
		c.Fragment = r.GetFragment()
		out = append(out, c)
	}
	if len(out) == 0 {
		out = append(out, proto.Clone(anchor).(*commonv1.Ref))
	}
	if len(out) > maxRefs {
		return nil, fmt.Errorf("%d derived_from references, at most %d", len(out), maxRefs)
	}
	return out, nil
}

func nodeIDs(ns []*graphv1.Node) []string {
	ids := make([]string, 0, len(ns))
	for _, n := range ns {
		ids = append(ids, n.GetId())
	}
	return ids
}

func edgeIDs(es []*graphv1.Edge) []string {
	ids := make([]string, 0, len(es))
	for _, e := range es {
		ids = append(ids, e.GetId())
	}
	return ids
}

// MindSink is the Sink that writes through mindD's public API.
type MindSink struct {
	Client   *client.Client
	Semantic string
	Graph    string
	// Do wraps every call, to retry the ones that may be retried. Nil calls
	// straight through.
	Do func(ctx context.Context, fn func(context.Context) error) error
}

func (s *MindSink) do(ctx context.Context, fn func(context.Context) error) error {
	if s.Do == nil {
		return fn(ctx)
	}
	return s.Do(ctx, fn)
}

func (s *MindSink) WriteRecords(ctx context.Context, records []*semanticv1.Record) error {
	for start := 0; start < len(records); start += upsertBatch {
		chunk := records[start:min(start+upsertBatch, len(records))]
		err := s.do(ctx, func(ctx context.Context) error {
			_, err := s.Client.Semantic().Upsert(ctx, &semanticv1.UpsertRequest{Namespace: s.Semantic, Records: chunk})
			return err
		})
		if err != nil {
			return fmt.Errorf("upsert records: %w", err)
		}
	}
	return nil
}

func (s *MindSink) WriteGraph(ctx context.Context, nodes []*graphv1.Node, edges []*graphv1.Edge) error {
	if len(nodes) > 0 {
		err := s.do(ctx, func(ctx context.Context) error {
			_, err := s.Client.Graph().UpsertNodes(ctx, &graphv1.UpsertNodesRequest{Namespace: s.Graph, Nodes: nodes})
			return err
		})
		if err != nil {
			return fmt.Errorf("upsert nodes: %w", err)
		}
	}
	if len(edges) > 0 {
		err := s.do(ctx, func(ctx context.Context) error {
			_, err := s.Client.Graph().UpsertEdges(ctx, &graphv1.UpsertEdgesRequest{Namespace: s.Graph, Edges: edges})
			return err
		})
		if err != nil {
			return fmt.Errorf("upsert edges: %w", err)
		}
	}
	return nil
}

// expireAll repeats an Expire until it affects fewer records than its cap.
//
// The metadata filter names the document as well as DocId on purpose: a server
// older than the doc_id field ignores DocId, and with a filter that did not
// name the document it would reach every record in the namespace.
func (s *MindSink) expireAll(ctx context.Context, filter map[string]string, docID string, action semanticv1.ExpireAction) error {
	for {
		var resp *semanticv1.ExpireResponse
		err := s.do(ctx, func(ctx context.Context) (err error) {
			resp, err = s.Client.Semantic().Expire(ctx, &semanticv1.ExpireRequest{
				Namespace: s.Semantic, Filter: filter, DocId: docID, Action: action, MaxRows: expireBatch,
			})
			return err
		})
		if err != nil {
			return err
		}
		if resp.GetAffected() < expireBatch {
			return nil
		}
	}
}

func (s *MindSink) Retire(ctx context.Context, docID, docRev string) error {
	return s.expireAll(ctx, map[string]string{"doc_id": docID, "doc_rev": docRev}, docID,
		semanticv1.ExpireAction_EXPIRE_ACTION_INVALIDATE)
}

func (s *MindSink) Purge(ctx context.Context, docID string) error {
	return s.expireAll(ctx, map[string]string{"doc_id": docID}, docID, semanticv1.ExpireAction_EXPIRE_ACTION_HARD_DELETE)
}

func (s *MindSink) DeleteGraph(ctx context.Context, nodes, edges []string) error {
	for _, id := range edges {
		err := s.do(ctx, func(ctx context.Context) error {
			_, err := s.Client.Graph().DeleteEdge(ctx, &graphv1.DeleteEdgeRequest{Namespace: s.Graph, Id: id})
			return err
		})
		if err != nil {
			return fmt.Errorf("delete edge %s: %w", id, err)
		}
	}
	for _, id := range nodes {
		err := s.do(ctx, func(ctx context.Context) error {
			_, err := s.Client.Graph().DeleteNode(ctx, &graphv1.DeleteNodeRequest{Namespace: s.Graph, Id: id, Cascade: true})
			return err
		})
		if err != nil {
			return fmt.Errorf("delete node %s: %w", id, err)
		}
	}
	return nil
}
