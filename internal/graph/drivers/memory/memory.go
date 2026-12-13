// Package memory implements an in-memory graph driver: nodes and edges in maps
// with out/in adjacency for bounded traversal. It is the reference driver and
// conformance baseline; production deployments use a real graph backend.
package memory

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/vibed-project/mindD/internal/graph"
	"github.com/vibed-project/mindD/internal/lineage"
)

// nsData holds one namespace's nodes, edges, and adjacency. out[n] is the set
// of edge ids whose From is n; in[n] is the set whose To is n.
type nsData struct {
	nodes map[string]graph.Node
	edges map[string]graph.Edge
	out   map[string]map[string]struct{}
	in    map[string]map[string]struct{}
}

func newNSData() *nsData {
	return &nsData{
		nodes: map[string]graph.Node{},
		edges: map[string]graph.Edge{},
		out:   map[string]map[string]struct{}{},
		in:    map[string]map[string]struct{}{},
	}
}

// Options configures a Driver.
type Options struct {
	NowFunc func() time.Time
}

// Driver is an in-memory graph driver, partitioned by namespace. Safe for
// concurrent use.
type Driver struct {
	mu  sync.RWMutex
	ns  map[string]*nsData
	now func() time.Time
}

// New builds a Driver.
func New(opts Options) *Driver {
	d := &Driver{ns: map[string]*nsData{}, now: time.Now}
	if opts.NowFunc != nil {
		d.now = opts.NowFunc
	}
	return d
}

func (d *Driver) Close() error { return nil }

// Size returns the number of nodes in namespace (the graph's item count;
// edges are relationships, not counted here).
func (d *Driver) Size(_ context.Context, namespace string) (int64, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if s := d.ns[namespace]; s != nil {
		return int64(len(s.nodes)), nil
	}
	return 0, nil
}

// space returns the namespace partition, creating it if absent. Caller holds
// the write lock.
func (d *Driver) space(namespace string) *nsData {
	s := d.ns[namespace]
	if s == nil {
		s = newNSData()
		d.ns[namespace] = s
	}
	return s
}

func (d *Driver) UpsertNodes(_ context.Context, namespace string, nodes []graph.Node) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	s := d.space(namespace)
	for _, n := range nodes {
		stored := graph.Node{
			ID:          n.ID,
			Labels:      cloneStrings(n.Labels),
			Props:       cloneMap(n.Props),
			CreatedAt:   n.CreatedAt,
			DerivedFrom: slices.Clone(n.DerivedFrom),
		}
		if stored.CreatedAt.IsZero() {
			if existing, ok := s.nodes[n.ID]; ok {
				stored.CreatedAt = existing.CreatedAt // preserve on update
			} else {
				stored.CreatedAt = d.now().UTC()
			}
		}
		s.nodes[n.ID] = stored
	}
	return nil
}

func (d *Driver) UpsertEdges(_ context.Context, namespace string, edges []graph.Edge) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	s := d.space(namespace)
	for _, e := range edges {
		if old, ok := s.edges[e.ID]; ok {
			detach(s, old) // replacing: drop stale adjacency
		}
		stored := graph.Edge{
			ID: e.ID, Type: e.Type, From: e.From, To: e.To,
			Props: cloneMap(e.Props), CreatedAt: e.CreatedAt,
			ValidFrom: e.ValidFrom, ValidTo: e.ValidTo,
			DerivedFrom: slices.Clone(e.DerivedFrom),
		}
		if stored.CreatedAt.IsZero() {
			stored.CreatedAt = d.now().UTC()
		}
		s.edges[e.ID] = stored
		addAdj(s.out, e.From, e.ID)
		addAdj(s.in, e.To, e.ID)
	}
	return nil
}

func (d *Driver) GetNode(_ context.Context, namespace, id string) (graph.Node, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	s := d.ns[namespace]
	if s == nil {
		return graph.Node{}, graph.ErrNotFound
	}
	n, ok := s.nodes[id]
	if !ok {
		return graph.Node{}, graph.ErrNotFound
	}
	return cloneNode(n), nil
}

func (d *Driver) Neighbors(_ context.Context, namespace string, opts graph.NeighborOptions) ([]graph.Node, []graph.Edge, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	s := d.ns[namespace]
	if s == nil {
		return nil, nil, graph.ErrNotFound
	}
	if _, ok := s.nodes[opts.NodeID]; !ok {
		return nil, nil, graph.ErrNotFound
	}

	typeSet := toSet(opts.EdgeTypes)
	labelSet := toSet(opts.NodeLabels)
	asOf := opts.AsOf
	if asOf.IsZero() {
		asOf = d.now()
	}
	seen := map[string]struct{}{}
	var outNodes []graph.Node
	var outEdges []graph.Edge

	for _, edgeID := range incident(s, opts.NodeID, opts.Direction) {
		if opts.Limit > 0 && uint32(len(outNodes)) >= opts.Limit {
			break
		}
		e := s.edges[edgeID]
		if len(typeSet) > 0 {
			if _, ok := typeSet[e.Type]; !ok {
				continue
			}
		}
		if !e.ValidAt(asOf) || !graph.EdgeInScope(e, opts.KeyPrefixes) {
			continue
		}
		neighborID := otherEndpoint(e, opts.NodeID)
		if neighborID == opts.NodeID {
			continue // self-loop: a node is not its own neighbor (and would
			// otherwise be emitted twice under DirectionBoth)
		}
		n, ok := s.nodes[neighborID]
		if !ok {
			continue
		}
		if len(labelSet) > 0 && !hasAnyLabel(n.Labels, labelSet) {
			continue
		}
		outEdges = append(outEdges, cloneEdge(e))
		if _, dup := seen[neighborID]; !dup {
			seen[neighborID] = struct{}{}
			outNodes = append(outNodes, cloneNode(n))
		}
	}
	return outNodes, outEdges, nil
}

func (d *Driver) Traverse(_ context.Context, namespace string, opts graph.TraverseOptions) (graph.Subgraph, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	s := d.ns[namespace]
	if s == nil {
		return graph.Subgraph{}, graph.ErrNotFound
	}
	start, ok := s.nodes[opts.StartID]
	if !ok {
		return graph.Subgraph{}, graph.ErrNotFound
	}

	typeSet := toSet(opts.EdgeTypes)
	asOf := opts.AsOf
	if asOf.IsZero() {
		asOf = d.now()
	}
	maxNodes := opts.MaxNodes
	if maxNodes == 0 {
		maxNodes = 1
	}

	visited := map[string]struct{}{opts.StartID: {}}
	seenEdge := map[string]struct{}{}
	sub := graph.Subgraph{Nodes: []graph.Node{cloneNode(start)}}
	frontier := []string{opts.StartID}

	for hop := uint32(0); hop < opts.MaxDepth && len(frontier) > 0; hop++ {
		var next []string
		for _, nodeID := range frontier {
			var fan uint32
			for _, edgeID := range incident(s, nodeID, opts.Direction) {
				if opts.FanOut > 0 && fan >= opts.FanOut {
					break // per-node work cap: bound the adjacency scan
				}
				fan++
				e := s.edges[edgeID]
				if len(typeSet) > 0 {
					if _, ok := typeSet[e.Type]; !ok {
						continue
					}
				}
				if !e.ValidAt(asOf) || !graph.EdgeInScope(e, opts.KeyPrefixes) {
					continue
				}
				neighborID := otherEndpoint(e, nodeID)
				if _, done := visited[neighborID]; !done {
					if uint32(len(sub.Nodes)) >= maxNodes {
						continue // node budget spent; don't add a dangling edge
					}
					n, ok := s.nodes[neighborID]
					if !ok {
						continue
					}
					visited[neighborID] = struct{}{}
					sub.Nodes = append(sub.Nodes, cloneNode(n))
					next = append(next, neighborID)
				}
				if opts.MaxEdges > 0 && uint32(len(sub.Edges)) >= opts.MaxEdges {
					continue // edge result budget spent
				}
				if _, dup := seenEdge[edgeID]; !dup {
					seenEdge[edgeID] = struct{}{}
					sub.Edges = append(sub.Edges, cloneEdge(e))
				}
			}
		}
		frontier = next
	}
	return sub, nil
}

// DerivedNodes returns the nodes derived from opts.Ref, in id order.
func (d *Driver) DerivedNodes(_ context.Context, namespace string, opts graph.DerivedOptions) ([]graph.Node, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	s := d.ns[namespace]
	if s == nil {
		return nil, nil
	}
	var ids []string
	for id, n := range s.nodes {
		if id > opts.StartAfter && lineage.Names(n.DerivedFrom, opts.Ref) && graph.InScope(id, opts.KeyPrefixes) {
			ids = append(ids, id)
		}
	}
	var out []graph.Node
	for _, id := range firstSorted(ids, opts.Limit) {
		out = append(out, cloneNode(s.nodes[id]))
	}
	return out, nil
}

// DerivedEdges returns the edges derived from opts.Ref, in id order.
func (d *Driver) DerivedEdges(_ context.Context, namespace string, opts graph.DerivedOptions) ([]graph.Edge, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	s := d.ns[namespace]
	if s == nil {
		return nil, nil
	}
	asOf := opts.AsOf
	if asOf.IsZero() {
		asOf = d.now()
	}
	var ids []string
	for id, e := range s.edges {
		if id > opts.StartAfter && lineage.Names(e.DerivedFrom, opts.Ref) &&
			(opts.IncludeInvalidated || e.ValidAt(asOf)) && graph.EdgeInScope(e, opts.KeyPrefixes) {
			ids = append(ids, id)
		}
	}
	var out []graph.Edge
	for _, id := range firstSorted(ids, opts.Limit) {
		out = append(out, cloneEdge(s.edges[id]))
	}
	return out, nil
}

// firstSorted sorts ids and returns at most limit of them (0 = all).
func firstSorted(ids []string, limit uint32) []string {
	slices.Sort(ids)
	if limit > 0 && uint64(limit) < uint64(len(ids)) {
		ids = ids[:limit]
	}
	return ids
}

func (d *Driver) DeleteNode(_ context.Context, namespace, id string, opts graph.DeleteOptions) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	s := d.ns[namespace]
	if s == nil {
		return false, nil
	}
	if _, ok := s.nodes[id]; !ok {
		return false, nil
	}
	incidentEdges := map[string]struct{}{}
	for eid := range s.out[id] {
		incidentEdges[eid] = struct{}{}
	}
	for eid := range s.in[id] {
		incidentEdges[eid] = struct{}{}
	}
	for eid := range incidentEdges {
		if !graph.EdgeInScope(s.edges[eid], opts.KeyPrefixes) {
			return false, graph.ErrEdgesOutOfScope
		}
	}
	if len(incidentEdges) > 0 && !opts.Cascade {
		return false, graph.ErrEdgesExist
	}
	for eid := range incidentEdges {
		detach(s, s.edges[eid])
		delete(s.edges, eid)
	}
	delete(s.nodes, id)
	return true, nil
}

func (d *Driver) DeleteEdge(_ context.Context, namespace, id string, opts graph.DeleteOptions) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	s := d.ns[namespace]
	if s == nil {
		return false, nil
	}
	e, ok := s.edges[id]
	if !ok || !graph.EdgeInScope(e, opts.KeyPrefixes) {
		return false, nil
	}
	detach(s, e)
	delete(s.edges, id)
	return true, nil
}

// --- helpers ---

func incident(s *nsData, nodeID string, dir graph.Direction) []string {
	var ids []string
	if dir == graph.DirectionOut || dir == graph.DirectionBoth {
		for id := range s.out[nodeID] {
			ids = append(ids, id)
		}
	}
	if dir == graph.DirectionIn || dir == graph.DirectionBoth {
		for id := range s.in[nodeID] {
			ids = append(ids, id)
		}
	}
	return ids
}

func otherEndpoint(e graph.Edge, nodeID string) string {
	if e.From == nodeID {
		return e.To
	}
	return e.From
}

func addAdj(m map[string]map[string]struct{}, node, edgeID string) {
	set := m[node]
	if set == nil {
		set = map[string]struct{}{}
		m[node] = set
	}
	set[edgeID] = struct{}{}
}

func detach(s *nsData, e graph.Edge) {
	if set := s.out[e.From]; set != nil {
		delete(set, e.ID)
		if len(set) == 0 {
			delete(s.out, e.From)
		}
	}
	if set := s.in[e.To]; set != nil {
		delete(set, e.ID)
		if len(set) == 0 {
			delete(s.in, e.To)
		}
	}
}

func toSet(vals []string) map[string]struct{} {
	if len(vals) == 0 {
		return nil
	}
	m := make(map[string]struct{}, len(vals))
	for _, v := range vals {
		m[v] = struct{}{}
	}
	return m
}

func hasAnyLabel(labels []string, want map[string]struct{}) bool {
	for _, l := range labels {
		if _, ok := want[l]; ok {
			return true
		}
	}
	return false
}

func cloneStrings(s []string) []string {
	if s == nil {
		return nil
	}
	out := make([]string, len(s))
	copy(out, s)
	return out
}

func cloneMap(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func cloneNode(n graph.Node) graph.Node {
	n.Labels = cloneStrings(n.Labels)
	n.Props = cloneMap(n.Props)
	n.DerivedFrom = slices.Clone(n.DerivedFrom)
	return n
}

func cloneEdge(e graph.Edge) graph.Edge {
	e.Props = cloneMap(e.Props)
	e.DerivedFrom = slices.Clone(e.DerivedFrom)
	return e
}
