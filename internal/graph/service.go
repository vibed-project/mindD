package graph

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/vibed-project/mindD/internal/auth"
	"github.com/vibed-project/mindD/internal/lineage"

	graphv1 "github.com/vibed-project/mindD/gen/mindd/graph/v1"
)

const Block = "graph"

// Server-side traversal bounds (ADR-0002 §4/§8). Cost is always capped here,
// independent of policy; policy `cap` rules can additionally reject earlier
// with ResourceExhausted.
const (
	defaultNeighborLimit uint32 = 50
	maxNeighborLimit     uint32 = 1000
	defaultTraverseDepth uint32 = 1
	maxTraverseDepth     uint32 = 5
	defaultTraverseNodes uint32 = 1000
	maxTraverseNodes     uint32 = 10000
	// Fixed hard bounds on traversal result/work — not caller-tunable, so a
	// dense or high-degree region can never blow up the response or the scan.
	maxTraverseEdges  uint32 = 20000
	maxTraverseFanOut uint32 = 1000
)

// Service implements the generated GraphServer.
type Service struct {
	graphv1.UnimplementedGraphServer
	reg             *Registry
	tenantIsolation bool
}

func NewService(reg *Registry, tenantIsolation bool) *Service {
	return &Service{reg: reg, tenantIsolation: tenantIsolation}
}

// resolve authorizes the request and returns the backing driver plus the
// storage namespace to address it by. The storage namespace is the requested
// (config) namespace qualified with the caller's tenant when tenant isolation
// is enabled, so drivers never see cross-tenant data. Resolution and the
// capability scope check both use the config namespace.
//
// The View's Keys hold the token's key_prefixes for the namespace: in graph
// they apply to node ids and edge ids, and an edge is in scope only when its
// id and both endpoints are (see EdgeInScope).
func (s *Service) resolve(ctx context.Context, requested string, op auth.Op) (Driver, auth.View, error) {
	v, err := auth.Authorize(ctx, Block, requested, op, s.tenantIsolation)
	if err != nil {
		return nil, auth.View{}, err
	}
	d, ok := s.reg.Resolve(requested)
	if !ok {
		return nil, auth.View{}, status.Errorf(codes.NotFound, "namespace %q not configured", requested)
	}
	return d, v, nil
}

// checkKeys refuses keys outside a confined token's key prefixes.
func checkKeys(keys auth.KeyFilter, ids ...string) error {
	for _, id := range ids {
		if !keys.Permits(id) {
			return auth.KeyDenied(id)
		}
	}
	return nil
}

func (s *Service) UpsertNodes(ctx context.Context, req *graphv1.UpsertNodesRequest) (*graphv1.UpsertNodesResponse, error) {
	d, view, err := s.resolve(ctx, req.GetNamespace(), auth.OpGraphUpsert)
	if err != nil {
		return nil, err
	}
	pn := req.GetNodes()
	nodes := make([]Node, len(pn))
	ids := make([]string, len(pn))
	for i, n := range pn {
		if n.GetId() == "" {
			return nil, status.Errorf(codes.InvalidArgument, "nodes[%d]: id required", i)
		}
		if err := checkKeys(view.Keys, n.GetId()); err != nil {
			return nil, err
		}
		derivedFrom, err := lineage.ListFromProto(n.GetDerivedFrom())
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "nodes[%d].%v", i, err)
		}
		nodes[i] = Node{
			ID:          n.GetId(),
			Labels:      n.GetLabels(),
			Props:       n.GetProps(),
			CreatedAt:   tsToTime(n.GetCreatedAt()),
			DerivedFrom: derivedFrom,
		}
		ids[i] = n.GetId()
	}
	if err := d.UpsertNodes(ctx, view.Namespace, nodes); err != nil {
		return nil, status.Errorf(codes.Internal, "upsert nodes: %v", err)
	}
	return &graphv1.UpsertNodesResponse{Ids: ids}, nil
}

func (s *Service) UpsertEdges(ctx context.Context, req *graphv1.UpsertEdgesRequest) (*graphv1.UpsertEdgesResponse, error) {
	d, view, err := s.resolve(ctx, req.GetNamespace(), auth.OpGraphUpsert)
	if err != nil {
		return nil, err
	}
	pe := req.GetEdges()
	edges := make([]Edge, len(pe))
	ids := make([]string, len(pe))
	for i, e := range pe {
		if e.GetId() == "" || e.GetType() == "" || e.GetFrom() == "" || e.GetTo() == "" {
			return nil, status.Errorf(codes.InvalidArgument, "edges[%d]: id, type, from, to are all required", i)
		}
		if err := checkKeys(view.Keys, e.GetId(), e.GetFrom(), e.GetTo()); err != nil {
			return nil, err
		}
		derivedFrom, err := lineage.ListFromProto(e.GetDerivedFrom())
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "edges[%d].%v", i, err)
		}
		edges[i] = Edge{
			ID:        e.GetId(),
			Type:      e.GetType(),
			From:      e.GetFrom(),
			To:        e.GetTo(),
			Props:     e.GetProps(),
			CreatedAt: tsToTime(e.GetCreatedAt()),
			ValidFrom: tsToTime(e.GetValidFrom()),
			ValidTo:   tsToTime(e.GetValidTo()),

			DerivedFrom: derivedFrom,
		}
		ids[i] = e.GetId()
	}
	if err := d.UpsertEdges(ctx, view.Namespace, edges); err != nil {
		return nil, status.Errorf(codes.Internal, "upsert edges: %v", err)
	}
	return &graphv1.UpsertEdgesResponse{Ids: ids}, nil
}

func (s *Service) GetNode(ctx context.Context, req *graphv1.GetNodeRequest) (*graphv1.Node, error) {
	if req.GetId() == "" {
		return nil, status.Error(codes.InvalidArgument, "id required")
	}
	d, view, err := s.resolve(ctx, req.GetNamespace(), auth.OpGraphGet)
	if err != nil {
		return nil, err
	}
	if err := checkKeys(view.Keys, req.GetId()); err != nil {
		return nil, err
	}
	n, err := d.GetNode(ctx, view.Namespace, req.GetId())
	if errors.Is(err, ErrNotFound) {
		return nil, status.Errorf(codes.NotFound, "node %q not found", req.GetId())
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get node: %v", err)
	}
	return nodeToProto(n), nil
}

func (s *Service) Neighbors(ctx context.Context, req *graphv1.NeighborsRequest) (*graphv1.NeighborsResponse, error) {
	if req.GetNodeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id required")
	}
	d, view, err := s.resolve(ctx, req.GetNamespace(), auth.OpGraphQuery)
	if err != nil {
		return nil, err
	}
	if err := checkKeys(view.Keys, req.GetNodeId()); err != nil {
		return nil, err
	}
	nodes, edges, err := d.Neighbors(ctx, view.Namespace, NeighborOptions{
		NodeID:     req.GetNodeId(),
		EdgeTypes:  req.GetEdgeTypes(),
		Direction:  directionFromProto(req.GetDirection()),
		NodeLabels: req.GetNodeLabels(),
		Limit:      clamp(req.GetLimit(), defaultNeighborLimit, maxNeighborLimit),
		AsOf:       tsToTime(req.GetAsOf()),

		KeyPrefixes: view.Keys.Prefixes,
	})
	if errors.Is(err, ErrNotFound) {
		return nil, status.Errorf(codes.NotFound, "node %q not found", req.GetNodeId())
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "neighbors: %v", err)
	}
	return &graphv1.NeighborsResponse{Nodes: nodesToProto(nodes), Edges: edgesToProto(edges)}, nil
}

func (s *Service) Traverse(ctx context.Context, req *graphv1.TraverseRequest) (*graphv1.Subgraph, error) {
	if req.GetStartId() == "" {
		return nil, status.Error(codes.InvalidArgument, "start_id required")
	}
	d, view, err := s.resolve(ctx, req.GetNamespace(), auth.OpGraphQuery)
	if err != nil {
		return nil, err
	}
	if err := checkKeys(view.Keys, req.GetStartId()); err != nil {
		return nil, err
	}
	sub, err := d.Traverse(ctx, view.Namespace, TraverseOptions{
		StartID:   req.GetStartId(),
		EdgeTypes: req.GetEdgeTypes(),
		Direction: directionFromProto(req.GetDirection()),
		MaxDepth:  clamp(req.GetDepth(), defaultTraverseDepth, maxTraverseDepth),
		MaxNodes:  clamp(req.GetMaxNodes(), defaultTraverseNodes, maxTraverseNodes),
		MaxEdges:  maxTraverseEdges,
		FanOut:    maxTraverseFanOut,
		AsOf:      tsToTime(req.GetAsOf()),

		KeyPrefixes: view.Keys.Prefixes,
	})
	if errors.Is(err, ErrNotFound) {
		return nil, status.Errorf(codes.NotFound, "node %q not found", req.GetStartId())
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "traverse: %v", err)
	}
	return &graphv1.Subgraph{Nodes: nodesToProto(sub.Nodes), Edges: edgesToProto(sub.Edges)}, nil
}

// Page-token sections of Graph/ListDerived: all matching nodes come before any
// matching edge.
const (
	derivedNodePage = 'n'
	derivedEdgePage = 'e'
)

func (s *Service) ListDerived(ctx context.Context, req *graphv1.ListDerivedRequest) (*graphv1.ListDerivedResponse, error) {
	ref := lineage.FromProto(req.GetRef())
	if err := ref.Validate(); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "ref: %v", err)
	}
	section, startAfter := byte(derivedNodePage), ""
	if token := req.GetPageToken(); token != "" {
		kind, last, err := lineage.ParsePageToken(token)
		if err != nil || (kind != derivedNodePage && kind != derivedEdgePage) {
			return nil, status.Error(codes.InvalidArgument, lineage.ErrPageToken.Error())
		}
		section, startAfter = kind, last
	}
	d, view, err := s.resolve(ctx, req.GetNamespace(), auth.OpGraphQuery)
	if err != nil {
		return nil, err
	}
	ns := view.Namespace

	// limit bounds nodes and edges together. Each read asks for one more than
	// there is room for, to learn whether another page follows.
	limit := int(lineage.PageSize(req.GetLimit()))
	opts := DerivedOptions{
		Ref:                ref,
		StartAfter:         startAfter,
		AsOf:               tsToTime(req.GetAsOf()),
		IncludeInvalidated: req.GetIncludeInvalidated(),
		KeyPrefixes:        view.Keys.Prefixes,
	}
	var (
		nodes []Node
		edges []Edge
		next  string
	)
	if section == derivedNodePage {
		opts.Limit = uint32(limit) + 1 // #nosec G115 -- capped by PageSize
		if nodes, err = d.DerivedNodes(ctx, ns, opts); err != nil {
			return nil, status.Errorf(codes.Internal, "list derived nodes: %v", err)
		}
		if len(nodes) > limit {
			nodes = nodes[:limit]
			next = lineage.PageToken(derivedNodePage, nodes[limit-1].ID)
		}
		opts.StartAfter = "" // the edges start from the beginning
	}
	if next == "" {
		room := limit - len(nodes)
		opts.Limit = uint32(room) + 1 // #nosec G115 -- 0 <= room <= limit
		if edges, err = d.DerivedEdges(ctx, ns, opts); err != nil {
			return nil, status.Errorf(codes.Internal, "list derived edges: %v", err)
		}
		if len(edges) > room {
			edges = edges[:room]
			last := "" // the nodes filled the page: no edge sent yet
			if room > 0 {
				last = edges[room-1].ID
			}
			next = lineage.PageToken(derivedEdgePage, last)
		}
	}

	resp := &graphv1.ListDerivedResponse{NextPageToken: next}
	for _, n := range nodes {
		resp.NodeIds = append(resp.NodeIds, n.ID)
	}
	for _, e := range edges {
		resp.EdgeIds = append(resp.EdgeIds, e.ID)
	}
	if req.GetIncludeRecords() {
		resp.Nodes, resp.Edges = nodesToProto(nodes), edgesToProto(edges)
	}
	return resp, nil
}

func (s *Service) DeleteNode(ctx context.Context, req *graphv1.DeleteNodeRequest) (*graphv1.DeleteNodeResponse, error) {
	if req.GetId() == "" {
		return nil, status.Error(codes.InvalidArgument, "id required")
	}
	d, view, err := s.resolve(ctx, req.GetNamespace(), auth.OpGraphDelete)
	if err != nil {
		return nil, err
	}
	if err := checkKeys(view.Keys, req.GetId()); err != nil {
		return nil, err
	}
	existed, err := d.DeleteNode(ctx, view.Namespace, req.GetId(), DeleteOptions{
		Cascade: req.GetCascade(), KeyPrefixes: view.Keys.Prefixes,
	})
	if errors.Is(err, ErrEdgesOutOfScope) {
		return nil, status.Errorf(codes.PermissionDenied, "node %q has edges outside the token's key prefixes", req.GetId())
	}
	if errors.Is(err, ErrEdgesExist) {
		return nil, status.Errorf(codes.FailedPrecondition, "node %q has incident edges; set cascade=true to remove them", req.GetId())
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "delete node: %v", err)
	}
	return &graphv1.DeleteNodeResponse{Existed: existed}, nil
}

func (s *Service) DeleteEdge(ctx context.Context, req *graphv1.DeleteEdgeRequest) (*graphv1.DeleteEdgeResponse, error) {
	if req.GetId() == "" {
		return nil, status.Error(codes.InvalidArgument, "id required")
	}
	d, view, err := s.resolve(ctx, req.GetNamespace(), auth.OpGraphDelete)
	if err != nil {
		return nil, err
	}
	if err := checkKeys(view.Keys, req.GetId()); err != nil {
		return nil, err
	}
	existed, err := d.DeleteEdge(ctx, view.Namespace, req.GetId(), DeleteOptions{KeyPrefixes: view.Keys.Prefixes})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "delete edge: %v", err)
	}
	return &graphv1.DeleteEdgeResponse{Existed: existed}, nil
}

// clamp applies a server-side default (when v==0) and hard maximum to a
// caller-supplied bound.
func clamp(v, def, max uint32) uint32 {
	if v == 0 {
		return def
	}
	if v > max {
		return max
	}
	return v
}

func directionFromProto(d graphv1.Direction) Direction {
	switch d {
	case graphv1.Direction_DIRECTION_OUT:
		return DirectionOut
	case graphv1.Direction_DIRECTION_IN:
		return DirectionIn
	default:
		return DirectionBoth
	}
}

func tsToTime(ts *timestamppb.Timestamp) time.Time {
	if ts == nil {
		return time.Time{}
	}
	return ts.AsTime()
}

func nodeToProto(n Node) *graphv1.Node {
	out := &graphv1.Node{Id: n.ID, Labels: n.Labels, Props: n.Props, DerivedFrom: lineage.ListToProto(n.DerivedFrom)}
	if !n.CreatedAt.IsZero() {
		out.CreatedAt = timestamppb.New(n.CreatedAt)
	}
	return out
}

func edgeToProto(e Edge) *graphv1.Edge {
	out := &graphv1.Edge{
		Id: e.ID, Type: e.Type, From: e.From, To: e.To, Props: e.Props,
		DerivedFrom: lineage.ListToProto(e.DerivedFrom),
	}
	if !e.CreatedAt.IsZero() {
		out.CreatedAt = timestamppb.New(e.CreatedAt)
	}
	if !e.ValidFrom.IsZero() {
		out.ValidFrom = timestamppb.New(e.ValidFrom)
	}
	if !e.ValidTo.IsZero() {
		out.ValidTo = timestamppb.New(e.ValidTo)
	}
	return out
}

func nodesToProto(ns []Node) []*graphv1.Node {
	out := make([]*graphv1.Node, len(ns))
	for i, n := range ns {
		out[i] = nodeToProto(n)
	}
	return out
}

func edgesToProto(es []Edge) []*graphv1.Edge {
	out := make([]*graphv1.Edge, len(es))
	for i, e := range es {
		out[i] = edgeToProto(e)
	}
	return out
}
