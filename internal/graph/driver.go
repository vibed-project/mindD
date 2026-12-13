package graph

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/vibed-project/mindD/internal/lineage"
)

// ErrNotFound is returned when a node or edge id is absent.
var ErrNotFound = errors.New("graph: not found")

// ErrEdgesExist is returned by DeleteNode when the node still has incident
// edges and cascade was not requested.
var ErrEdgesExist = errors.New("graph: node has incident edges")

// ErrEdgesOutOfScope is returned by DeleteNode when DeleteOptions.KeyPrefixes
// is set and the node has an incident edge outside them: removing it, even by
// cascade, would change a part of the graph the caller cannot see.
var ErrEdgesOutOfScope = errors.New("graph: node has incident edges outside the key prefixes")

// Direction selects which edges a read follows. The zero value is "both".
type Direction uint8

const (
	DirectionBoth Direction = iota
	DirectionOut
	DirectionIn
)

// Node is a unit within a graph namespace. The id is caller-supplied so it can
// be shared with a semantic record id for agent-orchestrated hybrid recall.
type Node struct {
	ID        string
	Labels    []string
	Props     map[string]string
	CreatedAt time.Time
	// DerivedFrom names what this node was derived from. Drivers store and
	// return it, and answer DerivedNodes from it.
	DerivedFrom []lineage.Ref
}

// Edge is a typed, directed relationship between two nodes in the same namespace.
type Edge struct {
	ID        string
	Type      string
	From      string
	To        string
	Props     map[string]string
	CreatedAt time.Time
	// Bitemporal validity (ADR-0002 Phase 4). The edge holds while
	// ValidFrom <= t < ValidTo. A zero ValidFrom means "always started"; a zero
	// ValidTo means "open-ended". Both zero = always valid (back-compat).
	ValidFrom time.Time
	ValidTo   time.Time
	// DerivedFrom is as on Node.
	DerivedFrom []lineage.Ref
}

// ValidAt reports whether the edge is valid at instant t: ValidFrom <= t and
// t < ValidTo, treating zero bounds as unbounded.
func (e Edge) ValidAt(t time.Time) bool {
	if !e.ValidFrom.IsZero() && e.ValidFrom.After(t) {
		return false // not yet valid
	}
	if !e.ValidTo.IsZero() && !e.ValidTo.After(t) {
		return false // valid_to <= t → expired (exclusive upper bound)
	}
	return true
}

// NeighborOptions narrows a 1-hop Neighbors read. Limit is a bounded value the
// service supplies (never unbounded).
type NeighborOptions struct {
	NodeID     string
	EdgeTypes  []string // empty = any type
	Direction  Direction
	NodeLabels []string // filter returned neighbors; empty = any
	Limit      uint32
	// AsOf evaluates edge validity at this instant; zero means now.
	AsOf time.Time
	// KeyPrefixes confines the read to the key_prefixes of a token: only
	// nodes and edges in scope (see InScope, EdgeInScope) are returned or
	// followed. Empty = everything.
	KeyPrefixes []string
}

// TraverseOptions narrows a bounded multi-hop Traverse read. All four bounds
// are hard-capped by the service before they reach the driver. A zero bound
// means "unbounded" at the driver level (the service always supplies a value).
type TraverseOptions struct {
	StartID   string
	EdgeTypes []string
	Direction Direction
	MaxDepth  uint32
	MaxNodes  uint32 // result cap: total nodes
	MaxEdges  uint32 // result cap: total edges
	FanOut    uint32 // work cap: incident edges examined per frontier node
	// AsOf evaluates edge validity at this instant; zero means now.
	AsOf time.Time
	// KeyPrefixes confines the read to the key_prefixes of a token: only
	// nodes and edges in scope (see InScope, EdgeInScope) are returned or
	// followed. Empty = everything.
	KeyPrefixes []string
}

// DerivedOptions narrows a reverse-lineage read.
type DerivedOptions struct {
	// Ref is the source. Records match on its block, namespace and id.
	Ref lineage.Ref
	// StartAfter is an exclusive lower bound on id, in byte order.
	StartAfter string
	// Limit caps the result. 0 = unbounded.
	Limit uint32
	// AsOf and IncludeInvalidated apply to edges only, since nodes have no
	// validity. A zero AsOf means now.
	AsOf               time.Time
	IncludeInvalidated bool
	// KeyPrefixes confines the read to the key_prefixes of a token: only
	// nodes and edges in scope (see InScope, EdgeInScope) are returned or
	// followed. Empty = everything.
	KeyPrefixes []string
}

// DeleteOptions controls DeleteNode and DeleteEdge.
type DeleteOptions struct {
	// Cascade lets DeleteNode remove the node's incident edges too. Without it
	// a node with edges is not deleted (ErrEdgesExist).
	Cascade bool
	// KeyPrefixes confines the delete to the key_prefixes of a token:
	// DeleteEdge leaves an edge outside them alone (existed = false), and
	// DeleteNode refuses a node with an incident edge outside them
	// (ErrEdgesOutOfScope). Empty = everything.
	KeyPrefixes []string
}

// Subgraph is a Traverse result: the reached nodes and the edges among them.
type Subgraph struct {
	Nodes []Node
	Edges []Edge
}

// Driver is the contract every graph backend implements. Implementations must
// be safe for concurrent use. It FRONTS a graph engine — it does not implement
// a query language or any reasoning.
type Driver interface {
	UpsertNodes(ctx context.Context, namespace string, nodes []Node) error
	UpsertEdges(ctx context.Context, namespace string, edges []Edge) error
	GetNode(ctx context.Context, namespace, id string) (Node, error)
	Neighbors(ctx context.Context, namespace string, opts NeighborOptions) (nodes []Node, edges []Edge, err error)
	Traverse(ctx context.Context, namespace string, opts TraverseOptions) (Subgraph, error)
	// DerivedNodes and DerivedEdges return the records whose DerivedFrom names
	// opts.Ref, in ascending byte order of id.
	DerivedNodes(ctx context.Context, namespace string, opts DerivedOptions) ([]Node, error)
	DerivedEdges(ctx context.Context, namespace string, opts DerivedOptions) ([]Edge, error)
	DeleteNode(ctx context.Context, namespace, id string, opts DeleteOptions) (existed bool, err error)
	DeleteEdge(ctx context.Context, namespace, id string, opts DeleteOptions) (existed bool, err error)
	Close() error
}

// InScope reports whether a node id (or any key) starts with one of prefixes,
// or prefixes is empty.
func InScope(id string, prefixes []string) bool {
	if len(prefixes) == 0 {
		return true
	}
	for _, p := range prefixes {
		if strings.HasPrefix(id, p) {
			return true
		}
	}
	return false
}

// EdgeInScope reports whether an edge is in scope: its id and both endpoints
// start with one of prefixes. An edge to a node outside them would reveal
// that node's id.
func EdgeInScope(e Edge, prefixes []string) bool {
	return InScope(e.ID, prefixes) && InScope(e.From, prefixes) && InScope(e.To, prefixes)
}
