// Package ingest is the intake pipeline of the context plane: it discovers
// items at a source, stores their raw bytes, extracts and shapes them, and
// writes the result into mindD through its public API.
//
// The package is a client of mindD. It never imports a block, a driver or
// internal/auth (see docs/adr/0004-context-plane.md), and it keeps no state of
// its own: cursors and per-item state live in a kv namespace, locks in a lease
// namespace and the audit trail in an episodic namespace.
package ingest

import (
	"context"
	"errors"
	"io"
	"time"

	graphv1 "github.com/vibed-project/mindD/gen/mindd/graph/v1"
	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
)

// Item is one thing at a source that may need (re)processing.
type Item struct {
	// ID identifies the item within its source and never changes.
	ID string `json:"id"`
	// Rev changes whenever the item's content (or anything the connector
	// considers part of it) changes. It is compared for equality only.
	Rev         string `json:"rev"`
	URI         string `json:"uri,omitempty"`
	ContentType string `json:"content_type,omitempty"`
	Size        int64  `json:"size,omitempty"`
	// Deleted marks an item that no longer exists at the source.
	Deleted bool `json:"deleted,omitempty"`
	// ACL names the source principals allowed to read the item. A change to it
	// reprocesses the item even when Rev is unchanged.
	ACL  []string          `json:"acl,omitempty"`
	Meta map[string]string `json:"meta,omitempty"`
}

// ErrStopDiscovery is returned by the yield function of Connector.Discover when
// the run has reached its item cap. A connector that receives it stops and
// returns a nil error with the cursor from which a later call resumes right
// after the last item it yielded successfully.
var ErrStopDiscovery = errors.New("ingest: stop discovery")

// Connector reads a source.
type Connector interface {
	// Discover yields the items changed since cursor, in a stable order, and
	// returns the cursor to pass next time. An empty cursor means "from the
	// start". If yield returns an error the connector stops and returns it
	// (see ErrStopDiscovery for the one case that is not a failure).
	Discover(ctx context.Context, cursor string, yield func(Item) error) (next string, err error)
	// Fetch opens the item's current bytes.
	Fetch(ctx context.Context, it Item) (io.ReadCloser, error)
}

// Lister is a Connector for a source with no change feed (a directory, a
// bucket): instead of the changes since the cursor, its Discover lists every
// item that exists, and the engine works out which ones are gone.
//
// A Lister's Discover must
//   - yield every existing item whose ID sorts after the cursor, in ascending
//     byte order of ID, and no Deleted items;
//   - when stopped with ErrStopDiscovery, return the ID of the last item it
//     yielded as the next cursor;
//   - when the listing is complete, return "" as the next cursor, so that the
//     next run starts a new pass from the beginning.
//
// After a run, every item the engine has state for whose ID lies in the range
// the run listed, and that the listing did not yield, is processed as deleted.
type Lister interface {
	Connector
	// ListsEverything marks the connector as a Lister.
	ListsEverything()
}

// Pusher is a Connector for a source that sends its items itself: the
// binary hands each pushed item to Engine.Process as it arrives, and the
// source is never synced. Its Discover finds nothing, and its Fetch can read
// an item only while the push that carried it is being processed: retrying a
// failed push is the sender's job.
type Pusher interface {
	Connector
	// ReceivesPushes marks the connector as a Pusher.
	ReceivesPushes()
}

// Document is what an Extractor made of an item's bytes.
type Document struct {
	Blocks []Block
	// Fields are the parsed fields of the document (title, author, ...).
	Fields map[string]string
}

// Block is one structural piece of a document.
type Block struct {
	// Kind is "heading", "paragraph", "table", "code", ... : the extractor's
	// vocabulary, interpreted only by the shaper.
	Kind string
	Text string
	// Heading is the path of headings above the block.
	Heading []string
	// Locator says where the block is in the source ("page=3", "row=118").
	Locator string
}

// Extractor turns bytes into a Document.
type Extractor interface {
	Extract(ctx context.Context, it Item, r io.Reader) (Document, error)
}

// Batch is what a Shaper produces for one document revision.
//
// The pipeline owns identity: it assigns record ids, doc_id, chunk_index, uri
// and the doc_id and doc_rev metadata, so a shaper leaves those empty. Graph
// nodes and edges are the exception: their ids come from the shaper and must be
// stable across revisions, so that a new revision replaces what an old one
// wrote.
//
// A derived_from entry with an empty block stands for the item's raw artifact:
// the pipeline fills in the artifact and keeps the entry's fragment. A record,
// node or edge with no derived_from gets one plain reference to the artifact.
type Batch struct {
	Records []*semanticv1.Record
	Nodes   []*graphv1.Node
	Edges   []*graphv1.Edge
}

// Shaper turns a Document into the records and graph entries to store.
type Shaper interface {
	Shape(ctx context.Context, it Item, d Document) (Batch, error)
}

// Sink writes shaped output into mindD and takes it back out.
type Sink interface {
	// WriteRecords upserts records. The sink splits them into batches.
	WriteRecords(ctx context.Context, records []*semanticv1.Record) error
	// WriteGraph upserts nodes, then edges.
	WriteGraph(ctx context.Context, nodes []*graphv1.Node, edges []*graphv1.Edge) error
	// Retire invalidates every live record of one revision of a document.
	Retire(ctx context.Context, docID, docRev string) error
	// Purge hard-deletes every record of a document, whatever its revision.
	Purge(ctx context.Context, docID string) error
	// DeleteGraph removes graph nodes and edges by id. Missing ids are fine.
	DeleteGraph(ctx context.Context, nodes, edges []string) error
}

// Outcome says what Process did with an item.
type Outcome string

const (
	OutcomeIndexed   Outcome = "indexed"
	OutcomeUnchanged Outcome = "unchanged"
	OutcomeDeleted   Outcome = "deleted"
	// OutcomeRetry means the item failed and will be tried again.
	OutcomeRetry Outcome = "retry"
	// OutcomeFailed means the item is parked: it ran out of attempts or can
	// never succeed as it is.
	OutcomeFailed Outcome = "failed"
)

// Recorder receives the pipeline's measurements. The zero Engine uses a
// recorder that drops them.
type Recorder interface {
	Item(source string, outcome Outcome)
	Bytes(source string, n int64)
	Step(source, step string, d time.Duration)
	// Synced says a sync of the source finished without error.
	Synced(source string)
}

type nopRecorder struct{}

func (nopRecorder) Item(string, Outcome)               {}
func (nopRecorder) Bytes(string, int64)                {}
func (nopRecorder) Step(string, string, time.Duration) {}
func (nopRecorder) Synced(string)                      {}

// permanentError marks a failure that retrying cannot fix.
type permanentError struct{ err error }

func (e permanentError) Error() string { return e.err.Error() }
func (e permanentError) Unwrap() error { return e.err }

// Permanent wraps err so that the pipeline parks the item at once instead of
// retrying it. Extractors and shapers use it for input they can never handle.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err}
}

// IsPermanent reports whether err is, or wraps, a Permanent error.
func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}
