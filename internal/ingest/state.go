package ingest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	kvv1 "github.com/vibed-project/mindD/gen/mindd/kv/v1"
)

// Item statuses.
const (
	StatusOK      = "ok"
	StatusRetry   = "retry"
	StatusFailed  = "failed"
	StatusDeleted = "deleted"
)

// Pending is the revision being written. It is recorded before the first write,
// so that a crash leaves a trace of exactly which revision may be half written.
type Pending struct {
	Revision    string `json:"revision"`
	Fingerprint string `json:"fingerprint"`
	DocRev      string `json:"doc_rev"`
	ArtifactID  string `json:"artifact_id"`
}

// ItemState is the persisted state of one item.
type ItemState struct {
	ItemID string `json:"item_id"`
	// Revision and Fingerprint describe the last revision committed in full.
	Revision    string `json:"revision,omitempty"`
	Fingerprint string `json:"fingerprint,omitempty"`
	DocID       string `json:"doc_id"`
	// DocRev is the committed revision's id; it is empty until the first commit.
	DocRev     string `json:"doc_rev,omitempty"`
	ArtifactID string `json:"artifact_id,omitempty"`
	Chunks     int    `json:"chunks,omitempty"`
	Status     string `json:"status"`
	Attempts   int    `json:"attempts,omitempty"`
	LastError  string `json:"last_error,omitempty"`

	// Generation counts the revisions started for this item. It is part of
	// every doc_rev, so a source that goes A, B, A does not reuse A's ids and
	// erase its earlier validity period.
	Generation uint64 `json:"generation"`
	// Live lists every doc_rev that may have live records: the committed one
	// and any whose write began but never committed. Every one that is not the
	// current revision is retired.
	Live []string `json:"live,omitempty"`
	// Artifacts lists the raw artifact of every revision started, for purges.
	Artifacts []string `json:"artifacts,omitempty"`
	// GraphNodes and GraphEdges list what the item may have written to the
	// graph, so that what a later revision no longer produces is removed.
	GraphNodes []string `json:"graph_nodes,omitempty"`
	GraphEdges []string `json:"graph_edges,omitempty"`

	Pending *Pending `json:"pending,omitempty"`
	// Item is the item as last discovered. It is kept while the item is
	// pending or failed, so a retry needs no new discovery.
	Item *Item `json:"item,omitempty"`
}

func itemHash(id string) string {
	h := sha256.Sum256([]byte(id))
	return hex.EncodeToString(h[:])
}

func (c Config) itemKey(itemID string) string {
	return "src/" + c.Source + "/item/" + itemHash(itemID)
}

func (c Config) itemPrefix() string { return "src/" + c.Source + "/item/" }
func (c Config) cursorKey() string  { return "src/" + c.Source + "/cursor" }
func (c Config) leaseKey() string   { return "src/" + c.Source }

// docID is stable for an item for as long as the source name is.
func (c Config) docID(itemID string) string { return c.Source + "." + itemHash(itemID)[:16] }

// docRev names one write of one revision. Generation keeps it unique.
func docRev(revision string, generation uint64) string {
	h := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%d", revision, generation)))
	return hex.EncodeToString(h[:])[:12]
}

// fingerprint covers what, besides the revision, decides whether an item's
// stored output is still right: who may read it, and how it is processed.
func (c Config) fingerprint(it Item) string {
	acl := slices.Clone(it.ACL)
	slices.Sort(acl)
	h := sha256.New()
	h.Write([]byte(strings.Join(acl, "\n")))
	h.Write([]byte{0})
	h.Write([]byte(c.PipelineDigest))
	return hex.EncodeToString(h.Sum(nil))
}

// loadState returns the stored state and the kv version to write it back with,
// or (nil, 0) for an item never seen.
func (e *Engine) loadState(ctx context.Context, itemID string) (*ItemState, uint64, error) {
	var resp *kvv1.GetResponse
	err := e.do(ctx, func(ctx context.Context) (err error) {
		resp, err = e.Client.KV().Get(ctx, &kvv1.GetRequest{Namespace: e.Config.State, Key: e.Config.itemKey(itemID)})
		return err
	})
	if err != nil {
		return nil, 0, fmt.Errorf("read item state: %w", err)
	}
	if !resp.GetFound() {
		return nil, 0, nil
	}
	var st ItemState
	if err := json.Unmarshal(resp.GetValue(), &st); err != nil {
		return nil, 0, Permanent(fmt.Errorf("item state is unreadable: %w", err))
	}
	return &st, resp.GetVersion(), nil
}

// saveState writes st if the stored version is still ver, and returns the new
// version. A lost race is an error: another worker or process owns the item.
func (e *Engine) saveState(ctx context.Context, st *ItemState, ver uint64) (uint64, error) {
	b, _ := json.Marshal(st) // plain strings and numbers; cannot fail
	var resp *kvv1.PutResponse
	err := e.do(ctx, func(ctx context.Context) (err error) {
		resp, err = e.Client.KV().Put(ctx, &kvv1.PutRequest{
			Namespace: e.Config.State, Key: e.Config.itemKey(st.ItemID),
			Value: b, ContentType: "application/json", IfVersion: &ver,
		})
		return err
	})
	if status.Code(err) == codes.FailedPrecondition {
		return 0, fmt.Errorf("item state for %q changed under us: %w", st.ItemID, ErrStateConflict)
	}
	if err != nil {
		return 0, fmt.Errorf("write item state: %w", err)
	}
	return resp.GetVersion(), nil
}
