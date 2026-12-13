package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"regexp"
	"slices"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	artifactv1 "github.com/vibed-project/mindD/gen/mindd/artifact/v1"
	commonv1 "github.com/vibed-project/mindD/gen/mindd/common/v1"
	episodicv1 "github.com/vibed-project/mindD/gen/mindd/episodic/v1"
	"github.com/vibed-project/mindD/pkg/client"
)

// ErrStateConflict means an item's state was changed by someone else while it
// was being processed. The run gives the item up; the owner finishes it.
var ErrStateConflict = errors.New("ingest: item state conflict")

// ErrInjectedCrash is returned by a test hook to stop Process the way a killed
// process would: at once, with no bookkeeping.
var ErrInjectedCrash = errors.New("ingest: injected crash")

// What happens to a deleted item's records.
const (
	OnDeleteInvalidate = "invalidate"
	// OnDeletePurge removes records and raw artifacts for good, for erasure
	// requests.
	OnDeletePurge = "purge"
)

// Steps a Hook sees, in order. A hook runs after its step completed.
const (
	StepPending  = "pending"
	StepArtifact = "artifact"
	StepUpsert   = "upsert"
	StepIntent   = "graph_intent"
	StepGraph    = "graph"
	StepRetire   = "retire"
	StepAudit    = "audit"
	StepCommit   = "commit"
)

var sourceName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,31}$`)

// Config is what an Engine needs to know about one source.
type Config struct {
	// Source names the source. It becomes part of artifact, document and state
	// ids, so it is limited to lower-case letters, digits, "-" and "_".
	Source string

	// Namespaces in mindD. Graph may be empty if the pipeline makes no graph.
	Artifact string
	Semantic string
	Graph    string
	State    string // kv
	Lease    string
	Audit    string // episodic

	// PipelineDigest identifies how items are processed: extractor, chunker and
	// mapping versions and settings. Changing it reprocesses every item.
	PipelineDigest string

	OnDelete string // OnDeleteInvalidate (default) or OnDeletePurge

	MaxItemBytes     int64 // default 64 MiB; held in memory while an item is processed
	MaxChunksPerItem int   // default 10000
	MaxItemsPerRun   int   // 0 = no limit
	MaxAttempts      int   // default 5
	Workers          int   // default 4

	LeaseTTL time.Duration // default 30s
	Backoff  Backoff
}

// Backoff paces retries of calls that fail with ResourceExhausted or Unavailable.
type Backoff struct {
	Initial time.Duration // default 200ms
	Max     time.Duration // default 10s
	Tries   int           // default 6 (calls, not retries)
}

const (
	upsertBatch = 64
	expireBatch = 500
)

// Validate reports a configuration that cannot work, and fills in defaults.
func (c *Config) Validate() error {
	if !sourceName.MatchString(c.Source) {
		return fmt.Errorf("source %q must match %s", c.Source, sourceName)
	}
	for name, v := range map[string]string{
		"artifact": c.Artifact, "semantic": c.Semantic, "state": c.State, "lease": c.Lease, "audit": c.Audit,
	} {
		if v == "" {
			return fmt.Errorf("source %q: %s namespace is required", c.Source, name)
		}
	}
	switch c.OnDelete {
	case "":
		c.OnDelete = OnDeleteInvalidate
	case OnDeleteInvalidate, OnDeletePurge:
	default:
		return fmt.Errorf("source %q: on_delete must be %q or %q", c.Source, OnDeleteInvalidate, OnDeletePurge)
	}
	if c.MaxItemBytes <= 0 {
		c.MaxItemBytes = 64 << 20
	}
	if c.MaxChunksPerItem <= 0 {
		c.MaxChunksPerItem = 10000
	}
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = 5
	}
	if c.Workers <= 0 {
		c.Workers = 4
	}
	if c.LeaseTTL <= 0 {
		c.LeaseTTL = 30 * time.Second
	}
	if c.Backoff.Initial <= 0 {
		c.Backoff.Initial = 200 * time.Millisecond
	}
	if c.Backoff.Max <= 0 {
		c.Backoff.Max = 10 * time.Second
	}
	if c.Backoff.Tries <= 0 {
		c.Backoff.Tries = 6
	}
	return nil
}

// Hooks lets a test stop the pipeline between steps. A hook that returns an
// error stops Process after that step; ErrInjectedCrash does so without any
// failure bookkeeping, like a killed process.
type Hooks struct {
	AfterStep func(step string) error
}

// Engine processes items for one source.
type Engine struct {
	Client    *client.Client
	Config    Config
	Connector Connector
	Extractor Extractor
	Shaper    Shaper
	Sink      Sink
	Recorder  Recorder
	Hooks     Hooks
	// Logger receives item failures. Nil drops them.
	Logger *slog.Logger
}

// Close releases what the connector holds (a git connector's temporary
// clone, a directory handle), if it holds anything.
func (e *Engine) Close() error {
	if c, ok := e.Connector.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

func (e *Engine) recorder() Recorder {
	if e.Recorder == nil {
		return nopRecorder{}
	}
	return e.Recorder
}

func (e *Engine) hook(step string) error {
	if e.Hooks.AfterStep == nil {
		return nil
	}
	return e.Hooks.AfterStep(step)
}

// timed runs one step and reports how long it took.
func (e *Engine) timed(step string, fn func() error) error {
	start := time.Now()
	err := fn()
	e.recorder().Step(e.Config.Source, step, time.Since(start))
	if err != nil {
		return err
	}
	return e.hook(step)
}

// do runs fn, retrying with exponential backoff and jitter while the server
// answers ResourceExhausted or Unavailable.
func (e *Engine) do(ctx context.Context, fn func(context.Context) error) error {
	b := e.Config.Backoff
	if b.Tries == 0 {
		b = Backoff{Initial: 200 * time.Millisecond, Max: 10 * time.Second, Tries: 6}
	}
	delay := b.Initial
	var err error
	for try := 1; ; try++ {
		if err = fn(ctx); err == nil {
			return nil
		}
		if c := status.Code(err); (c != codes.ResourceExhausted && c != codes.Unavailable) || try >= b.Tries {
			return err
		}
		wait := delay/2 + rand.N(delay/2+1) //nolint:gosec // retry jitter, not a secret
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
		delay = min(delay*2, b.Max)
	}
}

// Process brings one item up to date. force retries an item that was parked.
func (e *Engine) Process(ctx context.Context, it Item, force bool) (Outcome, error) {
	st, ver, err := e.loadState(ctx, it.ID)
	if err != nil {
		return OutcomeRetry, err
	}
	var out Outcome
	if it.Deleted {
		out, err = e.remove(ctx, it, st, ver)
	} else {
		out, err = e.index(ctx, it, st, ver, force)
	}
	if err == nil {
		e.recorder().Item(e.Config.Source, out)
		return out, nil
	}
	if errors.Is(err, ErrInjectedCrash) || errors.Is(err, ErrStateConflict) || ctx.Err() != nil {
		return OutcomeRetry, err
	}
	out = e.recordFailure(ctx, it, err)
	e.recorder().Item(e.Config.Source, out)
	if e.Logger != nil {
		e.Logger.Warn("item failed", "source", e.Config.Source, "item", it.ID, "revision", it.Rev,
			"outcome", string(out), "error", err.Error())
	}
	return out, err
}

// recordFailure notes a failed attempt in the item's state. It never fails the
// run: if the note cannot be written the next run just tries again.
func (e *Engine) recordFailure(ctx context.Context, it Item, cause error) Outcome {
	out := OutcomeRetry
	st, ver, err := e.loadState(ctx, it.ID)
	if err != nil {
		return out
	}
	if st == nil {
		st = &ItemState{ItemID: it.ID, DocID: e.Config.docID(it.ID)}
	}
	if st.Item == nil || st.Item.Rev != it.Rev || st.Item.Deleted != it.Deleted || st.Status == StatusOK {
		st.Attempts = 0
	}
	st.Attempts++
	st.LastError = cause.Error()
	cp := it
	st.Item = &cp
	if IsPermanent(cause) || st.Attempts >= e.Config.MaxAttempts {
		st.Status, out = StatusFailed, OutcomeFailed
	} else {
		st.Status = StatusRetry
	}
	// Keep the committed revision readable: Revision and Live are untouched.
	_, _ = e.saveState(context.WithoutCancel(ctx), st, ver)
	return out
}

func (e *Engine) index(ctx context.Context, it Item, st *ItemState, ver uint64, force bool) (Outcome, error) {
	cfg := e.Config
	fp := cfg.fingerprint(it)
	if st != nil && st.Status == StatusOK && st.Pending == nil && st.Revision == it.Rev && st.Fingerprint == fp {
		return OutcomeUnchanged, nil
	}
	if st != nil && st.Status == StatusFailed && !force && st.Item != nil && st.Item.Rev == it.Rev {
		return OutcomeFailed, nil
	}
	if it.Size > cfg.MaxItemBytes {
		return OutcomeFailed, Permanent(fmt.Errorf("item is %d bytes, over max_item_bytes %d", it.Size, cfg.MaxItemBytes))
	}

	// Record the revision before writing anything, so that a crash can be
	// repaired even if the source has moved on by then.
	if st == nil {
		st = &ItemState{ItemID: it.ID, DocID: cfg.docID(it.ID), Status: StatusRetry}
	}
	if st.Pending == nil || st.Pending.Revision != it.Rev || st.Pending.Fingerprint != fp {
		st.Generation++
		rev := docRev(it.Rev, st.Generation)
		st.Pending = &Pending{
			Revision: it.Rev, Fingerprint: fp, DocRev: rev,
			ArtifactID: cfg.docID(it.ID) + "." + rev,
		}
		st.Live = appendUnique(st.Live, rev)
		st.Artifacts = appendUnique(st.Artifacts, st.Pending.ArtifactID)
	}
	cp := it
	st.Item = &cp
	p := *st.Pending
	err := e.timed(StepPending, func() (err error) {
		ver, err = e.saveState(ctx, st, ver)
		return err
	})
	if err != nil {
		return OutcomeRetry, err
	}

	// 1. The raw bytes, which every record points back to.
	var data []byte
	var art *artifactv1.ArtifactRef
	err = e.timed(StepArtifact, func() error {
		rc, err := e.Connector.Fetch(ctx, it)
		if err != nil {
			return fmt.Errorf("fetch: %w", err)
		}
		defer func() { _ = rc.Close() }()
		data, err = io.ReadAll(io.LimitReader(rc, cfg.MaxItemBytes+1))
		if err != nil {
			return fmt.Errorf("fetch: %w", err)
		}
		if int64(len(data)) > cfg.MaxItemBytes {
			return Permanent(fmt.Errorf("item is over max_item_bytes %d", cfg.MaxItemBytes))
		}
		return e.do(ctx, func(ctx context.Context) (err error) {
			art, err = e.Client.PutArtifact(ctx, &artifactv1.PutInit{
				Namespace: cfg.Artifact, Id: p.ArtifactID, ContentType: it.ContentType,
				Metadata: map[string]string{"source": cfg.Source, "item": it.ID, "doc_rev": p.DocRev},
			}, bytes.NewReader(data))
			return err
		})
	})
	if err != nil {
		return OutcomeRetry, err
	}
	e.recorder().Bytes(cfg.Source, int64(len(data)))
	anchor := &commonv1.Ref{Block: "artifact", Namespace: cfg.Artifact, Id: p.ArtifactID, Version: art.GetSha256()}

	// 2. Extract and shape. Nothing is written until both succeed.
	doc, err := e.Extractor.Extract(ctx, it, bytes.NewReader(data))
	if err != nil {
		return OutcomeRetry, fmt.Errorf("extract: %w", err)
	}
	batch, err := e.Shaper.Shape(ctx, it, doc)
	if err != nil {
		return OutcomeRetry, fmt.Errorf("shape: %w", err)
	}
	if err := e.finish(&batch, it, st.DocID, p, anchor); err != nil {
		return OutcomeFailed, err
	}

	// 3. The new revision's records. Both revisions are live from here until
	// step 6; recall keeps the newest per document.
	if err := e.timed(StepUpsert, func() error { return e.Sink.WriteRecords(ctx, batch.Records) }); err != nil {
		return OutcomeRetry, err
	}

	// 4. Graph entries. The ids are recorded first so that a crash cannot leave
	// nodes that no later revision knows to remove.
	nodes, edges := nodeIDs(batch.Nodes), edgeIDs(batch.Edges)
	if len(nodes)+len(edges) > 0 {
		st.GraphNodes, st.GraphEdges = appendUnique(st.GraphNodes, nodes...), appendUnique(st.GraphEdges, edges...)
		if err := e.timed(StepIntent, func() (err error) { ver, err = e.saveState(ctx, st, ver); return err }); err != nil {
			return OutcomeRetry, err
		}
		if err := e.timed(StepGraph, func() error { return e.Sink.WriteGraph(ctx, batch.Nodes, batch.Edges) }); err != nil {
			return OutcomeRetry, err
		}
	}

	// 5. Retire every other revision that may be live, and graph entries this
	// revision no longer produces.
	err = e.timed(StepRetire, func() error {
		for _, rev := range st.Live {
			if rev == p.DocRev {
				continue
			}
			if err := e.Sink.Retire(ctx, st.DocID, rev); err != nil {
				return fmt.Errorf("retire %s: %w", rev, err)
			}
		}
		return e.Sink.DeleteGraph(ctx, minus(st.GraphNodes, nodes), minus(st.GraphEdges, edges))
	})
	if err != nil {
		return OutcomeRetry, err
	}

	// 6. Audit, then commit. The event carries a dedup key, so a crash between
	// the two leaves exactly one event after the rerun; the other order could
	// lose it.
	audit := auditEvent{Source: cfg.Source, Item: it.ID, Revision: it.Rev, DocID: st.DocID, DocRev: p.DocRev,
		Artifact: p.ArtifactID, Chunks: len(batch.Records), Outcome: string(OutcomeIndexed)}
	if err := e.timed(StepAudit, func() error { return e.audit(ctx, audit, anchor) }); err != nil {
		return OutcomeRetry, err
	}
	st.Revision, st.Fingerprint, st.DocRev, st.ArtifactID = it.Rev, fp, p.DocRev, p.ArtifactID
	st.Chunks, st.Status, st.Attempts, st.LastError = len(batch.Records), StatusOK, 0, ""
	st.Live, st.Pending, st.Item = []string{p.DocRev}, nil, nil
	st.GraphNodes, st.GraphEdges = nodes, edges
	if err := e.timed(StepCommit, func() (err error) { _, err = e.saveState(ctx, st, ver); return err }); err != nil {
		return OutcomeRetry, err
	}
	return OutcomeIndexed, nil
}

// remove handles an item deleted at the source.
func (e *Engine) remove(ctx context.Context, it Item, st *ItemState, ver uint64) (Outcome, error) {
	cfg := e.Config
	if st == nil || st.Status == StatusDeleted {
		return OutcomeUnchanged, nil
	}
	err := e.timed(StepRetire, func() error {
		if cfg.OnDelete == OnDeletePurge {
			if err := e.Sink.Purge(ctx, st.DocID); err != nil {
				return fmt.Errorf("purge: %w", err)
			}
			for _, id := range st.Artifacts {
				err := e.do(ctx, func(ctx context.Context) error {
					_, err := e.Client.Artifact().Delete(ctx, &artifactv1.DeleteRequest{Namespace: cfg.Artifact, Id: id})
					return err
				})
				if err != nil {
					return fmt.Errorf("delete artifact %s: %w", id, err)
				}
			}
		} else {
			for _, rev := range st.Live {
				if err := e.Sink.Retire(ctx, st.DocID, rev); err != nil {
					return fmt.Errorf("retire %s: %w", rev, err)
				}
			}
		}
		return e.Sink.DeleteGraph(ctx, st.GraphNodes, st.GraphEdges)
	})
	if err != nil {
		return OutcomeRetry, err
	}
	audit := auditEvent{Source: cfg.Source, Item: it.ID, Revision: it.Rev, DocID: st.DocID, DocRev: st.DocRev,
		Artifact: st.ArtifactID, Outcome: string(OutcomeDeleted)}
	var anchor *commonv1.Ref
	if cfg.OnDelete != OnDeletePurge && st.ArtifactID != "" {
		anchor = &commonv1.Ref{Block: "artifact", Namespace: cfg.Artifact, Id: st.ArtifactID}
	}
	if err := e.timed(StepAudit, func() error { return e.audit(ctx, audit, anchor) }); err != nil {
		return OutcomeRetry, err
	}
	*st = ItemState{ItemID: st.ItemID, DocID: st.DocID, Generation: st.Generation, Revision: it.Rev, Status: StatusDeleted}
	if err := e.timed(StepCommit, func() (err error) { _, err = e.saveState(ctx, st, ver); return err }); err != nil {
		return OutcomeRetry, err
	}
	return OutcomeDeleted, nil
}

type auditEvent struct {
	Source   string `json:"source"`
	Item     string `json:"item"`
	Revision string `json:"revision"`
	DocID    string `json:"doc_id"`
	DocRev   string `json:"doc_rev,omitempty"`
	Artifact string `json:"artifact,omitempty"`
	Chunks   int    `json:"chunks,omitempty"`
	Outcome  string `json:"outcome"`
}

// audit appends one event per changed item. Its dedup key names the revision
// attempt, so repeating the step never doubles the event.
func (e *Engine) audit(ctx context.Context, a auditEvent, anchor *commonv1.Ref) error {
	payload, _ := json.Marshal(a)
	req := &episodicv1.AppendRequest{
		Namespace: e.Config.Audit, Type: "ingest.item", Payload: payload,
		Metadata:  map[string]string{"source": a.Source, "outcome": a.Outcome},
		SessionId: a.Source,
		DedupKey:  itemHash(a.Source + "\x00" + a.Item + "\x00" + a.Revision + "\x00" + a.DocRev + "\x00" + a.Outcome),
	}
	if anchor != nil {
		req.DerivedFrom = []*commonv1.Ref{anchor}
	}
	return e.do(ctx, func(ctx context.Context) error {
		_, err := e.Client.Episodic().Append(ctx, req)
		return err
	})
}

func appendUnique(s []string, v ...string) []string {
	for _, x := range v {
		if !slices.Contains(s, x) {
			s = append(s, x)
		}
	}
	return s
}

// minus returns the elements of a that are not in b.
func minus(a, b []string) []string {
	var out []string
	for _, x := range a {
		if !slices.Contains(b, x) {
			out = append(out, x)
		}
	}
	return out
}
