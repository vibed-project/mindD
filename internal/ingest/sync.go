package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	durpb "google.golang.org/protobuf/types/known/durationpb"

	kvv1 "github.com/vibed-project/mindD/gen/mindd/kv/v1"
	leasev1 "github.com/vibed-project/mindD/gen/mindd/lease/v1"
)

// ErrSourceBusy means another process holds the source's lease.
var ErrSourceBusy = errors.New("ingest: source is being synced by another process")

// SyncOptions tunes one Sync.
type SyncOptions struct {
	// RetryFailed also retries items parked as failed.
	RetryFailed bool
}

// Result counts what one Sync did.
type Result struct {
	Discovered int
	Indexed    int
	Unchanged  int
	Deleted    int
	Retry      int
	Failed     int
	// Retried is how many items were picked up from earlier runs' failures.
	Retried int
	// Cursor is where discovery stands after the run.
	Cursor string
	// More is true when the run stopped at max_items_per_run, so there is
	// more to discover.
	More bool
}

func (r *Result) add(o Outcome) {
	switch o {
	case OutcomeIndexed:
		r.Indexed++
	case OutcomeUnchanged:
		r.Unchanged++
	case OutcomeDeleted:
		r.Deleted++
	case OutcomeRetry:
		r.Retry++
	case OutcomeFailed:
		r.Failed++
	}
}

// Sync runs one pass over the source: it takes the source's lease, retries
// earlier failures, discovers what changed since the stored cursor, processes
// every item and stores the new cursor.
//
// The cursor moves only when discovery finished and every discovered item was
// handed to the pipeline, so a crash or a lost lease means the next run
// discovers the same items again. Items that fail are not lost with the
// cursor: their state holds them for the next run.
func (e *Engine) Sync(ctx context.Context, opts SyncOptions) (Result, error) {
	cfg := e.Config
	var res Result

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	stopBeat, err := e.holdLease(ctx, cancel)
	if err != nil {
		return res, err
	}
	defer stopBeat()

	cursor, cursorVer, err := e.loadCursor(ctx)
	if err != nil {
		return res, err
	}

	type job struct {
		it   Item
		done *sync.WaitGroup // set for retried items, which finish before discovery starts
	}
	var mu sync.Mutex
	conflicts := 0
	work := make(chan job)
	var wg sync.WaitGroup
	for range cfg.Workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range work {
				out, err := e.Process(ctx, j.it, opts.RetryFailed)
				mu.Lock()
				res.add(out)
				if errors.Is(err, ErrStateConflict) {
					conflicts++
				}
				mu.Unlock()
				if errors.Is(err, ErrInjectedCrash) {
					cancel(err)
				}
				if j.done != nil {
					j.done.Done()
				}
			}
		}()
	}

	// feed hands one item to the pool, or reports why the run is over.
	feed := func(j job) error {
		select {
		case work <- j:
			return nil
		case <-ctx.Done():
			if j.done != nil {
				j.done.Done()
			}
			return context.Cause(ctx)
		}
	}

	// Earlier failures first, and finished before discovery starts, so that a
	// retried item is never processed beside a newer revision of itself. They
	// hold no place in the cursor.
	var retrying sync.WaitGroup
	retried, retryErr := e.retryItems(ctx, opts, func(it Item) error {
		retrying.Add(1)
		return feed(job{it: it, done: &retrying})
	})
	retrying.Wait()
	res.Retried = retried

	var next string
	var discoverErr error
	if retryErr == nil {
		_, lister := e.Connector.(Lister)
		var seen map[string]bool
		if lister {
			seen = map[string]bool{}
		}
		count := 0
		prev := cursor
		next, discoverErr = e.Connector.Discover(ctx, cursor, func(it Item) error {
			if cfg.MaxItemsPerRun > 0 && count >= cfg.MaxItemsPerRun {
				res.More = true
				return ErrStopDiscovery
			}
			if lister {
				// The sweep below trusts the order: an item listed out of
				// order could be taken for a deleted one.
				if it.Deleted || it.ID == "" || (prev != "" && it.ID <= prev) {
					return fmt.Errorf("connector listed %q after %q: a Lister lists existing items in ascending order", it.ID, prev)
				}
				prev = it.ID
				seen[it.ID] = true
			}
			count++
			mu.Lock()
			res.Discovered++
			mu.Unlock()
			return feed(job{it: it})
		})
		if lister && discoverErr == nil && ctx.Err() == nil {
			discoverErr = e.sweep(ctx, cursor, next, res.More, seen, func(it Item) error { return feed(job{it: it}) })
		}
	}
	close(work)
	wg.Wait()

	if cause := context.Cause(ctx); cause != nil {
		return res, cause
	}
	if retryErr != nil {
		return res, retryErr
	}
	if discoverErr != nil {
		return res, fmt.Errorf("discover: %w", discoverErr)
	}
	if conflicts > 0 {
		// Some item was left to another owner without a note; keep the cursor
		// so that the next run discovers it again.
		return res, fmt.Errorf("%d items changed under us: %w", conflicts, ErrStateConflict)
	}
	res.Cursor = next
	if next != cursor {
		if err := e.saveCursor(ctx, next, cursorVer); err != nil {
			return res, err
		}
	}
	e.recorder().Synced(cfg.Source)
	return res, nil
}

// sweep feeds, as deleted, every item with state in the range a Lister's run
// covered that the run did not list. The range starts after from; it ends at
// to when the run stopped early, and covers the rest of the source otherwise.
func (e *Engine) sweep(ctx context.Context, from, to string, stopped bool, seen map[string]bool, feed func(Item) error) error {
	var gone []Item
	known := 0
	err := e.scanStates(ctx, func(st ItemState) {
		if st.Status == StatusDeleted {
			return
		}
		known++
		before := from != "" && st.ItemID <= from
		after := stopped && st.ItemID > to
		if before || after || seen[st.ItemID] {
			return
		}
		// The generation tells two deletions of one revision apart.
		gone = append(gone, Item{ID: st.ItemID, Rev: fmt.Sprintf("deleted@%d", st.Generation), Deleted: true})
	})
	if err != nil {
		return err
	}
	// A whole pass that lists nothing at all is more likely a missing mount or
	// a wrong prefix than a source emptied on purpose.
	if from == "" && !stopped && len(seen) == 0 && len(gone) > 0 {
		return fmt.Errorf("the source listed no items but %d are indexed; refusing to delete them all (check the connector's root, bucket or prefix)", known)
	}
	slices.SortFunc(gone, func(a, b Item) int { return strings.Compare(a.ID, b.ID) })
	for _, it := range gone {
		if err := feed(it); err != nil {
			return err
		}
	}
	return nil
}

// retryItems feeds the items earlier runs left in retry (and, if asked, failed).
func (e *Engine) retryItems(ctx context.Context, opts SyncOptions, feed func(Item) error) (int, error) {
	var parked []Item
	err := e.scanStates(ctx, func(st ItemState) {
		if st.Item == nil {
			return
		}
		if st.Status == StatusRetry || (opts.RetryFailed && st.Status == StatusFailed) {
			parked = append(parked, *st.Item)
		}
	})
	if err != nil {
		return 0, err
	}
	n := 0
	for _, it := range parked {
		if err := feed(it); err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}

// scanStates calls fn with every readable item state of the source.
func (e *Engine) scanStates(ctx context.Context, fn func(ItemState)) error {
	after := ""
	for {
		var page []*kvv1.KVItem
		err := e.do(ctx, func(ctx context.Context) error {
			stream, err := e.Client.KV().Scan(ctx, &kvv1.ScanRequest{
				Namespace: e.Config.State, KeyPrefix: e.Config.itemPrefix(), IncludeValues: true,
				StartAfter: after, Limit: 500,
			})
			if err != nil {
				return err
			}
			page = page[:0]
			for {
				kv, err := stream.Recv()
				if err != nil {
					if errors.Is(err, errEOF) {
						return nil
					}
					return err
				}
				page = append(page, kv)
			}
		})
		if err != nil {
			return fmt.Errorf("scan item state: %w", err)
		}
		for _, kv := range page {
			after = kv.GetKey()
			var st ItemState
			if json.Unmarshal(kv.GetValue(), &st) != nil {
				continue
			}
			fn(st)
		}
		if len(page) < 500 {
			return nil
		}
	}
}

func (e *Engine) loadCursor(ctx context.Context) (string, uint64, error) {
	var resp *kvv1.GetResponse
	err := e.do(ctx, func(ctx context.Context) (err error) {
		resp, err = e.Client.KV().Get(ctx, &kvv1.GetRequest{Namespace: e.Config.State, Key: e.Config.cursorKey()})
		return err
	})
	if err != nil {
		return "", 0, fmt.Errorf("read cursor: %w", err)
	}
	return string(resp.GetValue()), resp.GetVersion(), nil
}

func (e *Engine) saveCursor(ctx context.Context, cursor string, ver uint64) error {
	err := e.do(ctx, func(ctx context.Context) error {
		_, err := e.Client.KV().Put(ctx, &kvv1.PutRequest{
			Namespace: e.Config.State, Key: e.Config.cursorKey(), Value: []byte(cursor), IfVersion: &ver,
		})
		return err
	})
	if status.Code(err) == codes.FailedPrecondition {
		return fmt.Errorf("cursor changed under us: %w", ErrStateConflict)
	}
	if err != nil {
		return fmt.Errorf("write cursor: %w", err)
	}
	return nil
}

// holdLease takes the source's lease and keeps it alive until the returned
// function runs. If a renewal fails the lease is gone, and cancel ends the run
// with that as its cause.
func (e *Engine) holdLease(ctx context.Context, cancel context.CancelCauseFunc) (func(), error) {
	cfg := e.Config
	var h *leasev1.LeaseHandle
	err := e.do(ctx, func(ctx context.Context) error {
		resp, err := e.Client.Lease().Acquire(ctx, &leasev1.AcquireRequest{
			Namespace: cfg.Lease, Key: cfg.leaseKey(), Ttl: durationpb(cfg.LeaseTTL),
		})
		if err == nil {
			h = resp.GetHandle()
		}
		return err
	})
	if status.Code(err) == codes.FailedPrecondition {
		return nil, ErrSourceBusy
	}
	if err != nil {
		return nil, fmt.Errorf("acquire lease: %w", err)
	}

	beat, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(cfg.LeaseTTL / 3)
		defer t.Stop()
		for {
			select {
			case <-beat.Done():
				return
			case <-t.C:
				_, err := e.Client.Lease().Renew(beat, &leasev1.RenewRequest{
					HolderId: h.GetHolderId(), Namespace: cfg.Lease, Key: cfg.leaseKey(), Ttl: durationpb(cfg.LeaseTTL),
				})
				if err != nil && beat.Err() == nil {
					cancel(fmt.Errorf("lost the lease on source %q: %w", cfg.Source, err))
					return
				}
			}
		}
	}()
	return func() {
		stop()
		<-done
		rel, cancelRel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelRel()
		_, _ = e.Client.Lease().Release(rel, &leasev1.ReleaseRequest{
			HolderId: h.GetHolderId(), Namespace: cfg.Lease, Key: cfg.leaseKey(),
		})
	}, nil
}

var errEOF = io.EOF

func durationpb(d time.Duration) *durpb.Duration { return durpb.New(d) }
