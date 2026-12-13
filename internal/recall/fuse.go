package recall

import (
	"cmp"
	"slices"

	contextv1 "github.com/vibed-project/mindD/gen/mindd/context/v1"
)

// fusedItem is a candidate after fusion: its score summed over every list
// that ranked it.
type fusedItem struct {
	*candidate
	score float64
	lanes []contextv1.Lane
	ranks []*contextv1.LaneRank
}

// fuse merges the lists by reciprocal rank fusion: an item at rank r (from 1)
// in a list of lane l adds weight(l) / (k + r). Lists are read in lane and
// namespace order, so the sums, and every tie, come out the same each time.
func fuse(lists []list, cfg Config) []*fusedItem {
	ordered := slices.Clone(lists)
	slices.SortStableFunc(ordered, func(a, b list) int {
		return cmp.Or(cmp.Compare(a.lane, b.lane), cmp.Compare(a.namespace, b.namespace))
	})
	k := cfg.rrfK()
	byKey := map[string]*fusedItem{}
	var out []*fusedItem
	for _, l := range ordered {
		w := cfg.weight(l.lane)
		for i, c := range l.cands {
			f, ok := byKey[c.key]
			if !ok {
				f = &fusedItem{candidate: c}
				byKey[c.key] = f
				out = append(out, f)
			}
			rank := i + 1
			f.score += w / (k + float64(rank))
			if !slices.Contains(f.lanes, l.lane) {
				f.lanes = append(f.lanes, l.lane)
			}
			f.ranks = append(f.ranks, &contextv1.LaneRank{
				Lane: l.lane, Namespace: l.namespace, Rank: uint32(rank), RawScore: c.raw, //nolint:gosec // bounded by the caps
			})
		}
	}
	sortFused(out)
	return out
}

// sortFused orders by score, best first. Every lane's first item scores the
// same, so ties are common: they go to the lane that matched the query
// (semantic, then graph, episodic, kv), then to the key, so equal scores
// always come out in the same order.
func sortFused(items []*fusedItem) {
	slices.SortStableFunc(items, func(a, b *fusedItem) int {
		return cmp.Or(cmp.Compare(b.score, a.score), cmp.Compare(a.lanes[0], b.lanes[0]), cmp.Compare(a.key, b.key))
	})
}

// dedup keeps, of each document, only the newest revision's passages, and of
// those at most maxPerDoc, the best ranked. Items must be in rank order.
//
// A revision's age is the newest creation time among its passages. Hashes and
// ETags have no order, but each revision is written on new ids after the
// one before it, so its passages are created later.
func dedup(items []*fusedItem, maxPerDoc int) []*fusedItem {
	type rev struct {
		id     string
		newest int64
	}
	// The revision holding the document's newest passage is the revision
	// whose newest passage is newest.
	newest := map[string]rev{}
	for _, f := range items {
		if f.docKey == "" {
			continue
		}
		at := f.item.GetCreatedAt().AsTime().UnixNano()
		r, ok := newest[f.docKey]
		switch {
		case !ok, at > r.newest, at == r.newest && f.docRev > r.id:
			newest[f.docKey] = rev{id: f.docRev, newest: at}
		}
	}
	perDoc := map[string]int{}
	out := items[:0:0]
	for _, f := range items {
		if f.docKey != "" {
			if f.docRev != newest[f.docKey].id || perDoc[f.docKey] >= maxPerDoc {
				continue
			}
			perDoc[f.docKey]++
		}
		out = append(out, f)
	}
	return out
}

// pack takes items in rank order while they fit: at most maxItems, and text
// of at most maxTokens together. An item too large for what is left is
// skipped and a smaller one after it may still fit. Text over maxItemTokens
// is cut first. It returns the items kept, their tokens and how many were
// left out.
func pack(items []*fusedItem, b Budget) (kept []*fusedItem, tokens, dropped int) {
	for _, f := range items {
		if len(kept) == b.MaxItems {
			dropped++
			continue
		}
		if text, cut := truncate(f.item.GetText(), b.MaxItemTokens); cut {
			f.item.Text, f.item.Truncated = text, true
			f.item.ApproxTokens = uint32(approxTokens(text)) //nolint:gosec // bounded by the text length
		}
		n := int(f.item.GetApproxTokens())
		if tokens+n > b.MaxTokens {
			dropped++
			continue
		}
		tokens += n
		kept = append(kept, f)
	}
	return kept, tokens, dropped
}
