package recall

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/vibed-project/mindD/gen/mindd/common/v1"
	contextv1 "github.com/vibed-project/mindD/gen/mindd/context/v1"
)

var t0 = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

// pass is a passage candidate; doc and rev may be empty.
func pass(ns, id, doc, rev string, created time.Duration, text string) *candidate {
	c := newCandidate(&contextv1.Item{
		Ref:  &commonv1.Ref{Block: "semantic", Namespace: ns, Id: id},
		Kind: contextv1.Item_KIND_PASSAGE, Text: text, CreatedAt: timestamppb.New(t0.Add(created)),
	}, 0)
	if doc != "" {
		c.docKey, c.docRev = ns+"\x00"+doc, rev
	}
	return c
}

func ids(items []*fusedItem) []string {
	out := make([]string, len(items))
	for i, f := range items {
		out[i] = f.item.GetRef().GetId()
	}
	return out
}

func TestFuse(t *testing.T) {
	a, b, c := pass("n1", "a", "", "", 0, "x"), pass("n1", "b", "", "", 0, "x"), pass("n2", "c", "", "", 0, "x")
	a2 := pass("n2", "a", "", "", 0, "x") // same id, other namespace: another record
	ev := newCandidate(&contextv1.Item{Ref: &commonv1.Ref{Block: "episodic", Namespace: "s", Id: "e"}, Kind: contextv1.Item_KIND_EVENT, Text: "e"}, 0)
	got := fuse([]list{
		{lane: contextv1.Lane_LANE_EPISODIC, namespace: "s", cands: []*candidate{ev}},
		{lane: contextv1.Lane_LANE_SEMANTIC, namespace: "n1", cands: []*candidate{a, b}},
		{lane: contextv1.Lane_LANE_SEMANTIC, namespace: "n2", cands: []*candidate{c, a2}},
	}, Config{})
	// Three items tie at rank 1 (1/61) and two at rank 2: ties go to the
	// semantic lane first, then by key (block, namespace, kind, id).
	assert.Equal(t, []string{"a", "c", "e", "b", "a"}, ids(got))
	assert.InDelta(t, 1.0/61, got[0].score, 1e-12)
	assert.Equal(t, "n2", got[4].item.GetRef().GetNamespace())

	// The same item in two lists sums both ranks and names both lanes.
	shared := pass("n1", "s", "", "", 0, "x")
	got = fuse([]list{
		{lane: contextv1.Lane_LANE_SEMANTIC, namespace: "n1", cands: []*candidate{a, shared}},
		{lane: contextv1.Lane_LANE_GRAPH, namespace: "g", cands: []*candidate{shared}},
	}, Config{Weights: map[contextv1.Lane]float64{contextv1.Lane_LANE_GRAPH: 2}})
	assert.Equal(t, []string{"s", "a"}, ids(got))
	assert.InDelta(t, 1.0/62+2.0/61, got[0].score, 1e-12)
	assert.Equal(t, []contextv1.Lane{contextv1.Lane_LANE_SEMANTIC, contextv1.Lane_LANE_GRAPH}, got[0].lanes)
	require.Len(t, got[0].ranks, 2)
	assert.Equal(t, uint32(2), got[0].ranks[0].GetRank())

	// The input order of the lists does not matter.
	again := fuse([]list{
		{lane: contextv1.Lane_LANE_GRAPH, namespace: "g", cands: []*candidate{shared}},
		{lane: contextv1.Lane_LANE_SEMANTIC, namespace: "n1", cands: []*candidate{a, shared}},
	}, Config{Weights: map[contextv1.Lane]float64{contextv1.Lane_LANE_GRAPH: 2}})
	assert.Equal(t, ids(got), ids(again))
	assert.Equal(t, got[0].score, again[0].score) //nolint:testifylint // the sums must be bit for bit equal
}

func TestDedup(t *testing.T) {
	cases := []struct {
		name  string
		in    []*candidate
		max   int
		wants []string
	}{
		{
			name: "newest revision wins, in rank order",
			in: []*candidate{
				pass("n", "d.old.0", "d", "old", 1*time.Minute, "x"),
				pass("n", "d.new.0", "d", "new", 2*time.Minute, "x"),
				pass("n", "d.old.1", "d", "old", 1*time.Minute, "x"),
				pass("n", "d.new.1", "d", "new", 2*time.Minute, "x"),
			},
			max:   3,
			wants: []string{"d.new.0", "d.new.1"},
		},
		{
			// Revision ids are hashes and have no order; only time decides.
			name: "revision ids do not order revisions",
			in: []*candidate{
				pass("n", "d.zzz.0", "d", "zzz", 1*time.Minute, "x"),
				pass("n", "d.aaa.0", "d", "aaa", 2*time.Minute, "x"),
			},
			max:   3,
			wants: []string{"d.aaa.0"},
		},
		{
			name: "at most max per document; other documents and items untouched",
			in: []*candidate{
				pass("n", "d.r.0", "d", "r", 0, "x"),
				pass("n", "d.r.1", "d", "r", 0, "x"),
				pass("n", "e.r.0", "e", "r", 0, "x"),
				pass("n", "d.r.2", "d", "r", 0, "x"),
				pass("n", "loose", "", "", 0, "x"),
			},
			max:   2,
			wants: []string{"d.r.0", "d.r.1", "e.r.0", "loose"},
		},
		{
			name: "the same doc id in another namespace is another document",
			in: []*candidate{
				pass("n1", "d.a.0", "d", "a", 2*time.Minute, "x"),
				pass("n2", "d.b.0", "d", "b", 1*time.Minute, "x"),
			},
			max:   3,
			wants: []string{"d.a.0", "d.b.0"},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			in := make([]*fusedItem, len(c.in))
			for i, cand := range c.in {
				in[i] = &fusedItem{candidate: cand}
			}
			assert.Equal(t, c.wants, ids(dedup(in, c.max)))
		})
	}
}

func TestPack(t *testing.T) {
	mk := func(texts ...string) []*fusedItem {
		var out []*fusedItem
		for i, s := range texts {
			out = append(out, &fusedItem{candidate: pass("n", string(rune('a'+i)), "", "", 0, s)})
		}
		return out
	}
	t40 := strings.Repeat("w", 40) // 10 tokens

	kept, tokens, dropped := pack(mk(t40, t40, t40), Budget{MaxItems: 2, MaxTokens: 100})
	assert.Equal(t, []string{"a", "b"}, ids(kept))
	assert.Equal(t, 20, tokens)
	assert.Equal(t, 1, dropped)

	// Too large for what is left: skipped, and a smaller one still fits.
	kept, tokens, dropped = pack(mk(t40, strings.Repeat("w", 400), "tiny"), Budget{MaxItems: 10, MaxTokens: 20})
	assert.Equal(t, []string{"a", "c"}, ids(kept))
	assert.Equal(t, 11, tokens)
	assert.Equal(t, 1, dropped)

	// Over max_item_tokens: cut at a word and marked.
	long := strings.Repeat("word ", 40) // 200 bytes, 50 tokens
	kept, tokens, _ = pack(mk(long), Budget{MaxItems: 10, MaxTokens: 100, MaxItemTokens: 10})
	require.Len(t, kept, 1)
	assert.True(t, kept[0].item.GetTruncated())
	assert.LessOrEqual(t, len(kept[0].item.GetText()), 40)
	assert.True(t, strings.HasSuffix(kept[0].item.GetText(), "word"))
	assert.Equal(t, int(kept[0].item.GetApproxTokens()), tokens)
}

func TestTruncateKeepsRunes(t *testing.T) {
	s := strings.Repeat("ä", 30) // 60 bytes
	got, cut := truncate(s, 3)   // 12 bytes
	assert.True(t, cut)
	assert.Equal(t, strings.Repeat("ä", 6), got)
	got, cut = truncate("short", 3)
	assert.False(t, cut)
	assert.Equal(t, "short", got)
}

func TestApproxTokens(t *testing.T) {
	assert.Equal(t, 1, approxTokens(""))
	assert.Equal(t, 1, approxTokens("abcd"))
	assert.Equal(t, 2, approxTokens("abcde"))
}
