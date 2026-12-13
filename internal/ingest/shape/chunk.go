// Package shape turns extracted documents into the records mindD stores.
//
// Chunker cuts a document into passages of about a fixed size, structure
// first: a heading starts a new passage, blocks are packed whole while they
// fit, and only a block too large for a passage is cut, code and tables at
// line ends, prose at sentence ends. Sizes are in tokens, estimated as
// characters divided by four.
package shape

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	commonv1 "github.com/vibed-project/mindD/gen/mindd/common/v1"
	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
	"github.com/vibed-project/mindD/internal/ingest"
)

// CharsPerToken is the estimate used to turn token sizes into characters.
const CharsPerToken = 4

// Defaults for Chunker.
const (
	DefaultMaxTokens     = 400
	DefaultOverlapTokens = 40
)

// HeadingSeparator joins a heading path in record metadata.
const HeadingSeparator = " > "

// Chunker is an ingest.Shaper that makes one semantic record per passage.
type Chunker struct {
	// MaxTokens bounds a passage, overlap included.
	MaxTokens int
	// OverlapTokens is how much of a passage's end is repeated at the start
	// of the next one in the same section, so that a sentence cut between
	// two passages is found in either.
	OverlapTokens int
}

func (c Chunker) sizes() (maxChars, overlapChars int) {
	maxT, ovT := c.MaxTokens, c.OverlapTokens
	if maxT <= 0 {
		maxT = DefaultMaxTokens
	}
	if ovT < 0 || ovT*2 > maxT {
		ovT = 0
	}
	return maxT * CharsPerToken, ovT * CharsPerToken
}

// piece is a part of a block that fits in a passage.
type piece struct {
	text string
	// unit, first and last are the piece's place as a range ("lines",
	// "page", "slide", ...); first is 0 when the locator is not a range.
	unit  string
	first int
	last  int
	loc   string // the block's own locator, used when there are no lines
	// sep joins the piece to the one before it when both come from the same
	// block ("\n" or " ", as in the source); pieces of different blocks are
	// joined by a blank line.
	sep string
}

type section struct {
	path   []string
	pieces []piece
}

// Shape implements ingest.Shaper.
func (c Chunker) Shape(_ context.Context, _ ingest.Item, d ingest.Document) (ingest.Batch, error) {
	maxChars, overlapChars := c.sizes()
	var sections []*section
	var cur *section
	for _, b := range d.Blocks {
		if strings.TrimSpace(b.Text) == "" {
			continue
		}
		if cur == nil || b.Kind == "heading" || !equal(cur.path, b.Heading) {
			cur = &section{path: b.Heading}
			sections = append(sections, cur)
		}
		cur.pieces = append(cur.pieces, split(b, maxChars-overlapChars)...)
	}

	var out ingest.Batch
	title := d.Fields["title"]
	for _, s := range sections {
		for _, p := range pack(s.pieces, maxChars, overlapChars) {
			meta := map[string]string{"origin": "source", "locator": p.loc}
			if title != "" {
				meta["title"] = title
			}
			if len(s.path) > 0 {
				meta["heading_path"] = strings.Join(s.path, HeadingSeparator)
			}
			out.Records = append(out.Records, &semanticv1.Record{
				Content:  p.text,
				Modality: semanticv1.Modality_MODALITY_TEXT,
				Metadata: meta,
				// An empty block stands for the item's raw artifact; the
				// engine fills it in and keeps the fragment.
				DerivedFrom: []*commonv1.Ref{{Fragment: p.loc}},
			})
		}
	}
	return out, nil
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// chunk is a finished passage.
type chunk struct {
	text string
	loc  string
}

// pack joins pieces into passages of at most maxChars. Each passage after the
// first starts with the end of the one before it.
func pack(pieces []piece, maxChars, overlapChars int) []chunk {
	var out []chunk
	var parts []piece
	size := 0
	emit := func() {
		if len(parts) == 0 {
			return
		}
		var b strings.Builder
		for i, p := range parts {
			if i > 0 {
				b.WriteString(joiner(p))
			}
			b.WriteString(p.text)
		}
		out = append(out, chunk{text: b.String(), loc: locate(parts)})
	}
	for _, p := range pieces {
		if len(parts) > 0 && size+len(joiner(p))+len(p.text) > maxChars {
			emit()
			prev := parts[len(parts)-1]
			parts, size = parts[:0], 0
			if tail := overlap(out[len(out)-1].text, overlapChars); tail != "" && len(tail)+len(joiner(p))+len(p.text) <= maxChars {
				// The overlap belongs to the last piece of the passage before.
				first := 0
				switch {
				case prev.first > 0 && prev.unit == "lines":
					first = max(prev.first, prev.last-strings.Count(tail, "\n"))
				case prev.first > 0:
					first = prev.last // the overlap is the end of the last page, slide, ...
				}
				parts = append(parts, piece{text: tail, unit: prev.unit, first: first, last: prev.last, loc: prev.loc})
				size = len(tail)
			}
		}
		if len(parts) > 0 {
			size += len(joiner(p))
		}
		parts = append(parts, p)
		size += len(p.text)
	}
	emit()
	return out
}

func joiner(p piece) string {
	if p.sep != "" {
		return p.sep
	}
	return "\n\n"
}

// locate merges the ranges of a passage's pieces ("lines=3-9", "page=2-3").
// Pieces whose locators are not ranges of one unit keep the first locator.
func locate(parts []piece) string {
	first, last := 0, 0
	unit := parts[0].unit
	for _, p := range parts {
		if p.first == 0 || p.unit != unit {
			return parts[0].loc
		}
		if first == 0 || p.first < first {
			first = p.first
		}
		if p.last > last {
			last = p.last
		}
	}
	if first == last {
		return fmt.Sprintf("%s=%d", unit, first)
	}
	return fmt.Sprintf("%s=%d-%d", unit, first, last)
}

// overlap returns about the last n bytes of s, starting at a word.
func overlap(s string, n int) string {
	if n <= 0 || len(s) <= n {
		return ""
	}
	i := len(s) - n
	for i < len(s) && !utf8.RuneStart(s[i]) {
		i++
	}
	// Start at a line if one starts in the tail (code, wrapped prose),
	// otherwise at a word.
	if j := strings.IndexByte(s[i:], '\n'); j >= 0 {
		i += j + 1
	} else if j := strings.IndexFunc(s[i:], unicode.IsSpace); j >= 0 {
		i += j
	} else {
		return ""
	}
	return strings.Trim(s[i:], "\n ")
}

// parseRange reads a "<unit>=a" or "<unit>=a-b" locator, such as
// "lines=3-9" or "page=2".
func parseRange(loc string) (string, int, int, bool) {
	unit, rest, ok := strings.Cut(loc, "=")
	if !ok || unit == "" || strings.ContainsAny(unit, " ,;") {
		return "", 0, 0, false
	}
	as, bs, isRange := strings.Cut(rest, "-")
	if !isRange {
		bs = as
	}
	a, errA := strconv.Atoi(as)
	b, errB := strconv.Atoi(bs)
	if errA != nil || errB != nil || a <= 0 || b < a {
		return "", 0, 0, false
	}
	return unit, a, b, true
}

// split cuts a block into pieces of at most limit bytes.
func split(b ingest.Block, limit int) []piece {
	unit, first, last, isRange := parseRange(b.Locator)
	mk := func(text string, off int) piece {
		p := piece{text: text, loc: b.Locator, unit: unit}
		switch {
		case isRange && unit == "lines":
			// A part of a block knows its own lines.
			p.first = first + strings.Count(b.Text[:off], "\n")
			p.last = p.first + strings.Count(text, "\n")
		case isRange:
			p.first, p.last = first, last
		}
		return p
	}
	if len(b.Text) <= limit {
		return []piece{mk(b.Text, 0)}
	}
	var units []span
	// Code and tables keep their indentation; only line ends are trimmed.
	cutset := " \t\n"
	if b.Kind == "code" || b.Kind == "table" {
		units = lineSpans(b.Text)
		cutset = "\n"
	} else {
		units = sentenceSpans(b.Text)
	}
	var out []piece
	start, end := -1, -1
	prevEnd := -1
	flush := func() {
		if start >= 0 {
			t := strings.Trim(b.Text[start:end], cutset)
			if strings.TrimSpace(t) != "" {
				off := start + strings.Index(b.Text[start:end], t)
				p := mk(t, off)
				if prevEnd >= 0 {
					p.sep = " "
					if strings.Contains(b.Text[prevEnd:off], "\n") {
						p.sep = "\n"
					}
				}
				prevEnd = off + len(t)
				out = append(out, p)
			}
		}
		start, end = -1, -1
	}
	for _, u := range units {
		if u.end-u.start > limit {
			flush()
			for _, h := range hardSpans(b.Text, u, limit) {
				start, end = h.start, h.end
				flush()
			}
			continue
		}
		if start >= 0 && u.end-start > limit {
			flush()
		}
		if start < 0 {
			start = u.start
		}
		end = u.end
	}
	flush()
	return out
}

type span struct{ start, end int }

// lineSpans cuts text after each line end.
func lineSpans(s string) []span {
	var out []span
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == '\n' {
			out = append(out, span{start, i + 1})
			start = i + 1
		}
	}
	if start < len(s) {
		out = append(out, span{start, len(s)})
	}
	return out
}

// sentenceSpans cuts text after ".", "!" or "?" followed by a space, and at
// line ends. It is a heuristic: abbreviations cut too early, which costs a
// slightly smaller piece and nothing else.
func sentenceSpans(s string) []span {
	var out []span
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		cut := c == '\n'
		if (c == '.' || c == '!' || c == '?') && i+1 < len(s) && (s[i+1] == ' ' || s[i+1] == '\n') {
			cut = true
		}
		if cut {
			out = append(out, span{start, i + 1})
			start = i + 1
		}
	}
	if start < len(s) {
		out = append(out, span{start, len(s)})
	}
	return out
}

// hardSpans cuts a span longer than limit at the last space before the limit,
// or at a rune boundary if it has none.
func hardSpans(s string, u span, limit int) []span {
	var out []span
	for u.end-u.start > limit {
		cut := u.start + limit
		for cut > u.start && !utf8.RuneStart(s[cut]) {
			cut--
		}
		if sp := strings.LastIndexAny(s[u.start:cut], " \t\n"); sp > 0 {
			cut = u.start + sp + 1
		}
		out = append(out, span{u.start, cut})
		u.start = cut
	}
	return append(out, u)
}
