package shape_test

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/ingest"
	"github.com/vibed-project/mindD/internal/ingest/shape"
)

func chunks(t *testing.T, c shape.Chunker, blocks ...ingest.Block) []string {
	t.Helper()
	b, err := c.Shape(context.Background(), ingest.Item{}, ingest.Document{Blocks: blocks, Fields: map[string]string{"title": "T"}})
	require.NoError(t, err)
	var out []string
	for _, r := range b.Records {
		out = append(out, r.GetDerivedFrom()[0].GetFragment()+"|"+r.GetContent())
	}
	return out
}

func TestSectionsStartAtHeadings(t *testing.T) {
	c := shape.Chunker{MaxTokens: 100}
	got := chunks(t, c,
		ingest.Block{Kind: "paragraph", Text: "lead", Locator: "lines=1"},
		ingest.Block{Kind: "heading", Text: "# A", Heading: []string{"A"}, Locator: "lines=3"},
		ingest.Block{Kind: "paragraph", Text: "a1", Heading: []string{"A"}, Locator: "lines=4"},
		ingest.Block{Kind: "paragraph", Text: "a2", Heading: []string{"A"}, Locator: "lines=6"},
		ingest.Block{Kind: "heading", Text: "# B", Heading: []string{"B"}, Locator: "lines=8"},
	)
	assert.Equal(t, []string{"lines=1|lead", "lines=3-6|# A\n\na1\n\na2", "lines=8|# B"}, got)
}

func TestCodeKeptWholeWhenItFits(t *testing.T) {
	c := shape.Chunker{MaxTokens: 20, OverlapTokens: 0} // 80 characters
	code := "```\n" + strings.Repeat("x\n", 30) + "```" // 64 characters
	got := chunks(t, c,
		ingest.Block{Kind: "paragraph", Text: "A paragraph of thirty characters.", Locator: "lines=1"},
		ingest.Block{Kind: "code", Text: code, Locator: "lines=3-34"},
	)
	require.Len(t, got, 2)
	assert.Equal(t, "lines=3-34|"+code, got[1], "the block moves to its own passage instead of being cut")
}

func TestLongProseIsCutAtSentencesWithOverlap(t *testing.T) {
	c := shape.Chunker{MaxTokens: 20, OverlapTokens: 5} // 80 characters, 20 of overlap
	text := "First sentence is here. Second sentence follows it. Third sentence ends the paragraph now. Fourth one."
	got := chunks(t, c, ingest.Block{Kind: "paragraph", Text: text, Locator: "lines=7"})
	require.Greater(t, len(got), 1)
	for i, g := range got {
		loc, body, _ := strings.Cut(g, "|")
		assert.Equal(t, "lines=7", loc)
		assert.LessOrEqual(t, len(body), 80)
		if i > 0 {
			prev := got[i-1]
			// The passage starts with words the one before ended with.
			first := strings.Fields(body)[0]
			assert.Contains(t, prev, first, "passage %d should overlap the one before", i)
		}
	}
	assert.True(t, strings.HasPrefix(strings.SplitN(got[0], "|", 2)[1], "First sentence is here. Second sentence follows it."))
}

func TestWordWithoutSpacesIsCutHard(t *testing.T) {
	c := shape.Chunker{MaxTokens: 50, OverlapTokens: 0}
	text := strings.Repeat("ä", 300) // 600 bytes, no space
	got := chunks(t, c, ingest.Block{Kind: "paragraph", Text: text, Locator: "page=2"})
	require.Len(t, got, 3)
	joined := ""
	for _, g := range got {
		loc, body, _ := strings.Cut(g, "|")
		assert.Equal(t, "page=2", loc, "a locator that is not a line range is kept as it is")
		assert.LessOrEqual(t, len(body), 200)
		joined += body
	}
	assert.Equal(t, text, joined, "cuts fall between runes")
}

func TestMetadata(t *testing.T) {
	b, err := shape.Chunker{}.Shape(context.Background(), ingest.Item{}, ingest.Document{
		Blocks: []ingest.Block{{Kind: "paragraph", Text: "x", Heading: []string{"A", "B"}, Locator: "lines=2"}},
		Fields: map[string]string{"title": "Doc"},
	})
	require.NoError(t, err)
	require.Len(t, b.Records, 1)
	r := b.Records[0]
	assert.Equal(t, map[string]string{"title": "Doc", "heading_path": "A > B", "origin": "source", "locator": "lines=2"}, r.GetMetadata())
	assert.Equal(t, "MODALITY_TEXT", r.GetModality().String())
	assert.Empty(t, r.GetId(), "the engine assigns ids")
	assert.Empty(t, r.GetDerivedFrom()[0].GetBlock(), "the engine fills in the artifact")
}
