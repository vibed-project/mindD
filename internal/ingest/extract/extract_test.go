package extract_test

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/ingest"
	"github.com/vibed-project/mindD/internal/ingest/extract"
)

func run(t *testing.T, ct, id, body string) (ingest.Document, error) {
	t.Helper()
	return extract.Text().Extract(context.Background(), ingest.Item{ID: id, ContentType: ct}, strings.NewReader(body))
}

type blk struct{ kind, text, heading, loc string }

func blocks(d ingest.Document) []blk {
	var out []blk
	for _, b := range d.Blocks {
		out = append(out, blk{b.Kind, b.Text, strings.Join(b.Heading, "/"), b.Locator})
	}
	return out
}

func TestByType(t *testing.T) {
	_, err := run(t, "application/pdf", "a.pdf", "%PDF")
	require.Error(t, err)
	assert.True(t, ingest.IsPermanent(err), "an unknown type can never succeed")

	d, err := run(t, "text/plain; charset=utf-8", "a.txt", "hi")
	require.NoError(t, err)
	assert.Len(t, d.Blocks, 1, "parameters of the content type are ignored")
}

func TestBinaryIsPermanent(t *testing.T) {
	for _, ct := range []string{"text/plain", "text/markdown"} {
		_, err := run(t, ct, "x", "abc\x00def")
		require.Error(t, err)
		assert.True(t, ingest.IsPermanent(err))
	}
}

func TestPlainText(t *testing.T) {
	d, err := run(t, "text/plain", "dir/notes.txt", "\xef\xbb\xbfone\r\ntwo\r\n\r\n\r\nthree\xff\n")
	require.NoError(t, err)
	assert.Equal(t, "notes", d.Fields["title"])
	assert.Equal(t, []blk{
		{"paragraph", "one\ntwo", "", "lines=1-2"},
		{"paragraph", "three�", "", "lines=5"},
	}, blocks(d))
}

func TestMarkdown(t *testing.T) {
	src := strings.Join([]string{
		"Intro text", // 1
		"",           // 2
		"Setext",     // 3
		"======",     // 4
		"",           // 5
		"## A",       // 6
		"",           // 7
		"| x | y |",  // 8
		"|---|---|",  // 9
		"| 1 | 2 |",  // 10
		"",           // 11
		"### A.1",    // 12
		"text",       // 13
		"## B *em*",  // 14
		"    code",   // 15
		"",           // 16
		"***",        // 17
		"<div>x</div>",
	}, "\n")
	d, err := run(t, "text/markdown", "guide.md", src)
	require.NoError(t, err)
	assert.Equal(t, "Setext", d.Fields["title"], "the first level-one heading names the document")
	assert.Equal(t, []blk{
		{"paragraph", "Intro text", "", "lines=1"},
		{"heading", "Setext\n======", "Setext", "lines=3-4"},
		{"heading", "## A", "Setext/A", "lines=6"},
		{"table", "| x | y |\n|---|---|\n| 1 | 2 |", "Setext/A", "lines=8-10"},
		{"heading", "### A.1", "Setext/A/A.1", "lines=12"},
		{"paragraph", "text", "Setext/A/A.1", "lines=13"},
		{"heading", "## B *em*", "Setext/B em", "lines=14"},
		{"code", "    code", "Setext/B em", "lines=15"},
		{"html", "<div>x</div>", "Setext/B em", "lines=18"},
	}, blocks(d))
}

func TestMarkdownFrontMatter(t *testing.T) {
	d, err := run(t, "text/markdown", "a.md", "---\ntitle: 'From front matter'\ntags: [a]\n---\n# Heading\n\nBody\n")
	require.NoError(t, err)
	assert.Equal(t, "From front matter", d.Fields["title"])
	assert.Equal(t, []blk{
		{"heading", "# Heading", "Heading", "lines=5"},
		{"paragraph", "Body", "Heading", "lines=7"},
	}, blocks(d), "front matter is not text, and line numbers still match the file")

	d, err = run(t, "text/markdown", "dir/plain-name.md", "---\nnot closed\n")
	require.NoError(t, err)
	assert.Equal(t, "plain-name", d.Fields["title"], "an unclosed block is not front matter")
}

func TestMarkdownEmpty(t *testing.T) {
	d, err := run(t, "text/markdown", "e.md", "\n\n---\n\n")
	require.NoError(t, err)
	assert.Empty(t, d.Blocks)
	assert.Equal(t, "e", d.Fields["title"])
}
