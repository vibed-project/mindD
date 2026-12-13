package extract_test

import (
	"archive/zip"
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/ingest"
	"github.com/vibed-project/mindD/internal/ingest/extract"
)

func runBytes(t *testing.T, ct, id string, body []byte) (ingest.Document, error) {
	t.Helper()
	return extract.Text().Extract(context.Background(), ingest.Item{ID: id, ContentType: ct}, bytes.NewReader(body))
}

func TestHTML(t *testing.T) {
	page := `<!doctype html><html><head><title> The  Guide </title>
<style>body{color:red}</style><script>var x = "not text";</script></head>
<body>
<header><a href="/">Home</a> <a href="/docs">Docs</a></header>
<nav><ul><li>Menu</li></ul></nav>
<main>
<h1>Install</h1>
<p>Run the <code>mindd</code>
   binary.<br>Then check it.</p>
<div>Loose text in a div</div>
<h2>Options</h2>
<ul><li>one</li><li>two <b>bold</b></li></ul>
<ol><li>first</li><li>second</li></ol>
<pre>  indented
    code</pre>
<table><tr><th>Key</th><th>Value</th></tr><tr><td>a|b</td><td>1</td></tr></table>
<blockquote>Quoted line</blockquote>
<div hidden>secret</div><span aria-hidden="true">icon</span>
<!-- a comment -->
<h2>Next</h2>
<p>End.</p>
</main>
<footer>© someone</footer>
</body></html>`
	d, err := run(t, "text/html; charset=utf-8", "site/guide.html", page)
	require.NoError(t, err)
	assert.Equal(t, "The Guide", d.Fields["title"])
	assert.Equal(t, []blk{
		{"heading", "# Install", "Install", "block=1"},
		{"paragraph", "Run the mindd binary.\nThen check it.", "Install", "block=2"},
		{"paragraph", "Loose text in a div", "Install", "block=3"},
		{"heading", "## Options", "Install/Options", "block=4"},
		{"list", "- one\n- two bold", "Install/Options", "block=5"},
		{"list", "1. first\n2. second", "Install/Options", "block=6"},
		{"code", "  indented\n    code", "Install/Options", "block=7"},
		{"table", "| Key | Value |\n| a\\|b | 1 |", "Install/Options", "block=8"},
		{"quote", "> Quoted line", "Install/Options", "block=9"},
		{"heading", "## Next", "Install/Next", "block=10"},
		{"paragraph", "End.", "Install/Next", "block=11"},
	}, blocks(d))
}

func TestHTMLWithoutMain(t *testing.T) {
	// No <main> and two articles: the whole body is read, chrome skipped.
	d, err := run(t, "text/html", "x/page.htm", `<body><nav>skip</nav>
<article><h1>First</h1><p>a</p></article><article><p>b</p></article>
<div role="navigation">skip too</div></body>`)
	require.NoError(t, err)
	assert.Equal(t, "First", d.Fields["title"], "no <title>: the first h1")
	assert.Equal(t, []blk{
		{"heading", "# First", "First", "block=1"},
		{"paragraph", "a", "First", "block=2"},
		{"paragraph", "b", "First", "block=3"},
	}, blocks(d))

	d, err = run(t, "text/html", "x/empty.html", "<p></p>")
	require.NoError(t, err)
	assert.Equal(t, "empty", d.Fields["title"])
	assert.Empty(t, d.Blocks)
}

func TestHTMLCharset(t *testing.T) {
	latin1 := "<html><head><meta charset=\"iso-8859-1\"></head><body><p>Gr\xfc\xdfe</p></body></html>"
	d, err := run(t, "text/html", "a.html", latin1)
	require.NoError(t, err)
	require.Len(t, d.Blocks, 1)
	assert.Equal(t, "Grüße", d.Blocks[0].Text)
}

func TestPDF(t *testing.T) {
	pdf := makePDF(t, "A (Test) Paper",
		[]string{"Introduction", "", "First paragraph, line one.", "Line two."},
		nil, // a page with no text: skipped
		[]string{"Third page."},
	)
	d, err := runBytes(t, "application/pdf", "papers/a.pdf", pdf)
	require.NoError(t, err)
	assert.Equal(t, "A (Test) Paper", d.Fields["title"])
	got := blocks(d)
	require.NotEmpty(t, got)
	var text strings.Builder
	for _, b := range got {
		assert.Equal(t, "paragraph", b.kind)
		assert.Contains(t, []string{"page=1", "page=3"}, b.loc, "page 2 has no text")
		text.WriteString(b.text + "\n")
	}
	for _, want := range []string{"Introduction", "First paragraph, line one.", "Line two.", "Third page."} {
		assert.Contains(t, text.String(), want)
	}
	assert.Equal(t, "page=3", got[len(got)-1].loc)
	assert.Equal(t, "Third page.", got[len(got)-1].text)

	// No title in the metadata: the file name.
	d, err = runBytes(t, "application/pdf", "papers/untitled.pdf", makePDF(t, "", []string{"x"}))
	require.NoError(t, err)
	assert.Equal(t, "untitled", d.Fields["title"])
}

func TestPDFFailures(t *testing.T) {
	cases := map[string][]byte{
		"not a pdf":    []byte("hello, I am not a PDF"),
		"empty":        nil,
		"no text":      makePDF(t, "Scan", nil, nil),
		"truncated":    makePDF(t, "T", []string{"some text"})[:200],
		"garbage tail": append([]byte("%PDF-1.7\n"), bytes.Repeat([]byte{0xff, 0x00, '('}, 5000)...),
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := runBytes(t, "application/pdf", "x.pdf", data)
			require.Error(t, err)
			assert.True(t, ingest.IsPermanent(err), "a broken PDF will not get better on retry: %v", err)
		})
	}
	// The engine still works after the failures.
	d, err := runBytes(t, "application/pdf", "ok.pdf", makePDF(t, "", []string{"still fine"}))
	require.NoError(t, err)
	require.Len(t, d.Blocks, 1)
	assert.Equal(t, "still fine", d.Blocks[0].Text)
}

func TestPDFDeadline(t *testing.T) {
	if testing.Short() {
		t.Skip("reads a large PDF")
	}
	// Enough pages that reading them takes far longer than the timeout.
	pages := make([][]string, 3000)
	for i := range pages {
		pages[i] = []string{strings.Repeat("Words on a page that takes a while to read. ", 20)}
	}
	big := makePDF(t, "", pages...)
	x := extract.PDF{Timeout: 50 * time.Millisecond}

	start := time.Now()
	_, err := x.Extract(context.Background(), ingest.Item{ID: "big.pdf"}, bytes.NewReader(big))
	require.Error(t, err)
	assert.True(t, ingest.IsPermanent(err), "too slow is parked, not retried forever: %v", err)
	assert.Contains(t, err.Error(), "longer than")
	assert.Less(t, time.Since(start), 20*time.Second, "the read is stopped, not left to finish")

	// A cancelled run is not a permanent failure: the item is tried again.
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(50*time.Millisecond, cancel)
	_, err = extract.PDF{}.Extract(ctx, ingest.Item{ID: "big.pdf"}, bytes.NewReader(big))
	require.Error(t, err)
	assert.False(t, ingest.IsPermanent(err), "%v", err)

	// A fresh engine replaces the stopped one.
	d, err := runBytes(t, "application/pdf", "ok.pdf", makePDF(t, "", []string{"after the kill"}))
	require.NoError(t, err)
	require.Len(t, d.Blocks, 1)
	assert.Equal(t, "after the kill", d.Blocks[0].Text)
}

func TestDOCX(t *testing.T) {
	body := strings.Join([]string{
		p("Heading1", "Getting ", "started"),
		p("", "Plain ", "text."),
		p("", ""), // empty: skipped, not counted
		li(0, "alpha"),
		li(1, "beta"),
		p("MyHeading", "Custom heading"), // basedOn Heading2
		`<w:tbl><w:tr><w:tc>` + p("", "Key") + `</w:tc><w:tc>` + p("", "Val") + `</w:tc></w:tr>` +
			`<w:tr><w:tc>` + p("", "a|b") + `</w:tc><w:tc>` + p("", "1") + p("", "2") + `</w:tc></w:tr></w:tbl>`,
		p("Berschrift3", "Dritte Ebene"), // outline level 2 → h3
		// Deleted text, field codes and mc:Fallback copies are not read;
		// tabs and breaks are.
		`<w:p><w:r><w:t>keep</w:t></w:r><w:del><w:r><w:delText>gone</w:delText></w:r></w:del>` +
			`<w:r><w:instrText> HYPERLINK "x" </w:instrText></w:r><w:r><w:tab/><w:t>after</w:t><w:br/><w:t>tab</w:t></w:r></w:p>`,
		`<w:p><w:r><mc:AlternateContent><mc:Choice><w:t>box</w:t></mc:Choice><mc:Fallback><w:t>box</w:t></mc:Fallback></mc:AlternateContent></w:r></w:p>`,
		p("Loop1", "cyclic styles are body text"),
		`<w:p><w:pPr><w:outlineLvl w:val="0"/></w:pPr><w:r><w:t>Direct outline</w:t></w:r></w:p>`,
	}, "")
	d, err := runBytes(t, extract.TypeDOCX, "docs/manual.docx", makeDOCX(t, "", body))
	require.NoError(t, err)
	assert.Equal(t, "Getting started", d.Fields["title"], "no core title: the first heading")
	assert.Equal(t, []blk{
		{"heading", "# Getting started", "Getting started", "paragraph=1"},
		{"paragraph", "Plain text.", "Getting started", "paragraph=2"},
		{"list", "- alpha\n  - beta", "Getting started", "paragraph=3-4"},
		{"heading", "## Custom heading", "Getting started/Custom heading", "paragraph=5"},
		{"table", "| Key | Val |\n| a\\|b | 1 2 |", "Getting started/Custom heading", "paragraph=6"},
		{"heading", "### Dritte Ebene", "Getting started/Custom heading/Dritte Ebene", "paragraph=7"},
		{"paragraph", "keep\tafter\ntab", "Getting started/Custom heading/Dritte Ebene", "paragraph=8"},
		{"paragraph", "box", "Getting started/Custom heading/Dritte Ebene", "paragraph=9"},
		{"paragraph", "cyclic styles are body text", "Getting started/Custom heading/Dritte Ebene", "paragraph=10"},
		{"heading", "# Direct outline", "Direct outline", "paragraph=11"},
	}, blocks(d))

	d, err = runBytes(t, extract.TypeDOCX, "docs/manual.docx", makeDOCX(t, "Core Title", p("", "x")))
	require.NoError(t, err)
	assert.Equal(t, "Core Title", d.Fields["title"])

	d, err = runBytes(t, extract.TypeDOCX, "docs/plain.docx", makeDOCX(t, "", p("", "x")))
	require.NoError(t, err)
	assert.Equal(t, "plain", d.Fields["title"])
}

func TestPPTX(t *testing.T) {
	slides := []string{
		slideXML(shape("ctrTitle", "Quarterly  review"), shape("subTitle", "Q3 2026"), shape("sldNum", "1")),
		slideXML(shape("title", "Numbers"), shape("body", "Revenue up", "Costs down"),
			`<p:graphicFrame><a:graphic><a:graphicData><a:tbl><a:tr><a:tc><a:txBody><a:p><a:r><a:t>Q</a:t></a:r></a:p></a:txBody></a:tc><a:tc><a:txBody><a:p><a:r><a:t>Sum</a:t></a:r></a:p></a:txBody></a:tc></a:tr></a:tbl></a:graphicData></a:graphic></p:graphicFrame>`,
			shape("ftr", "Confidential"), shape("dt", "1/1/2026")),
		slideXML(), // empty: skipped, but numbering keeps its place
		slideXML(shape("", "A text box with no title")),
	}
	d, err := runBytes(t, extract.TypePPTX, "decks/q3.pptx", makePPTX(t, "", slides, map[int]string{1: "Say the numbers slowly."}))
	require.NoError(t, err)
	assert.Equal(t, "Quarterly review", d.Fields["title"])
	assert.Equal(t, []blk{
		{"heading", "## Quarterly review", "Quarterly review", "slide=1"},
		{"paragraph", "Q3 2026", "Quarterly review", "slide=1"},
		{"heading", "## Numbers", "Numbers", "slide=2"},
		{"paragraph", "Revenue up\nCosts down", "Numbers", "slide=2"},
		{"table", "| Q | Sum |", "Numbers", "slide=2"},
		{"paragraph", "Speaker notes:\nSay the numbers slowly.", "Numbers", "slide=2"},
		{"heading", "## Slide 4", "Slide 4", "slide=4"},
		{"paragraph", "A text box with no title", "Slide 4", "slide=4"},
	}, blocks(d))

	d, err = runBytes(t, extract.TypePPTX, "decks/q3.pptx", makePPTX(t, "Deck", slides[:1], nil))
	require.NoError(t, err)
	assert.Equal(t, "Deck", d.Fields["title"])
}

func TestOOXMLFailures(t *testing.T) {
	bomb := func() []byte {
		var b bytes.Buffer
		z := zip.NewWriter(&b)
		w, _ := z.Create("word/document.xml")
		zeros := make([]byte, 1<<20)
		for range 80 { // 80 MiB of zeros, a few hundred KB zipped
			_, _ = w.Write(zeros)
		}
		_ = z.Close()
		return b.Bytes()
	}()
	cases := map[string]struct {
		ct   string
		data []byte
	}{
		"not a zip":   {extract.TypeDOCX, []byte("plain text")},
		"no document": {extract.TypeDOCX, makeZip(t, [2]string{"other.xml", "<x/>"})},
		"bad xml":     {extract.TypeDOCX, makeDOCX(t, "", "<w:p><w:r><w:t>unclosed")},
		"bomb":        {extract.TypeDOCX, bomb},
		"no slides":   {extract.TypePPTX, makeZip(t, [2]string{"x.xml", "<x/>"})},
		"bad slide":   {extract.TypePPTX, makePPTX(t, "", []string{"<p:sld"}, nil)},
		"mismatched":  {extract.TypeDOCX, makeDOCX(t, "", `</w:body></w:document>`)},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := runBytes(t, c.ct, "x", c.data)
			require.Error(t, err)
			assert.True(t, ingest.IsPermanent(err), "%v", err)
		})
	}
}

func TestOOXMLNoEntityExpansion(t *testing.T) {
	// A DTD with entities is not expanded: the text stays small.
	doc := `<?xml version="1.0"?><!DOCTYPE w:document [<!ENTITY a "aaaaaaaaaa"><!ENTITY b "&a;&a;&a;&a;&a;&a;&a;&a;&a;&a;">]>` +
		`<w:document ` + nsW + `><w:body>` + p("", "x&b;y") + `</w:body></w:document>`
	data := makeZip(t, [2]string{"word/document.xml", doc})
	d, err := runBytes(t, extract.TypeDOCX, "x.docx", data)
	if err != nil {
		assert.True(t, ingest.IsPermanent(err), "%v", err)
		return
	}
	for _, b := range d.Blocks {
		assert.Less(t, len(b.Text), 100)
	}
}

func TestPDFRunningLines(t *testing.T) {
	var pages [][]string
	for i := 1; i <= 4; i++ {
		pages = append(pages, []string{
			"ACME Handbook 2026",
			fmt.Sprintf("Body of page %d.", i), // recurs too, but is no edge
			"Step 2 of the body.",
			fmt.Sprintf("Confidential - Page %d of 4", i),
		})
	}
	pages[1] = append([]string{"ACME Handbook 2026"}, "Only body.", "", "More body here.", "And more.", "Even more.", "Last.", "Confidential - Page 2 of 4")
	d, err := runBytes(t, "application/pdf", "h.pdf", makePDF(t, "", pages...))
	require.NoError(t, err)
	var all strings.Builder
	for _, b := range d.Blocks {
		all.WriteString(b.Text + "\n")
	}
	assert.NotContains(t, all.String(), "ACME Handbook")
	assert.NotContains(t, all.String(), "Confidential")
	assert.Contains(t, all.String(), "Body of page 3.")
	assert.Contains(t, all.String(), "Only body.")
	assert.Contains(t, all.String(), "Step 2 of the body.")

	// Two pages are too few to tell chrome from content.
	d, err = runBytes(t, "application/pdf", "h.pdf", makePDF(t, "", pages[0], pages[2]))
	require.NoError(t, err)
	assert.Contains(t, d.Blocks[0].Text, "ACME Handbook")
}
