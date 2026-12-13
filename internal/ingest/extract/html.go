package extract

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strings"

	"golang.org/x/net/html"
	"golang.org/x/net/html/atom"
	"golang.org/x/net/html/charset"

	"github.com/vibed-project/mindD/internal/ingest"
)

// HTML extracts the readable text of a web page.
//
// Boilerplate is removed by structure, not by scoring: the page's <main>, or
// its only <article>, is read when there is one, and navigation, headers,
// footers, asides, forms, scripts and anything hidden are skipped. Headings
// become heading blocks (written as Markdown headings, so a passage shows
// where it starts), lists, tables, code and quotes keep their shape, and the
// rest is paragraphs. Blocks are numbered in order: locators read "block=N".
// The <title> names the document, otherwise the first h1, otherwise the file
// name. The charset comes from the content type, a <meta> tag or the bytes.
type HTML struct{}

// Extract implements ingest.Extractor.
func (HTML) Extract(_ context.Context, it ingest.Item, r io.Reader) (ingest.Document, error) {
	raw, err := io.ReadAll(r)
	if err != nil {
		return ingest.Document{}, err
	}
	utf8r, err := charset.NewReader(bytes.NewReader(raw), it.ContentType)
	if err != nil {
		return ingest.Document{}, ingest.Permanent(fmt.Errorf("decode html: %w", err))
	}
	root, err := html.Parse(utf8r)
	if err != nil {
		return ingest.Document{}, ingest.Permanent(fmt.Errorf("parse html: %w", err))
	}

	w := &htmlWalker{}
	content := pickContent(root)
	w.walk(content)
	w.flush()

	doc := ingest.Document{Blocks: w.blocks, Fields: map[string]string{}}
	switch title := collapse(textOf(find(root, atom.Title), false)); {
	case title != "":
		doc.Fields["title"] = title
	case w.h1 != "":
		doc.Fields["title"] = w.h1
	default:
		doc.Fields["title"] = baseTitle(it.ID)
	}
	return doc, nil
}

// skipped are elements whose content is never text to index.
var skipped = map[atom.Atom]bool{
	atom.Head: true, atom.Script: true, atom.Style: true, atom.Noscript: true, atom.Template: true,
	atom.Svg: true, atom.Math: true, atom.Iframe: true, atom.Object: true, atom.Canvas: true,
	atom.Nav: true, atom.Header: true, atom.Footer: true, atom.Aside: true,
	atom.Form: true, atom.Button: true, atom.Select: true, atom.Textarea: true, atom.Input: true,
	atom.Dialog: true,
}

func attr(n *html.Node, key string) (string, bool) {
	for _, a := range n.Attr {
		if a.Key == key {
			return a.Val, true
		}
	}
	return "", false
}

func skip(n *html.Node) bool {
	if n.Type != html.ElementNode {
		return n.Type == html.CommentNode
	}
	if skipped[n.DataAtom] {
		return true
	}
	if _, hidden := attr(n, "hidden"); hidden {
		return true
	}
	if v, _ := attr(n, "aria-hidden"); v == "true" {
		return true
	}
	switch v, _ := attr(n, "role"); v {
	case "navigation", "banner", "contentinfo", "complementary", "search":
		return true
	}
	return false
}

// find returns the first element of the given kind, in document order.
func find(n *html.Node, a atom.Atom) *html.Node {
	if n.Type == html.ElementNode && n.DataAtom == a {
		return n
	}
	for c := n.FirstChild; c != nil; c = c.NextSibling {
		if f := find(c, a); f != nil {
			return f
		}
	}
	return nil
}

func findAll(n *html.Node, a atom.Atom, out []*html.Node) []*html.Node {
	if n.Type == html.ElementNode && n.DataAtom == a {
		out = append(out, n)
	}
	for c := n.FirstChild; c != nil; c = c.NextSibling {
		out = findAll(c, a, out)
	}
	return out
}

// pickContent is the part of the page worth reading: <main>, else the only
// <article>, else <body>.
func pickContent(root *html.Node) *html.Node {
	if m := find(root, atom.Main); m != nil {
		return m
	}
	if arts := findAll(root, atom.Article, nil); len(arts) == 1 {
		return arts[0]
	}
	if b := find(root, atom.Body); b != nil {
		return b
	}
	return root
}

// textOf is the text under n. Whitespace is kept as it is when pre is true;
// otherwise each run becomes one space and <br> a line end.
func textOf(n *html.Node, pre bool) string {
	if n == nil {
		return ""
	}
	var b strings.Builder
	var rec func(*html.Node)
	rec = func(n *html.Node) {
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			switch {
			case c.Type == html.TextNode && pre:
				b.WriteString(c.Data)
			case c.Type == html.TextNode:
				b.WriteString(flat(c.Data))
			case skip(c):
			case c.DataAtom == atom.Br:
				b.WriteString("\n")
			default:
				rec(c)
				// Separate the text of adjacent cells and block children.
				if !pre && blockish[c.DataAtom] {
					b.WriteString(" ")
				}
			}
		}
	}
	rec(n)
	return b.String()
}

// blockish elements end a run of inline text.
var blockish = map[atom.Atom]bool{
	atom.P: true, atom.Div: true, atom.Section: true, atom.Article: true, atom.Main: true,
	atom.Li: true, atom.Td: true, atom.Th: true, atom.Tr: true, atom.Dt: true, atom.Dd: true,
	atom.Figure: true, atom.Figcaption: true, atom.Details: true, atom.Summary: true,
	atom.Address: true, atom.Dl: true, atom.Hr: true,
}

// flat makes source line breaks plain spaces: in HTML only <br> breaks a line.
func flat(s string) string {
	return strings.Map(func(r rune) rune {
		if r == '\n' || r == '\r' || r == '\f' {
			return ' '
		}
		return r
	}, s)
}

// collapse turns every run of spaces into one space and trims each line.
func collapse(s string) string {
	lines := strings.Split(s, "\n")
	out := lines[:0]
	for _, l := range lines {
		if l = strings.Join(strings.Fields(l), " "); l != "" {
			out = append(out, l)
		}
	}
	return strings.Join(out, "\n")
}

type htmlWalker struct {
	blocks []ingest.Block
	inline strings.Builder
	stack  []heading
	h1     string
}

func (w *htmlWalker) path() []string {
	p := make([]string, len(w.stack))
	for i, h := range w.stack {
		p[i] = h.title
	}
	return p
}

func (w *htmlWalker) emit(kind, text string) {
	if strings.TrimSpace(text) == "" {
		return
	}
	n := len(w.blocks) + 1
	w.blocks = append(w.blocks, ingest.Block{Kind: kind, Text: text, Heading: w.path(), Locator: fmt.Sprintf("block=%d", n)})
}

// flush ends the current run of inline text as a paragraph.
func (w *htmlWalker) flush() {
	t := collapse(w.inline.String())
	w.inline.Reset()
	w.emit(KindParagraph, t)
}

func (w *htmlWalker) walk(n *html.Node) {
	for c := n.FirstChild; c != nil; c = c.NextSibling {
		switch {
		case c.Type == html.TextNode:
			w.inline.WriteString(flat(c.Data))
			continue
		case c.Type != html.ElementNode || skip(c):
			continue
		}
		switch c.DataAtom {
		case atom.H1, atom.H2, atom.H3, atom.H4, atom.H5, atom.H6:
			w.flush()
			level := int(c.Data[1] - '0')
			title := collapse(strings.ReplaceAll(textOf(c, false), "\n", " "))
			if title == "" {
				continue
			}
			for len(w.stack) > 0 && w.stack[len(w.stack)-1].level >= level {
				w.stack = w.stack[:len(w.stack)-1]
			}
			w.stack = append(w.stack, heading{level, title})
			if level == 1 && w.h1 == "" {
				w.h1 = title
			}
			w.emit(KindHeading, strings.Repeat("#", level)+" "+title)
		case atom.P:
			w.flush()
			w.emit(KindParagraph, collapse(textOf(c, false)))
		case atom.Pre:
			w.flush()
			w.emit(KindCode, strings.Trim(textOf(c, true), "\n"))
		case atom.Ul, atom.Ol:
			w.flush()
			w.emit(KindList, listText(c))
		case atom.Table:
			w.flush()
			w.emit(KindTable, tableText(c))
		case atom.Blockquote:
			w.flush()
			if t := collapse(textOf(c, false)); t != "" {
				w.emit(KindQuote, "> "+strings.ReplaceAll(t, "\n", "\n> "))
			}
		case atom.Br:
			w.inline.WriteString("\n")
		case atom.Hr:
			w.flush()
		default:
			if blockish[c.DataAtom] || c.DataAtom == atom.Body || c.DataAtom == atom.Html {
				w.flush()
				w.walk(c)
				w.flush()
			} else {
				w.walk(c) // inline: <a>, <span>, <em>, <code>, ...
			}
		}
	}
}

func listText(list *html.Node) string {
	var lines []string
	i := 0
	for li := list.FirstChild; li != nil; li = li.NextSibling {
		if li.Type != html.ElementNode || li.DataAtom != atom.Li || skip(li) {
			continue
		}
		i++
		t := strings.ReplaceAll(collapse(textOf(li, false)), "\n", " ")
		if t == "" {
			continue
		}
		mark := "-"
		if list.DataAtom == atom.Ol {
			mark = fmt.Sprintf("%d.", i)
		}
		lines = append(lines, mark+" "+t)
	}
	return strings.Join(lines, "\n")
}

func tableText(t *html.Node) string {
	var lines []string
	for _, tr := range findAll(t, atom.Tr, nil) {
		var cells []string
		for c := tr.FirstChild; c != nil; c = c.NextSibling {
			if c.Type == html.ElementNode && (c.DataAtom == atom.Td || c.DataAtom == atom.Th) {
				cell := strings.ReplaceAll(collapse(textOf(c, false)), "\n", " ")
				cells = append(cells, strings.ReplaceAll(cell, "|", `\|`))
			}
		}
		if len(cells) > 0 {
			lines = append(lines, "| "+strings.Join(cells, " | ")+" |")
		}
	}
	return strings.Join(lines, "\n")
}
