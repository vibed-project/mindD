package extract

import (
	"context"
	"io"
	"strings"

	"github.com/yuin/goldmark"
	"github.com/yuin/goldmark/ast"
	"github.com/yuin/goldmark/extension"
	extast "github.com/yuin/goldmark/extension/ast"
	"github.com/yuin/goldmark/text"

	"github.com/vibed-project/mindD/internal/ingest"
)

// Markdown splits CommonMark (with GitHub tables) into its top-level blocks.
// A block's text is its Markdown source, unchanged, so code fences, tables and
// links survive into the chunks. Each block carries the path of headings above
// it; a heading block's path ends with its own title.
//
// YAML front matter is skipped; its title, if any, names the document.
// Otherwise the first level-one heading does, and failing that the file name.
type Markdown struct{}

var md = goldmark.New(goldmark.WithExtensions(extension.Table, extension.Strikethrough, extension.TaskList))

type heading struct {
	level int
	title string
}

// Extract implements ingest.Extractor.
func (Markdown) Extract(_ context.Context, it ingest.Item, r io.Reader) (ingest.Document, error) {
	s, err := normalize(r)
	if err != nil {
		return ingest.Document{}, err
	}
	s, fmTitle := frontMatter(s)
	src := []byte(s)
	root := md.Parser().Parse(text.NewReader(src))
	ln := newLines(s)

	type top struct {
		n     ast.Node
		start int
	}
	var tops []top
	for n := root.FirstChild(); n != nil; n = n.NextSibling() {
		if start := startOf(n); start >= 0 {
			// From the start of its line, so that the block's source is
			// whole (a table's first text comes after its leading "|").
			tops = append(tops, top{n, ln[ln.at(start)-1]})
		}
	}

	doc := ingest.Document{Fields: map[string]string{}}
	var stack []heading
	var h1 string
	for i, t := range tops {
		end := len(s)
		if i+1 < len(tops) {
			end = tops[i+1].start
		}
		// Everything up to the next block belongs to this one (link
		// reference definitions, blank lines); trim the blank tail.
		raw := strings.TrimRight(s[t.start:end], " \t\n")
		if strings.TrimSpace(raw) == "" {
			continue
		}
		kind := kindOf(t.n)
		if kind == "" {
			continue // thematic breaks carry no text
		}
		if h, ok := t.n.(*ast.Heading); ok {
			title := strings.TrimSpace(plain(h, src))
			for len(stack) > 0 && stack[len(stack)-1].level >= h.Level {
				stack = stack[:len(stack)-1]
			}
			stack = append(stack, heading{h.Level, title})
			if h.Level == 1 && h1 == "" {
				h1 = title
			}
		}
		path := make([]string, len(stack))
		for j, h := range stack {
			path[j] = h.title
		}
		doc.Blocks = append(doc.Blocks, ingest.Block{
			Kind: kind, Text: raw, Heading: path,
			Locator: Locator(ln.at(t.start), ln.at(t.start+len(raw)-1)),
		})
	}
	switch {
	case fmTitle != "":
		doc.Fields["title"] = fmTitle
	case h1 != "":
		doc.Fields["title"] = h1
	default:
		doc.Fields["title"] = baseTitle(it.ID)
	}
	return doc, nil
}

func kindOf(n ast.Node) string {
	switch n.(type) {
	case *ast.Heading:
		return KindHeading
	case *ast.List:
		return KindList
	case *ast.FencedCodeBlock, *ast.CodeBlock:
		return KindCode
	case *extast.Table:
		return KindTable
	case *ast.Blockquote:
		return KindQuote
	case *ast.HTMLBlock:
		return KindHTML
	case *ast.ThematicBreak:
		return ""
	default:
		return KindParagraph
	}
}

// startOf is the byte offset where a block begins: the parser records it for
// most blocks; for those made later (tables are rewritten from paragraphs) it
// is the earliest text inside.
func startOf(n ast.Node) int {
	if p := n.Pos(); p >= 0 {
		return p
	}
	best := -1
	consider := func(v int) {
		if best < 0 || v < best {
			best = v
		}
	}
	_ = ast.Walk(n, func(c ast.Node, entering bool) (ast.WalkStatus, error) {
		if !entering {
			return ast.WalkContinue, nil
		}
		if p := c.Pos(); p >= 0 {
			consider(p)
		}
		if c.Type() == ast.TypeBlock {
			if l := c.Lines(); l.Len() > 0 {
				consider(l.At(0).Start)
			}
		}
		if t, ok := c.(*ast.Text); ok {
			consider(t.Segment.Start)
		}
		return ast.WalkContinue, nil
	})
	return best
}

// plain is the text of a node's inline content without markup.
func plain(n ast.Node, src []byte) string {
	var b strings.Builder
	_ = ast.Walk(n, func(c ast.Node, entering bool) (ast.WalkStatus, error) {
		if !entering {
			return ast.WalkContinue, nil
		}
		switch t := c.(type) {
		case *ast.Text:
			b.Write(t.Segment.Value(src))
			if t.SoftLineBreak() || t.HardLineBreak() {
				b.WriteByte(' ')
			}
		case *ast.String:
			b.Write(t.Value)
		case *ast.CodeSpan:
			for cc := t.FirstChild(); cc != nil; cc = cc.NextSibling() {
				if tt, ok := cc.(*ast.Text); ok {
					b.Write(tt.Segment.Value(src))
				}
			}
			return ast.WalkSkipChildren, nil
		}
		return ast.WalkContinue, nil
	})
	return b.String()
}

// frontMatter blanks out a leading YAML front matter block, keeping its lines
// so that line numbers still match the file, and returns its title field.
func frontMatter(s string) (string, string) {
	if !strings.HasPrefix(s, "---\n") {
		return s, ""
	}
	lines := strings.SplitAfter(s, "\n")
	end := -1
	for i := 1; i < len(lines) && i < 200; i++ {
		if l := strings.TrimRight(lines[i], "\n"); l == "---" || l == "..." {
			end = i
			break
		}
	}
	if end < 0 {
		return s, ""
	}
	title := ""
	for _, l := range lines[1:end] {
		k, v, ok := strings.Cut(strings.TrimRight(l, "\n"), ":")
		if ok && strings.TrimSpace(k) == "title" && title == "" {
			title = strings.Trim(strings.TrimSpace(v), `"'`)
		}
	}
	var b strings.Builder
	for range end + 1 {
		b.WriteByte('\n')
	}
	for _, l := range lines[end+1:] {
		b.WriteString(l)
	}
	return b.String(), title
}
