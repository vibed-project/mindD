// Package extract holds the ingest extractors for document formats: plain
// text, Markdown, HTML, PDF, DOCX and PPTX. Each one turns an item's bytes into
// blocks that keep their place in the source (a line, block, page, paragraph
// or slide locator) and the headings above them where the format has any.
//
// Extraction is deterministic: the same bytes always give the same document.
package extract

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"path"
	"strings"
	"unicode/utf8"

	"github.com/vibed-project/mindD/internal/ingest"
)

// Block kinds.
const (
	KindHeading   = "heading"
	KindParagraph = "paragraph"
	KindList      = "list"
	KindCode      = "code"
	KindTable     = "table"
	KindQuote     = "quote"
	KindHTML      = "html"
)

// ByType picks an extractor by the item's content type. An item of a type it
// has no extractor for fails for good (ingest.Permanent): retrying cannot help.
type ByType map[string]ingest.Extractor

// Content types of the formats this package reads.
const (
	TypePlain    = "text/plain"
	TypeMarkdown = "text/markdown"
	TypeHTML     = "text/html"
	TypePDF      = "application/pdf"
	TypeDOCX     = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
	TypePPTX     = "application/vnd.openxmlformats-officedocument.presentationml.presentation"
)

// Text returns the extractors this package provides, by content type.
func Text() ByType {
	return Documents(PDF{})
}

// Documents is Text with the PDF extractor given.
func Documents(pdf PDF) ByType {
	return ByType{
		TypePlain: PlainText{}, TypeMarkdown: Markdown{}, TypeHTML: HTML{},
		TypePDF: pdf, TypeDOCX: DOCX{}, TypePPTX: PPTX{},
	}
}

// Extract implements ingest.Extractor.
func (b ByType) Extract(ctx context.Context, it ingest.Item, r io.Reader) (ingest.Document, error) {
	ct, _, _ := strings.Cut(it.ContentType, ";")
	if x, ok := b[strings.TrimSpace(strings.ToLower(ct))]; ok {
		return x.Extract(ctx, it, r)
	}
	return ingest.Document{}, ingest.Permanent(fmt.Errorf("no extractor for content type %q", it.ContentType))
}

// sniffLen is how much of a file is checked for NUL bytes.
const sniffLen = 8 << 10

// normalize turns raw bytes into text: it drops a UTF-8 byte order mark,
// replaces invalid UTF-8, and turns CRLF and lone CR line ends into LF. A file
// with a NUL byte near its start is binary and fails for good.
func normalize(r io.Reader) (string, error) {
	b, err := io.ReadAll(r)
	if err != nil {
		return "", err
	}
	if bytes.IndexByte(b[:min(len(b), sniffLen)], 0) >= 0 {
		return "", ingest.Permanent(fmt.Errorf("the file looks binary, not text"))
	}
	b = bytes.TrimPrefix(b, []byte("\xef\xbb\xbf"))
	s := string(b)
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "�")
	}
	if strings.Contains(s, "\r") {
		s = strings.ReplaceAll(s, "\r\n", "\n")
		s = strings.ReplaceAll(s, "\r", "\n")
	}
	return s, nil
}

// lines maps byte offsets to 1-based line numbers.
type lines []int // start offset of each line

func newLines(s string) lines {
	l := lines{0}
	for i := 0; i < len(s); i++ {
		if s[i] == '\n' {
			l = append(l, i+1)
		}
	}
	return l
}

// at returns the line holding offset off.
func (l lines) at(off int) int {
	lo, hi := 0, len(l)-1
	for lo < hi {
		mid := (lo + hi + 1) / 2
		if l[mid] <= off {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	return lo + 1
}

// Locator formats a line range the way the shaper merges it.
func Locator(first, last int) string {
	if first == last {
		return fmt.Sprintf("lines=%d", first)
	}
	return fmt.Sprintf("lines=%d-%d", first, last)
}

// baseTitle is a document's title when it names none: its file name without
// the extension.
func baseTitle(id string) string {
	b := path.Base(id)
	if t := strings.TrimSuffix(b, path.Ext(b)); t != "" {
		return t
	}
	return b
}

// PlainText splits text into paragraphs at blank lines.
type PlainText struct{}

// Extract implements ingest.Extractor.
func (PlainText) Extract(_ context.Context, it ingest.Item, r io.Reader) (ingest.Document, error) {
	s, err := normalize(r)
	if err != nil {
		return ingest.Document{}, err
	}
	doc := ingest.Document{Fields: map[string]string{"title": baseTitle(it.ID)}}
	var para []string
	first := 0
	flush := func(last int) {
		if len(para) > 0 {
			doc.Blocks = append(doc.Blocks, ingest.Block{
				Kind: KindParagraph, Text: strings.Join(para, "\n"), Locator: Locator(first, last),
			})
			para = para[:0]
		}
	}
	for i, line := range strings.Split(s, "\n") {
		n := i + 1
		if strings.TrimSpace(line) == "" {
			flush(n - 1)
			continue
		}
		if len(para) == 0 {
			first = n
		}
		para = append(para, strings.TrimRight(line, " \t"))
	}
	flush(strings.Count(s, "\n") + 1)
	return doc, nil
}
