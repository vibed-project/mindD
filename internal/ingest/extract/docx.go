package extract

import (
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/vibed-project/mindD/internal/ingest"
)

// DOCX extracts the body of a Word document: paragraphs, headings, lists and
// tables, in order. Headings are recognised by their style's outline level
// or its "heading N" name, through basedOn chains, so documents written in
// any UI language are read alike. Text in text boxes is kept with its
// paragraph; deleted text, field codes and fallback copies of drawings are
// not. Headers, footers, footnotes and comments are not read.
//
// Locators count the document's non-empty paragraphs and tables:
// "paragraph=N", or a range for a list. Core properties name the document,
// otherwise the first Title paragraph or heading, otherwise the file name.
type DOCX struct{}

const relOfficeDocument = "/officeDocument"

// Extract implements ingest.Extractor.
func (DOCX) Extract(_ context.Context, it ingest.Item, r io.Reader) (ingest.Document, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return ingest.Document{}, err
	}
	pkg, err := openOOXML(data)
	if err != nil {
		return ingest.Document{}, err
	}
	main := "word/document.xml"
	if rels, err := pkg.rels(""); err != nil {
		return ingest.Document{}, err
	} else if t := relTarget(rels, relOfficeDocument); t != "" {
		main = t
	}
	body, err := pkg.part(main)
	if err != nil {
		return ingest.Document{}, err
	}
	if body == nil {
		return ingest.Document{}, ingest.Permanent(fmt.Errorf("no document part (%s)", main))
	}
	levels, err := styleLevels(pkg, main)
	if err != nil {
		return ingest.Document{}, err
	}

	w := docxWalker{levels: levels}
	if err := xmlTokens(main, body, w.token); err != nil {
		return ingest.Document{}, err
	}
	w.flushList()

	doc := ingest.Document{Blocks: w.blocks, Fields: map[string]string{}}
	switch {
	case pkg.coreTitle() != "":
		doc.Fields["title"] = pkg.coreTitle()
	case w.title != "":
		doc.Fields["title"] = w.title
	default:
		doc.Fields["title"] = baseTitle(it.ID)
	}
	return doc, nil
}

func relTarget(rels map[string]rel, typeSuffix string) string {
	best := ""
	for _, r := range rels {
		// Pick deterministically if a package lists two.
		if strings.HasSuffix(r.typ, typeSuffix) && (best == "" || r.target < best) {
			best = r.target
		}
	}
	return best
}

// styleLevel says what a paragraph style makes of a paragraph.
type styleLevel struct {
	level int  // heading level, 1-9; 0 for body text
	title bool // the "Title" style
}

// styleLevels maps paragraph style ids to heading levels.
func styleLevels(pkg *ooxml, main string) (map[string]styleLevel, error) {
	name := "word/styles.xml"
	rels, err := pkg.rels(main)
	if err != nil {
		return nil, err
	}
	if t := relTarget(rels, "/styles"); t != "" {
		name = t
	}
	b, err := pkg.part(name)
	if err != nil || b == nil {
		return map[string]styleLevel{}, err
	}
	var doc struct {
		Styles []struct {
			ID      string  `xml:"styleId,attr"`
			Type    string  `xml:"type,attr"`
			Name    valAttr `xml:"name"`
			BasedOn valAttr `xml:"basedOn"`
			PPr     struct {
				Outline *valAttr `xml:"outlineLvl"`
			} `xml:"pPr"`
		} `xml:"style"`
	}
	if err := xml.Unmarshal(b, &doc); err != nil {
		return nil, ingest.Permanent(fmt.Errorf("%s: %w", name, err))
	}
	type raw struct {
		name, basedOn string
		outline       int // -1 when not set
	}
	byID := map[string]raw{}
	for _, s := range doc.Styles {
		if s.Type != "" && s.Type != "paragraph" {
			continue
		}
		r := raw{name: strings.ToLower(strings.TrimSpace(s.Name.Val)), basedOn: s.BasedOn.Val, outline: -1}
		if s.PPr.Outline != nil {
			if n, err := strconv.Atoi(s.PPr.Outline.Val); err == nil {
				r.outline = n
			}
		}
		byID[s.ID] = r
	}
	out := map[string]styleLevel{}
	for id := range byID {
		cur := id
		for range 10 { // basedOn chains are short; a cycle stops here
			r, ok := byID[cur]
			if !ok {
				break
			}
			if r.name == "title" {
				out[id] = styleLevel{level: 1, title: true}
				break
			}
			if n, ok := strings.CutPrefix(r.name, "heading "); ok {
				if lvl, err := strconv.Atoi(n); err == nil && lvl >= 1 && lvl <= 9 {
					out[id] = styleLevel{level: lvl}
					break
				}
			}
			if r.outline >= 0 && r.outline <= 8 {
				out[id] = styleLevel{level: r.outline + 1}
				break
			}
			cur = r.basedOn
		}
	}
	return out, nil
}

type valAttr struct {
	Val string `xml:"val,attr"`
}

type docxWalker struct {
	levels map[string]styleLevel
	blocks []ingest.Block
	stack  []heading
	title  string
	n      int // non-empty top-level paragraphs and tables so far

	skip   int // depth inside an element whose text is not read
	inText bool

	pDepth  int // paragraphs nest when a text box sits inside one
	para    strings.Builder
	style   string
	outline int // the paragraph's own outline level, -1 when none
	isList  bool
	ilvl    int

	tblDepth int
	rows     [][]string
	row      []string
	cell     []string

	list             []string
	listFrom, listTo int
}

func (w *docxWalker) path() []string {
	p := make([]string, len(w.stack))
	for i, h := range w.stack {
		p[i] = h.title
	}
	return p
}

func (w *docxWalker) token(t xml.Token) error {
	switch t := t.(type) {
	case xml.StartElement:
		if w.skip > 0 {
			w.skip++
			return nil
		}
		switch t.Name.Local {
		case "Fallback", "delText", "instrText", "del":
			// mc:Fallback repeats mc:Choice; deleted text and field codes
			// are not what the reader sees.
			w.skip = 1
		case "p":
			w.pDepth++
			if w.pDepth == 1 {
				w.para.Reset()
				w.style, w.outline, w.isList, w.ilvl = "", -1, false, 0
			} else {
				w.para.WriteString(" ")
			}
		case "pStyle":
			if w.pDepth == 1 {
				w.style = attrVal(t, "val")
			}
		case "outlineLvl":
			if w.pDepth == 1 {
				if n, err := strconv.Atoi(attrVal(t, "val")); err == nil {
					w.outline = n
				}
			}
		case "numPr":
			if w.pDepth == 1 {
				w.isList = true
			}
		case "ilvl":
			if n, err := strconv.Atoi(attrVal(t, "val")); err == nil && n >= 0 && n < 10 {
				w.ilvl = n
			}
		case "t":
			w.inText = true
		case "tab":
			if w.pDepth > 0 {
				w.para.WriteString("\t")
			}
		case "br", "cr":
			if w.pDepth > 0 {
				w.para.WriteString("\n")
			}
		case "noBreakHyphen":
			w.para.WriteString("-")
		case "tbl":
			w.tblDepth++
			if w.tblDepth == 1 {
				w.flushList()
				w.rows = nil
			}
		case "tr":
			if w.tblDepth == 1 {
				w.row = nil
			}
		case "tc":
			if w.tblDepth == 1 {
				w.cell = nil
			}
		}
	case xml.EndElement:
		if w.skip > 0 {
			w.skip--
			return nil
		}
		switch t.Name.Local {
		case "t":
			w.inText = false
		case "p":
			w.pDepth--
			if w.pDepth == 0 {
				w.endParagraph()
			}
		case "tc":
			if w.tblDepth == 1 {
				w.row = append(w.row, strings.ReplaceAll(strings.Join(w.cell, " "), "|", `\|`))
			}
		case "tr":
			if w.tblDepth == 1 && len(w.row) > 0 {
				w.rows = append(w.rows, w.row)
			}
		case "tbl":
			w.tblDepth--
			if w.tblDepth == 0 {
				w.endTable()
			}
		}
	case xml.CharData:
		if w.inText && w.skip == 0 && w.pDepth > 0 {
			w.para.Write(t)
		}
	}
	return nil
}

func (w *docxWalker) endParagraph() {
	text := strings.TrimSpace(w.para.String())
	if w.tblDepth > 0 {
		if text != "" {
			w.cell = append(w.cell, strings.Join(strings.Fields(text), " "))
		}
		return
	}
	if text == "" {
		return
	}
	lvl := w.levels[w.style]
	if w.outline >= 0 && w.outline <= 8 {
		lvl.level = w.outline + 1
	}
	switch {
	case lvl.level > 0:
		w.flushList()
		w.n++
		title := strings.Join(strings.Fields(text), " ")
		for len(w.stack) > 0 && w.stack[len(w.stack)-1].level >= lvl.level {
			w.stack = w.stack[:len(w.stack)-1]
		}
		w.stack = append(w.stack, heading{lvl.level, title})
		if w.title == "" && (lvl.title || lvl.level == 1) {
			w.title = title
		}
		w.add(KindHeading, strings.Repeat("#", lvl.level)+" "+title, w.n, w.n)
	case w.isList:
		w.n++
		if len(w.list) == 0 {
			w.listFrom = w.n
		}
		w.listTo = w.n
		w.list = append(w.list, strings.Repeat("  ", w.ilvl)+"- "+strings.ReplaceAll(text, "\n", " "))
	default:
		w.flushList()
		w.n++
		w.add(KindParagraph, text, w.n, w.n)
	}
}

func (w *docxWalker) endTable() {
	if len(w.rows) == 0 {
		return
	}
	lines := make([]string, len(w.rows))
	for i, r := range w.rows {
		lines[i] = "| " + strings.Join(r, " | ") + " |"
	}
	w.n++
	w.add(KindTable, strings.Join(lines, "\n"), w.n, w.n)
}

func (w *docxWalker) flushList() {
	if len(w.list) == 0 {
		return
	}
	w.add(KindList, strings.Join(w.list, "\n"), w.listFrom, w.listTo)
	w.list = nil
}

func (w *docxWalker) add(kind, text string, from, to int) {
	loc := fmt.Sprintf("paragraph=%d", from)
	if to > from {
		loc = fmt.Sprintf("paragraph=%d-%d", from, to)
	}
	w.blocks = append(w.blocks, ingest.Block{Kind: kind, Text: text, Heading: w.path(), Locator: loc})
}
