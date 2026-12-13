package extract

import (
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"path"
	"sort"
	"strconv"
	"strings"

	"github.com/vibed-project/mindD/internal/ingest"
)

// PPTX extracts a PowerPoint deck slide by slide, in presentation order. Each
// slide starts a section named by its title placeholder ("Slide N" when it
// has none); its other text boxes, its tables and its speaker notes follow
// as blocks. Footers, dates and slide numbers are not read. Locators read
// "slide=N". Core properties name the deck, otherwise the first slide's
// title, otherwise the file name.
type PPTX struct{}

const nsRelationships = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"

// Extract implements ingest.Extractor.
func (PPTX) Extract(_ context.Context, it ingest.Item, r io.Reader) (ingest.Document, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return ingest.Document{}, err
	}
	pkg, err := openOOXML(data)
	if err != nil {
		return ingest.Document{}, err
	}
	slides, err := slideOrder(pkg)
	if err != nil {
		return ingest.Document{}, err
	}
	doc := ingest.Document{Fields: map[string]string{}}
	firstTitle := ""
	for i, name := range slides {
		n := i + 1
		b, err := pkg.part(name)
		if err != nil {
			return ingest.Document{}, err
		}
		if b == nil {
			continue // listed but missing; nothing to read
		}
		s, err := readSlide(name, b)
		if err != nil {
			return ingest.Document{}, err
		}
		notes, err := slideNotes(pkg, name)
		if err != nil {
			return ingest.Document{}, err
		}
		title := s.title
		if title == "" {
			title = fmt.Sprintf("Slide %d", n)
		} else if firstTitle == "" {
			firstTitle = title
		}
		loc := fmt.Sprintf("slide=%d", n)
		hp := []string{title}
		if len(s.blocks) == 0 && notes == "" && s.title == "" {
			continue // an empty slide adds nothing searchable
		}
		doc.Blocks = append(doc.Blocks, ingest.Block{Kind: KindHeading, Text: "## " + title, Heading: hp, Locator: loc})
		for _, bl := range s.blocks {
			doc.Blocks = append(doc.Blocks, ingest.Block{Kind: bl.kind, Text: bl.text, Heading: hp, Locator: loc})
		}
		if notes != "" {
			doc.Blocks = append(doc.Blocks, ingest.Block{Kind: KindParagraph, Text: "Speaker notes:\n" + notes, Heading: hp, Locator: loc})
		}
	}
	switch {
	case pkg.coreTitle() != "":
		doc.Fields["title"] = pkg.coreTitle()
	case firstTitle != "":
		doc.Fields["title"] = firstTitle
	default:
		doc.Fields["title"] = baseTitle(it.ID)
	}
	return doc, nil
}

// slideOrder lists the slide parts in the order the presentation shows them.
func slideOrder(pkg *ooxml) ([]string, error) {
	pres := "ppt/presentation.xml"
	if rels, err := pkg.rels(""); err != nil {
		return nil, err
	} else if t := relTarget(rels, relOfficeDocument); t != "" {
		pres = t
	}
	b, err := pkg.part(pres)
	if err != nil {
		return nil, err
	}
	if b == nil {
		return nil, ingest.Permanent(fmt.Errorf("no presentation part (%s)", pres))
	}
	rels, err := pkg.rels(pres)
	if err != nil {
		return nil, err
	}
	var out []string
	err = xmlTokens(pres, b, func(t xml.Token) error {
		if se, ok := t.(xml.StartElement); ok && se.Name.Local == "sldId" {
			for _, a := range se.Attr {
				if a.Name.Local == "id" && a.Name.Space == nsRelationships {
					if r, ok := rels[a.Value]; ok {
						out = append(out, r.target)
					}
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(out) > 0 {
		return out, nil
	}
	// No slide list: fall back to the slide parts, by number.
	for name := range pkg.files {
		if dir, base := path.Split(name); dir == "ppt/slides/" && strings.HasPrefix(base, "slide") && strings.HasSuffix(base, ".xml") {
			out = append(out, name)
		}
	}
	num := func(s string) int {
		n, _ := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(path.Base(s), "slide"), ".xml"))
		return n
	}
	sort.Slice(out, func(i, j int) bool {
		if a, b := num(out[i]), num(out[j]); a != b {
			return a < b
		}
		return out[i] < out[j]
	})
	return out, nil
}

type slideBlock struct{ kind, text string }

type slide struct {
	title  string
	blocks []slideBlock
}

// placeholders whose text is not content.
var chrome = map[string]bool{"sldNum": true, "dt": true, "ftr": true, "hdr": true, "sldImg": true}

// readSlide reads the shapes of a slide or notes part in document order.
func readSlide(name string, b []byte) (slide, error) {
	var s slide
	var (
		inShape bool
		ph      string
		paras   []string
		para    strings.Builder
		inPara  bool
		inText  bool

		tblDepth int
		rows     [][]string
		row      []string
		cell     []string
	)
	err := xmlTokens(name, b, func(t xml.Token) error {
		switch t := t.(type) {
		case xml.StartElement:
			switch t.Name.Local {
			case "sp":
				inShape, ph, paras = true, "", nil
			case "ph":
				if inShape {
					ph = attrVal(t, "type")
					if ph == "" {
						ph = "body" // a placeholder without a type is a body
					}
				}
			case "p":
				inPara = true
				para.Reset()
			case "t":
				inText = true
			case "br":
				if inPara {
					para.WriteString("\n")
				}
			case "tbl":
				tblDepth++
				if tblDepth == 1 {
					rows = nil
				}
			case "tr":
				row = nil
			case "tc":
				cell = nil
			}
		case xml.EndElement:
			switch t.Name.Local {
			case "t":
				inText = false
			case "p":
				inPara = false
				text := strings.TrimSpace(para.String())
				switch {
				case text == "":
				case tblDepth > 0:
					cell = append(cell, strings.Join(strings.Fields(text), " "))
				default:
					paras = append(paras, text)
				}
			case "tc":
				row = append(row, strings.ReplaceAll(strings.Join(cell, " "), "|", `\|`))
			case "tr":
				if tblDepth == 1 && len(row) > 0 {
					rows = append(rows, row)
				}
			case "tbl":
				tblDepth--
				if tblDepth == 0 && len(rows) > 0 {
					lines := make([]string, len(rows))
					for i, r := range rows {
						lines[i] = "| " + strings.Join(r, " | ") + " |"
					}
					s.blocks = append(s.blocks, slideBlock{KindTable, strings.Join(lines, "\n")})
				}
			case "sp":
				inShape = false
				text := strings.Join(paras, "\n")
				switch {
				case text == "" || chrome[ph]:
				case (ph == "title" || ph == "ctrTitle") && s.title == "":
					s.title = strings.Join(strings.Fields(text), " ")
				default:
					s.blocks = append(s.blocks, slideBlock{KindParagraph, text})
				}
			}
		case xml.CharData:
			if inText && inPara {
				para.Write(t)
			}
		}
		return nil
	})
	return s, err
}

// slideNotes returns the speaker notes of a slide, if it has any.
func slideNotes(pkg *ooxml, slidePart string) (string, error) {
	rels, err := pkg.rels(slidePart)
	if err != nil {
		return "", err
	}
	name := relTarget(rels, "/notesSlide")
	if name == "" {
		return "", nil
	}
	b, err := pkg.part(name)
	if err != nil || b == nil {
		return "", err
	}
	s, err := readSlide(name, b)
	if err != nil {
		return "", err
	}
	var texts []string
	for _, bl := range s.blocks {
		texts = append(texts, bl.text)
	}
	return strings.Join(texts, "\n"), nil
}
