// Package extracttest builds small Office and PDF documents for tests, so no
// third-party documents need to live in the repository.
package extracttest

import (
	"archive/zip"
	"bytes"
	"fmt"
	"strings"
	"testing"
)

// PDF writes a PDF whose pages carry the given lines of text, each line
// drawn below the last in Helvetica. A page with no lines has no text layer.
func PDF(t testing.TB, title string, pages ...[]string) []byte {
	t.Helper()
	var objs []string
	add := func(s string) int { objs = append(objs, s); return len(objs) }
	catalog := add("") // filled in below
	pagesObj := add("")
	font := add("<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>")
	var kids []string
	for _, lines := range pages {
		var cs strings.Builder
		if len(lines) > 0 {
			cs.WriteString("BT /F1 12 Tf 14 TL 72 720 Td\n")
			for _, l := range lines {
				esc := strings.NewReplacer(`\`, `\\`, "(", `\(`, ")", `\)`).Replace(l)
				fmt.Fprintf(&cs, "(%s) Tj T*\n", esc)
			}
			cs.WriteString("ET\n")
		}
		content := add(fmt.Sprintf("<< /Length %d >>\nstream\n%sendstream", cs.Len(), cs.String()))
		page := add(fmt.Sprintf("<< /Type /Page /Parent %d 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 %d 0 R >> >> /Contents %d 0 R >>",
			pagesObj, font, content))
		kids = append(kids, fmt.Sprintf("%d 0 R", page))
	}
	objs[catalog-1] = fmt.Sprintf("<< /Type /Catalog /Pages %d 0 R >>", pagesObj)
	objs[pagesObj-1] = fmt.Sprintf("<< /Type /Pages /Kids [%s] /Count %d >>", strings.Join(kids, " "), len(kids))
	info := 0
	if title != "" {
		info = add(fmt.Sprintf("<< /Title (%s) >>", title))
	}

	var b bytes.Buffer
	b.WriteString("%PDF-1.4\n")
	offsets := make([]int, len(objs))
	for i, o := range objs {
		offsets[i] = b.Len()
		fmt.Fprintf(&b, "%d 0 obj\n%s\nendobj\n", i+1, o)
	}
	xref := b.Len()
	fmt.Fprintf(&b, "xref\n0 %d\n0000000000 65535 f \n", len(objs)+1)
	for _, off := range offsets {
		fmt.Fprintf(&b, "%010d 00000 n \n", off)
	}
	trailer := fmt.Sprintf("/Size %d /Root %d 0 R", len(objs)+1, catalog)
	if info > 0 {
		trailer += fmt.Sprintf(" /Info %d 0 R", info)
	}
	fmt.Fprintf(&b, "trailer\n<< %s >>\nstartxref\n%d\n%%%%EOF\n", trailer, xref)
	return b.Bytes()
}

// Zip writes a zip with the given parts, in the order given.
func Zip(t testing.TB, parts ...[2]string) []byte {
	t.Helper()
	var b bytes.Buffer
	z := zip.NewWriter(&b)
	for _, p := range parts {
		w, err := z.Create(p[0])
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte(p[1])); err != nil {
			t.Fatal(err)
		}
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

// Namespace declarations and the relationship type prefix.
const (
	NSW   = `xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"`
	NSMC  = `xmlns:mc="http://schemas.openxmlformats.org/markup-compatibility/2006"`
	NSRel = `xmlns="http://schemas.openxmlformats.org/package/2006/relationships"`
	RelT  = "http://schemas.openxmlformats.org/officeDocument/2006/relationships/"

	coreXML = `<?xml version="1.0"?><cp:coreProperties xmlns:cp="http://schemas.openxmlformats.org/package/2006/metadata/core-properties" xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>%s</dc:title></cp:coreProperties>`
)

// DOCX writes a Word document with the given body XML (inside w:body).
// The styles define "Heading1" and "Heading2" by name, "Titel" (a German
// Title style, recognised by its outline level) and "Quote".
func DOCX(t testing.TB, title, body string) []byte {
	t.Helper()
	parts := [][2]string{
		{"[Content_Types].xml", `<?xml version="1.0"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"/>`},
		{"_rels/.rels", `<?xml version="1.0"?><Relationships ` + NSRel + `><Relationship Id="rId1" Type="` + RelT + `officeDocument" Target="word/document.xml"/></Relationships>`},
		{"word/_rels/document.xml.rels", `<?xml version="1.0"?><Relationships ` + NSRel + `><Relationship Id="rId1" Type="` + RelT + `styles" Target="styles.xml"/><Relationship Id="rId9" Type="` + RelT + `hyperlink" Target="https://example.com/" TargetMode="External"/></Relationships>`},
		{"word/styles.xml", `<?xml version="1.0"?><w:styles ` + NSW + `>
<w:style w:type="paragraph" w:styleId="Normal"><w:name w:val="Normal"/></w:style>
<w:style w:type="paragraph" w:styleId="Heading1"><w:name w:val="heading 1"/><w:basedOn w:val="Normal"/></w:style>
<w:style w:type="paragraph" w:styleId="Heading2"><w:name w:val="heading 2"/><w:basedOn w:val="Normal"/></w:style>
<w:style w:type="paragraph" w:styleId="Berschrift3"><w:name w:val="Überschrift 3"/><w:pPr><w:outlineLvl w:val="2"/></w:pPr></w:style>
<w:style w:type="paragraph" w:styleId="MyHeading"><w:name w:val="My Heading"/><w:basedOn w:val="Heading2"/></w:style>
<w:style w:type="paragraph" w:styleId="Quote"><w:name w:val="Quote"/></w:style>
<w:style w:type="paragraph" w:styleId="Loop1"><w:name w:val="Loop 1"/><w:basedOn w:val="Loop2"/></w:style>
<w:style w:type="paragraph" w:styleId="Loop2"><w:name w:val="Loop 2"/><w:basedOn w:val="Loop1"/></w:style>
</w:styles>`},
		{"word/document.xml", `<?xml version="1.0"?><w:document ` + NSW + ` ` + NSMC + `><w:body>` + body + `</w:body></w:document>`},
	}
	if title != "" {
		parts = append(parts, [2]string{"docProps/core.xml", fmt.Sprintf(coreXML, title)})
	}
	return Zip(t, parts...)
}

// Para is a Word paragraph with the given style ("" for none) and runs.
func Para(style string, runs ...string) string {
	var b strings.Builder
	b.WriteString("<w:p>")
	if style != "" {
		fmt.Fprintf(&b, `<w:pPr><w:pStyle w:val="%s"/></w:pPr>`, style)
	}
	for _, r := range runs {
		fmt.Fprintf(&b, `<w:r><w:t xml:space="preserve">%s</w:t></w:r>`, r)
	}
	b.WriteString("</w:p>")
	return b.String()
}

// ListItem is a list item at the given level.
func ListItem(level int, text string) string {
	return fmt.Sprintf(`<w:p><w:pPr><w:numPr><w:ilvl w:val="%d"/><w:numId w:val="1"/></w:numPr></w:pPr><w:r><w:t>%s</w:t></w:r></w:p>`, level, text)
}

// NSP declares the PresentationML, DrawingML and relationship prefixes.
const (
	NSP = `xmlns:p="http://schemas.openxmlformats.org/presentationml/2006/main" xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"`
)

// Shape is a PowerPoint text box; ph is its placeholder type, "" for a plain
// box, "body" for a body placeholder.
func Shape(ph string, paras ...string) string {
	var b strings.Builder
	b.WriteString("<p:sp><p:nvSpPr><p:cNvPr id=\"1\" name=\"x\"/><p:cNvSpPr/><p:nvPr>")
	switch ph {
	case "":
	case "body":
		b.WriteString(`<p:ph idx="1"/>`)
	default:
		fmt.Fprintf(&b, `<p:ph type="%s"/>`, ph)
	}
	b.WriteString("</p:nvPr></p:nvSpPr><p:txBody>")
	for _, para := range paras {
		fmt.Fprintf(&b, "<a:p><a:r><a:t>%s</a:t></a:r></a:p>", para)
	}
	b.WriteString("</p:txBody></p:sp>")
	return b.String()
}

// Slide is a slide part with the given shapes.
func Slide(shapes ...string) string {
	return `<?xml version="1.0"?><p:sld ` + NSP + `><p:cSld><p:spTree>` + strings.Join(shapes, "") + `</p:spTree></p:cSld></p:sld>`
}

// PPTX writes a deck. Slide parts are named in reverse to show that the
// order comes from presentation.xml, not the part names. notes maps a slide
// index (0-based) to its speaker notes.
func PPTX(t testing.TB, title string, slides []string, notes map[int]string) []byte {
	t.Helper()
	n := len(slides)
	var ids, rels strings.Builder
	parts := [][2]string{
		{"_rels/.rels", `<?xml version="1.0"?><Relationships ` + NSRel + `><Relationship Id="rId1" Type="` + RelT + `officeDocument" Target="ppt/presentation.xml"/></Relationships>`},
	}
	for i, s := range slides {
		part := fmt.Sprintf("slide%d.xml", n-i)
		fmt.Fprintf(&ids, `<p:sldId id="%d" r:id="rIdS%d"/>`, 256+i, i)
		fmt.Fprintf(&rels, `<Relationship Id="rIdS%d" Type="%sslide" Target="slides/%s"/>`, i, RelT, part)
		parts = append(parts, [2]string{"ppt/slides/" + part, s})
		if text, ok := notes[i]; ok {
			np := fmt.Sprintf("notesSlide%d.xml", i+1)
			parts = append(parts,
				[2]string{"ppt/slides/_rels/" + part + ".rels", `<?xml version="1.0"?><Relationships ` + NSRel + `><Relationship Id="rId2" Type="` + RelT + `notesSlide" Target="../notesSlides/` + np + `"/></Relationships>`},
				[2]string{"ppt/notesSlides/" + np, `<?xml version="1.0"?><p:notes ` + NSP + `><p:cSld><p:spTree>` +
					Shape("sldImg") + Shape("body", text) + Shape("sldNum", "7") + `</p:spTree></p:cSld></p:notes>`})
		}
	}
	parts = append(parts,
		[2]string{"ppt/presentation.xml", `<?xml version="1.0"?><p:presentation ` + NSP + `><p:sldIdLst>` + ids.String() + `</p:sldIdLst></p:presentation>`},
		[2]string{"ppt/_rels/presentation.xml.rels", `<?xml version="1.0"?><Relationships ` + NSRel + `>` + rels.String() + `</Relationships>`},
	)
	if title != "" {
		parts = append(parts, [2]string{"docProps/core.xml", fmt.Sprintf(coreXML, title)})
	}
	return Zip(t, parts...)
}
