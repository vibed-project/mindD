package extract_test

import (
	"bytes"
	"context"
	"regexp"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/vibed-project/mindD/internal/ingest"
	"github.com/vibed-project/mindD/internal/ingest/extract"
)

// The fuzz targets run as plain tests over their seeds in `go test`; run one
// for real with, for example:
//
//	go test -run '^$' -fuzz FuzzDOCX -fuzztime 60s ./internal/ingest/extract/

var locatorRE = regexp.MustCompile(`^(lines|block|page|paragraph|slide)=[1-9][0-9]*(-[1-9][0-9]*)?$`)

// checkDoc holds what every extractor promises, whatever its input: no
// panic, failures that will not get better on retry, and blocks with text
// and a well-formed locator.
func checkDoc(t *testing.T, x ingest.Extractor, ct string, data []byte) {
	t.Helper()
	d, err := x.Extract(context.Background(), ingest.Item{ID: "dir/fuzz.bin", ContentType: ct}, bytes.NewReader(data))
	if err != nil {
		if !ingest.IsPermanent(err) {
			t.Fatalf("a failure on bad input must be permanent: %v", err)
		}
		return
	}
	if d.Fields["title"] == "" {
		t.Fatal("no title")
	}
	for i, b := range d.Blocks {
		if strings.TrimSpace(b.Text) == "" {
			t.Fatalf("block %d has no text", i)
		}
		if !utf8.ValidString(b.Text) {
			t.Fatalf("block %d is not UTF-8: %q", i, b.Text)
		}
		if !locatorRE.MatchString(b.Locator) {
			t.Fatalf("block %d has locator %q", i, b.Locator)
		}
	}
}

func FuzzHTML(f *testing.F) {
	for _, s := range []string{
		"", "<p>x</p>", "<html><head><title>t</title></head><body><main><h1>a</h1><p>b</p></main></body></html>",
		"<ul><li><ul><li>nested</li></ul></li></ul>", "<table><tr><td><table><tr><td>x</td></tr></table></td></tr></table>",
		"<pre>\n\n code</pre>", "<h3></h3><h1>x</h1><h2>y</h2>", "<meta charset=shift_jis><p>\x82\xa0</p>", "<p>\x00\xff</p>",
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		checkDoc(t, extract.HTML{}, "text/html", data)
	})
}

// FuzzDOCX mutates the XML inside a valid package: mutating the zip bytes
// mostly breaks its checksums and never reaches the parser.
func FuzzDOCX(f *testing.F) {
	f.Add(p("Heading1", "a")+p("", "b")+li(0, "c"), "")
	f.Add(`<w:tbl><w:tr><w:tc><w:tbl><w:tr><w:tc>`+p("", "x")+`</w:tc></w:tr></w:tbl></w:tc></w:tr></w:tbl>`, "")
	f.Add(p("S", "x"), `<w:style w:styleId="S"><w:basedOn w:val="S"/><w:pPr><w:outlineLvl w:val="99"/></w:pPr></w:style>`)
	f.Fuzz(func(t *testing.T, body, styles string) {
		data := makeZip(t,
			[2]string{"_rels/.rels", `<Relationships ` + nsRel + `><Relationship Id="r" Type="` + relT + `officeDocument" Target="word/document.xml"/></Relationships>`},
			[2]string{"word/document.xml", `<w:document ` + nsW + ` ` + nsMC + `><w:body>` + body + `</w:body></w:document>`},
			[2]string{"word/styles.xml", `<w:styles ` + nsW + `>` + styles + `</w:styles>`},
		)
		checkDoc(t, extract.DOCX{}, extract.TypeDOCX, data)
	})
}

func FuzzPPTX(f *testing.F) {
	f.Add(`<p:sldId r:id="rIdS0"/>`, shape("title", "a")+shape("body", "b"), shape("body", "n"))
	f.Add(``, ``, ``)
	f.Add(`<p:sldId r:id="rIdS0"/><p:sldId r:id="rIdS0"/><p:sldId r:id="nope"/>`, `<a:tbl><a:tr><a:tc><a:tbl>`, `<p:sp>`)
	f.Fuzz(func(t *testing.T, ids, slide, notes string) {
		data := makeZip(t,
			[2]string{"ppt/presentation.xml", `<p:presentation ` + nsP + `><p:sldIdLst>` + ids + `</p:sldIdLst></p:presentation>`},
			[2]string{"ppt/_rels/presentation.xml.rels", `<Relationships ` + nsRel + `><Relationship Id="rIdS0" Type="` + relT + `slide" Target="slides/slide1.xml"/></Relationships>`},
			[2]string{"ppt/slides/slide1.xml", `<p:sld ` + nsP + `><p:cSld><p:spTree>` + slide + `</p:spTree></p:cSld></p:sld>`},
			[2]string{"ppt/slides/_rels/slide1.xml.rels", `<Relationships ` + nsRel + `><Relationship Id="n" Type="` + relT + `notesSlide" Target="../notesSlides/n.xml"/></Relationships>`},
			[2]string{"ppt/notesSlides/n.xml", `<p:notes ` + nsP + `><p:cSld><p:spTree>` + notes + `</p:spTree></p:cSld></p:notes>`},
		)
		checkDoc(t, extract.PPTX{}, extract.TypePPTX, data)
	})
}

func FuzzPDF(f *testing.F) {
	f.Add(makePDF(f, "T", []string{"a", "", "b"}, []string{"c"}))
	f.Add(makePDF(f, "", nil))
	f.Add([]byte("%PDF-1.7\n1 0 obj << /Type /Catalog >> endobj\ntrailer << /Root 1 0 R >>\n%%EOF"))
	x := extract.PDF{Timeout: 10 * time.Second}
	f.Fuzz(func(t *testing.T, data []byte) {
		checkDoc(t, x, extract.TypePDF, data)
	})
}

func FuzzMarkdown(f *testing.F) {
	for _, s := range []string{
		"", "# a\n\ntext", "---\ntitle: x\n---\nbody", "```\ncode\n```", "| a |\n|---|\n| b |", "> q\n- l\n1. m", "\r\n\r\n#\r\n",
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		checkDoc(t, extract.Markdown{}, "text/markdown", data)
	})
}
