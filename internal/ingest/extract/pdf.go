package extract

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/klippa-app/go-pdfium"
	pdferrors "github.com/klippa-app/go-pdfium/errors"
	"github.com/klippa-app/go-pdfium/requests"
	"github.com/klippa-app/go-pdfium/webassembly"
	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/experimental"

	"github.com/vibed-project/mindD/internal/ingest"
)

// DefaultPDFTimeout bounds the extraction of one PDF.
const DefaultPDFTimeout = 2 * time.Minute

// PDF extracts the text layer of a PDF through PDFium, the parser in Chrome,
// compiled to WebAssembly and run by wazero: no cgo, and a document that takes
// too long is stopped, not left running.
//
// Each page becomes one block per paragraph (text separated by blank lines),
// with a "page=N" locator. A page PDFium cannot read is skipped, and so are
// running headers and footers: lines at the top or bottom of the pages that
// recur, page numbers aside, on at least half of them. The document's Title metadata names it, otherwise
// the file name. A PDF with no text at all (a scan) fails for good: it needs
// OCR or a document-parsing model, which this extractor does not do.
//
// One PDFium instance serves the whole process, started on the first PDF
// (about a second, and a few hundred MB of memory) and shared by the workers
// one document at a time, because PDFium is not thread-safe.
type PDF struct {
	// Timeout bounds one document. Zero takes DefaultPDFTimeout.
	Timeout time.Duration
}

var pdfEngine struct {
	once sync.Once
	pool pdfium.Pool
	err  error

	mu   sync.Mutex    // one document at a time
	inst pdfium.Pdfium // nil after a kill; the pool makes a new one
}

func pdfPool() (pdfium.Pool, error) {
	pdfEngine.once.Do(func() {
		pdfEngine.pool, pdfEngine.err = webassembly.Init(webassembly.Config{
			MinIdle: 1, MaxIdle: 1, MaxTotal: 1,
			// The bundled module needs exception handling. Closing on a done
			// context is what lets Kill stop a call that is running.
			RuntimeConfig: wazero.NewRuntimeConfig().
				WithCoreFeatures(api.CoreFeaturesV2 | experimental.CoreFeaturesExceptionHandling).
				WithCloseOnContextDone(true),
		})
	})
	return pdfEngine.pool, pdfEngine.err
}

// Extract implements ingest.Extractor.
func (x PDF) Extract(ctx context.Context, it ingest.Item, r io.Reader) (ingest.Document, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return ingest.Document{}, err
	}
	timeout := x.Timeout
	if timeout <= 0 {
		timeout = DefaultPDFTimeout
	}
	pool, err := pdfPool()
	if err != nil {
		return ingest.Document{}, fmt.Errorf("start pdfium: %w", err)
	}

	pdfEngine.mu.Lock()
	defer pdfEngine.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return ingest.Document{}, err // waited for the lock until the run ended
	}
	if pdfEngine.inst == nil {
		inst, err := pool.GetInstance(30 * time.Second)
		if err != nil {
			return ingest.Document{}, fmt.Errorf("start pdfium: %w", err)
		}
		pdfEngine.inst = inst
	}
	inst := pdfEngine.inst

	// The deadline starts once the document has the engine, so time spent
	// waiting for another worker's document does not count against it.
	dctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	// Kill stops the call that is running; the instance is then spent.
	stop := context.AfterFunc(dctx, func() { _ = inst.Kill() })
	doc, err := pdfText(inst, it, data)
	if !stop() { // the kill ran or is running
		pdfEngine.inst = nil
		if ctx.Err() != nil {
			return ingest.Document{}, ctx.Err()
		}
		return ingest.Document{}, ingest.Permanent(fmt.Errorf("the PDF took longer than %s to read", timeout))
	}
	return doc, err
}

func pdfText(inst pdfium.Pdfium, it ingest.Item, data []byte) (ingest.Document, error) {
	opened, err := inst.OpenDocument(&requests.OpenDocument{File: &data})
	if err != nil {
		if errors.Is(err, pdferrors.ErrPassword) {
			return ingest.Document{}, ingest.Permanent(errors.New("the PDF is protected by a password"))
		}
		return ingest.Document{}, ingest.Permanent(fmt.Errorf("not a readable PDF: %w", err))
	}
	defer func() { _, _ = inst.FPDF_CloseDocument(&requests.FPDF_CloseDocument{Document: opened.Document}) }()

	doc := ingest.Document{Fields: map[string]string{"title": baseTitle(it.ID)}}
	if t, err := inst.FPDF_GetMetaText(&requests.FPDF_GetMetaText{Document: opened.Document, Tag: "Title"}); err == nil {
		if title := strings.TrimSpace(cleanText(t.Value)); title != "" {
			doc.Fields["title"] = title
		}
	}
	pc, err := inst.FPDF_GetPageCount(&requests.FPDF_GetPageCount{Document: opened.Document})
	if err != nil {
		return ingest.Document{}, ingest.Permanent(fmt.Errorf("read page count: %w", err))
	}
	var pages []pdfPage
	for i := 0; i < pc.PageCount; i++ {
		t, err := inst.GetPageText(&requests.GetPageText{
			Page: requests.Page{ByIndex: &requests.PageByIndex{Document: opened.Document, Index: i}},
		})
		if err != nil {
			continue // a broken page; the others may still read
		}
		pages = append(pages, pdfPage{n: i + 1, lines: strings.Split(cleanText(t.Text), "\n")})
	}
	dropRunningLines(pages)
	for _, pg := range pages {
		for _, para := range paragraphs(pg.lines) {
			doc.Blocks = append(doc.Blocks, ingest.Block{
				Kind: KindParagraph, Text: para, Locator: fmt.Sprintf("page=%d", pg.n),
			})
		}
	}
	if len(doc.Blocks) == 0 {
		return ingest.Document{}, ingest.Permanent(errors.New(
			"the PDF has no text layer (a scan?); it needs OCR or a document-parsing model"))
	}
	return doc, nil
}

// cleanText normalises text from PDFium: line ends, NULs and invalid UTF-8.
func cleanText(s string) string {
	s = strings.ToValidUTF8(s, "�")
	s = strings.ReplaceAll(s, "\r\n", "\n")
	s = strings.NewReplacer("\r", "\n", "\x00", "", "\f", "\n").Replace(s)
	return s
}

type pdfPage struct {
	n     int
	lines []string
}

// Running headers and footers: a line among the first or last few of a page
// that recurs, digits aside, on at least half the pages (and three) is the
// page's chrome, not its content.
const runningEdge = 3

func runningKey(line string) string {
	var b strings.Builder
	digit := false
	for _, r := range strings.ToLower(strings.Join(strings.Fields(line), " ")) {
		if r >= '0' && r <= '9' { // page numbers, dates
			if !digit {
				b.WriteByte('#')
			}
			digit = true
			continue
		}
		digit = false
		b.WriteRune(r)
	}
	return b.String()
}

// edges returns the indexes of a page's first and last few non-empty lines.
func edges(lines []string) []int {
	var nonEmpty []int
	for i, l := range lines {
		if strings.TrimSpace(l) != "" {
			nonEmpty = append(nonEmpty, i)
		}
	}
	// At most a third of a short page's lines on each side, so its body
	// is never taken for its edges.
	k := min(runningEdge, len(nonEmpty)/3)
	if len(nonEmpty) >= 2 {
		k = max(k, 1)
	}
	return append(nonEmpty[:k:k], nonEmpty[len(nonEmpty)-k:]...)
}

func dropRunningLines(pages []pdfPage) {
	if len(pages) < 3 {
		return
	}
	count := map[string]int{}
	for _, pg := range pages {
		seen := map[string]bool{}
		for _, i := range edges(pg.lines) {
			if k := runningKey(pg.lines[i]); k != "" && k != "#" && !seen[k] {
				seen[k] = true
				count[k]++
			}
		}
	}
	need := max(3, (len(pages)+1)/2)
	for _, pg := range pages {
		for _, i := range edges(pg.lines) {
			if k := runningKey(pg.lines[i]); count[k] >= need {
				pg.lines[i] = ""
			}
		}
	}
}

// paragraphs splits lines at blank lines and trims each line's end.
func paragraphs(lines []string) []string {
	var out, cur []string
	flush := func() {
		if len(cur) > 0 {
			out = append(out, strings.Join(cur, "\n"))
			cur = cur[:0]
		}
	}
	for _, line := range lines {
		line = strings.TrimRight(line, " \t")
		if strings.TrimSpace(line) == "" {
			flush()
			continue
		}
		cur = append(cur, line)
	}
	flush()
	return out
}
