package builtin_test

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
	"github.com/vibed-project/mindD/internal/ingest"
	"github.com/vibed-project/mindD/internal/ingest/extract"
	"github.com/vibed-project/mindD/internal/ingest/extract/extracttest"
	"github.com/vibed-project/mindD/internal/testenv"
	"github.com/vibed-project/mindD/pkg/client"
)

type plane struct {
	t      *testing.T
	eng    *ingest.Engine
	reader *client.Client
}

// newPlane wires the registered fs connector and text pipeline to a fresh
// in-process mindd, the way mindd-ingest does from its config.
func newPlane(t *testing.T, root string) *plane {
	t.Helper()
	return newPlaneWith(t, "fs", map[string]any{"root": root})
}

// newPlaneWith is newPlane for any registered connector.
func newPlaneWith(t *testing.T, connector string, options map[string]any) *plane {
	t.Helper()
	srv := testenv.New(t)
	svc := &ingest.Service{Client: srv.Client(testenv.IngestScope())}
	eng, err := svc.Engine(context.Background(), ingest.Spec{
		Config: ingest.Config{
			Source: "docs", Artifact: testenv.Artifact, Semantic: testenv.Semantic,
			State: testenv.State, Lease: testenv.Lease, Audit: testenv.Audit, LeaseTTL: time.Second,
		},
		Connector: connector, ConnectorOptions: options,
		Pipeline: "text",
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = eng.Close() })
	return &plane{t: t, eng: eng, reader: srv.Client(testenv.AdminScope())}
}

func (p *plane) sync() ingest.Result {
	p.t.Helper()
	res, err := p.eng.Sync(context.Background(), ingest.SyncOptions{})
	require.NoError(p.t, err)
	return res
}

// search asks for text. The test server's embedder is a fake that carries no
// meaning, but equal text gets an equal vector, so a passage's own text finds
// it first.
func (p *plane) search(text string) *semanticv1.Record {
	p.t.Helper()
	resp, err := p.reader.Semantic().Search(context.Background(), &semanticv1.SearchRequest{
		Namespace: testenv.Semantic, QueryText: text, TopK: 1,
	})
	require.NoError(p.t, err)
	if len(resp.GetHits()) == 0 || resp.GetHits()[0].GetRecord().GetContent() != text {
		return nil
	}
	return resp.GetHits()[0].GetRecord()
}

func (p *plane) live() []*semanticv1.Record {
	p.t.Helper()
	var out []*semanticv1.Record
	for r, err := range p.reader.ScanRecords(context.Background(), &semanticv1.ScanRequest{Namespace: testenv.Semantic}) {
		require.NoError(p.t, err)
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b *semanticv1.Record) int {
		if a.GetId() < b.GetId() {
			return -1
		}
		if a.GetId() > b.GetId() {
			return 1
		}
		return 0
	})
	return out
}

func copyFile(t *testing.T, from, to string) {
	t.Helper()
	b, err := os.ReadFile(from)
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Dir(to), 0o750))
	require.NoError(t, os.WriteFile(to, b, 0o600))
}

const guideLead = "# Running mindd\n\nmindd is a memory sidecar. It runs beside one or more agents and keeps\ntheir memory in pluggable backends."

// A directory of Markdown and text becomes searchable; every hit names its
// document and where in it the passage is; changes and removals follow.
func TestEndToEnd_Directory(t *testing.T) {
	root := t.TempDir()
	copyFile(t, "testdata/golden/guide.md", filepath.Join(root, "ops", "guide.md"))
	copyFile(t, "testdata/golden/notes.txt", filepath.Join(root, "notes.txt"))
	copyFile(t, "testdata/golden/long.md", filepath.Join(root, "long.md"))
	require.NoError(t, os.WriteFile(filepath.Join(root, "logo.png"), []byte("\x89PNG"), 0o600))
	p := newPlane(t, root)

	res := p.sync()
	assert.Equal(t, 3, res.Indexed, "the png is not listed")
	assert.Zero(t, res.Failed)

	hit := p.search(guideLead)
	require.NotNil(t, hit, "the guide's first passage is found")
	assert.Equal(t, "file://"+filepath.ToSlash(root)+"/ops/guide.md", hit.GetUri())
	assert.Equal(t, "text/markdown", hit.GetContentType())
	assert.Equal(t, "Operator guide", hit.GetMetadata()["title"])
	assert.Equal(t, "Running mindd", hit.GetMetadata()["heading_path"])
	assert.NotEmpty(t, hit.GetDocId())
	require.Len(t, hit.GetDerivedFrom(), 1)
	ref := hit.GetDerivedFrom()[0]
	assert.Equal(t, "artifact", ref.GetBlock())
	assert.Equal(t, testenv.Artifact, ref.GetNamespace())
	assert.Equal(t, "lines=6-9", ref.GetFragment())
	assert.NotEmpty(t, ref.GetVersion(), "the reference pins the raw bytes' digest")

	before := p.live()
	res = p.sync()
	assert.Equal(t, 3, res.Unchanged, "a second pass over an unchanged tree writes nothing")
	assert.Equal(t, before, p.live())

	// The guide changes: its new text is found, its old text no longer is.
	guide := filepath.Join(root, "ops", "guide.md")
	b, err := os.ReadFile(guide)
	require.NoError(t, err)
	b = append(b, []byte("\n## Upgrading\n\nRead the changelog first.\n")...)
	require.NoError(t, os.WriteFile(guide, b, 0o600))
	later := time.Now().Add(time.Minute)
	require.NoError(t, os.Chtimes(guide, later, later))
	res = p.sync()
	assert.Equal(t, 1, res.Indexed)
	assert.Equal(t, 2, res.Unchanged)
	newHit := p.search("## Upgrading\n\nRead the changelog first.")
	require.NotNil(t, newHit)
	assert.Equal(t, "Running mindd > Upgrading", newHit.GetMetadata()["heading_path"])
	lead := p.search(guideLead)
	require.NotNil(t, lead, "unchanged text is still found, in the new revision")
	assert.NotEqual(t, hit.GetId(), lead.GetId())
	assert.Equal(t, hit.GetDocId(), lead.GetDocId(), "the document keeps its id across revisions")

	// notes.txt is removed: nothing of it stays live.
	notesDoc := ""
	for _, r := range p.live() {
		if r.GetMetadata()["title"] == "notes" {
			notesDoc = r.GetDocId()
		}
	}
	require.NotEmpty(t, notesDoc)
	require.NoError(t, os.Remove(filepath.Join(root, "notes.txt")))
	res = p.sync()
	assert.Equal(t, 1, res.Deleted)
	for _, r := range p.live() {
		assert.NotEqual(t, notesDoc, r.GetDocId())
	}
}

// Two deployments that read the same tree write the same records: ids,
// text and metadata depend only on the source and the bytes.
func TestEndToEnd_Deterministic(t *testing.T) {
	root := t.TempDir()
	copyFile(t, "testdata/golden/guide.md", filepath.Join(root, "guide.md"))
	copyFile(t, "testdata/golden/long.md", filepath.Join(root, "long.md"))

	type rec struct {
		ID, Doc, Content string
		Meta             map[string]string
		Fragment         string
	}
	run := func() []rec {
		p := newPlane(t, root)
		p.sync()
		var out []rec
		for _, r := range p.live() {
			out = append(out, rec{r.GetId(), r.GetDocId(), r.GetContent(), r.GetMetadata(), r.GetDerivedFrom()[0].GetFragment()})
		}
		return out
	}
	first := run()
	require.NotEmpty(t, first)
	assert.Equal(t, first, run())
}

// HTML, PDF, DOCX and PPTX go through the same pipeline: each hit names its
// format and where in the document it is.
func TestEndToEnd_Formats(t *testing.T) {
	root := t.TempDir()
	write := func(name string, b []byte) {
		require.NoError(t, os.WriteFile(filepath.Join(root, name), b, 0o600))
	}
	write("page.html", []byte(`<html><head><title>Web page</title></head><body><nav>menu</nav><main><h1>Hello</h1><p>From the web.</p></main></body></html>`))
	write("paper.pdf", extracttest.PDF(t, "A paper", []string{"Page one text."}, []string{"Page two text."}))
	write("manual.docx", extracttest.DOCX(t, "Manual", extracttest.Para("Heading1", "Setup")+extracttest.Para("", "Install it.")))
	write("deck.pptx", extracttest.PPTX(t, "", []string{extracttest.Slide(extracttest.Shape("title", "Roadmap"), extracttest.Shape("body", "Ship it."))}, nil))
	write("scan.pdf", extracttest.PDF(t, "", nil))
	p := newPlane(t, root)

	res := p.sync()
	assert.Equal(t, 4, res.Indexed)
	assert.Equal(t, 1, res.Failed, "the PDF without text is parked")

	for _, c := range []struct{ text, ct, title, loc string }{
		{"# Hello\n\nFrom the web.", "text/html", "Web page", "block=1-2"},
		{"Page one text.\n\nPage two text.", "application/pdf", "A paper", "page=1-2"},
		{"# Setup\n\nInstall it.", extract.TypeDOCX, "Manual", "paragraph=1-2"},
		{"## Roadmap\n\nShip it.", extract.TypePPTX, "Roadmap", "slide=1"},
	} {
		hit := p.search(c.text)
		require.NotNil(t, hit, "%s is found", c.ct)
		assert.Equal(t, c.ct, hit.GetContentType())
		assert.Equal(t, c.title, hit.GetMetadata()["title"])
		assert.Equal(t, c.loc, hit.GetMetadata()["locator"])
		assert.Equal(t, c.loc, hit.GetDerivedFrom()[0].GetFragment())
	}
}
