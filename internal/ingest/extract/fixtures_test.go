package extract_test

import "github.com/vibed-project/mindD/internal/ingest/extract/extracttest"

// Short names for the fixture builders.
var (
	makePDF  = extracttest.PDF
	makeZip  = extracttest.Zip
	makeDOCX = extracttest.DOCX
	makePPTX = extracttest.PPTX
	slideXML = extracttest.Slide
	shape    = extracttest.Shape
	p        = extracttest.Para
	li       = extracttest.ListItem
)

const (
	nsW   = extracttest.NSW
	nsMC  = extracttest.NSMC
	nsRel = extracttest.NSRel
	nsP   = extracttest.NSP
	relT  = extracttest.RelT
)
