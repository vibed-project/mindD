// Package builtin registers the connectors and pipelines that ship with
// mindd-ingest. A binary imports it for its side effects:
//
//	import _ "github.com/vibed-project/mindD/internal/ingest/builtin"
//
// Connectors: fs (a directory tree), git (a repository), s3 (a bucket) and push
// (documents sent over HTTP).
// Pipelines: text (plain text, Markdown, HTML, PDF, DOCX and PPTX, cut into
// passages).
package builtin

import (
	"fmt"
	"time"

	"github.com/vibed-project/mindD/internal/ingest"
	_ "github.com/vibed-project/mindD/internal/ingest/connectors/fs"   // registers "fs"
	_ "github.com/vibed-project/mindD/internal/ingest/connectors/git"  // registers "git"
	_ "github.com/vibed-project/mindD/internal/ingest/connectors/push" // registers "push"
	_ "github.com/vibed-project/mindD/internal/ingest/connectors/s3"   // registers "s3"
	"github.com/vibed-project/mindD/internal/ingest/extract"
	"github.com/vibed-project/mindD/internal/ingest/shape"
)

// TextPipeline is the name of the text pipeline in ingest.yaml.
const TextPipeline = "text"

// TextVersion identifies the output of the text pipeline's code. Change it
// whenever a change to the extractors or the chunker would cut the same file
// differently: every item is then processed again.
const TextVersion = "text/1"

// TextOptions are the text pipeline's options.
type TextOptions struct {
	// MaxTokens bounds a passage (default 400).
	MaxTokens int `json:"max_tokens"`
	// OverlapTokens is repeated from one passage to the next (default 40;
	// at most half of max_tokens).
	OverlapTokens *int `json:"overlap_tokens"`
	// PDFTimeout bounds the reading of one PDF, as a Go duration (default
	// 2m). A PDF that takes longer is parked as failed.
	PDFTimeout string `json:"pdf_timeout"`
}

func init() {
	ingest.RegisterPipeline(TextPipeline, func(options map[string]any) (ingest.Pipeline, error) {
		var o TextOptions
		if err := ingest.DecodeOptions(options, &o); err != nil {
			return ingest.Pipeline{}, err
		}
		return Text(o)
	})
}

// Text builds the text pipeline.
func Text(o TextOptions) (ingest.Pipeline, error) {
	c := shape.Chunker{MaxTokens: shape.DefaultMaxTokens, OverlapTokens: shape.DefaultOverlapTokens}
	if o.MaxTokens != 0 {
		if o.MaxTokens < 50 || o.MaxTokens > 8000 {
			return ingest.Pipeline{}, fmt.Errorf("max_tokens must be between 50 and 8000, got %d", o.MaxTokens)
		}
		c.MaxTokens = o.MaxTokens
	}
	if o.OverlapTokens != nil {
		c.OverlapTokens = *o.OverlapTokens
	}
	if c.OverlapTokens < 0 || c.OverlapTokens*2 > c.MaxTokens {
		return ingest.Pipeline{}, fmt.Errorf("overlap_tokens must be between 0 and half of max_tokens (%d), got %d", c.MaxTokens/2, c.OverlapTokens)
	}
	pdf := extract.PDF{}
	if o.PDFTimeout != "" {
		d, err := time.ParseDuration(o.PDFTimeout)
		if err != nil || d < time.Second || d > time.Hour {
			return ingest.Pipeline{}, fmt.Errorf("pdf_timeout must be a duration between 1s and 1h, got %q", o.PDFTimeout)
		}
		pdf.Timeout = d
	}
	return ingest.Pipeline{Extractor: extract.Documents(pdf), Shaper: c, Version: TextVersion}, nil
}
