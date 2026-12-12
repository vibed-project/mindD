package builtin_test

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/vibed-project/mindD/internal/ingest"
	"github.com/vibed-project/mindD/internal/ingest/builtin"
)

var update = flag.Bool("update", false, "rewrite the golden files")

// variants are the pipeline settings each fixture is cut with: the defaults,
// and passages small enough that every fixture has to be split.
var variants = map[string]builtin.TextOptions{
	"":       {},
	".small": {MaxTokens: 60, OverlapTokens: ptr(8)},
}

func ptr[T any](v T) *T { return &v }

type goldenChunk struct {
	Content  string            `json:"content"`
	Metadata map[string]string `json:"metadata"`
	Fragment string            `json:"fragment"`
}

func fixtures(t *testing.T) []string {
	t.Helper()
	all, err := filepath.Glob("testdata/golden/*")
	require.NoError(t, err)
	var out []string
	for _, f := range all {
		if !strings.HasSuffix(f, ".json") {
			out = append(out, f)
		}
	}
	require.NotEmpty(t, out)
	return out
}

func shape(t *testing.T, file string, o builtin.TextOptions) ingest.Batch {
	t.Helper()
	pl, err := builtin.Text(o)
	require.NoError(t, err)
	data, err := os.ReadFile(file)
	require.NoError(t, err)
	it := ingest.Item{ID: filepath.Base(file), ContentType: ingest.ContentTypeOf(file)}
	doc, err := pl.Extractor.Extract(context.Background(), it, bytes.NewReader(data))
	require.NoError(t, err)
	b, err := pl.Shaper.Shape(context.Background(), it, doc)
	require.NoError(t, err)
	return b
}

// TestGolden pins what each fixture is cut into. Run with -update after a
// deliberate change, review the diff, and bump builtin.TextVersion.
func TestGolden(t *testing.T) {
	for _, file := range fixtures(t) {
		for suffix, o := range variants {
			name := filepath.Base(file) + suffix
			t.Run(name, func(t *testing.T) {
				b := shape(t, file, o)
				var got []goldenChunk
				for _, r := range b.Records {
					require.Len(t, r.GetDerivedFrom(), 1)
					got = append(got, goldenChunk{Content: r.GetContent(), Metadata: r.GetMetadata(), Fragment: r.GetDerivedFrom()[0].GetFragment()})
				}
				var buf bytes.Buffer
				enc := json.NewEncoder(&buf)
				enc.SetEscapeHTML(false) // keep ">" and "<" readable in the files
				enc.SetIndent("", "  ")
				require.NoError(t, enc.Encode(got))
				out := buf.Bytes()
				path := file + suffix + ".golden.json"
				if *update {
					require.NoError(t, os.WriteFile(path, out, 0o600))
					return
				}
				want, err := os.ReadFile(path)
				require.NoError(t, err, "missing golden file; run go test -run TestGolden -update")
				require.Equal(t, string(want), string(out))
			})
		}
	}
}

// TestDeterminism checks that cutting the same bytes again gives the same
// records, byte for byte.
func TestDeterminism(t *testing.T) {
	for _, file := range fixtures(t) {
		for _, o := range variants {
			var first [][]byte
			for run := range 5 {
				b := shape(t, file, o)
				for i, r := range b.Records {
					enc, err := proto.MarshalOptions{Deterministic: true}.Marshal(r)
					require.NoError(t, err)
					if run == 0 {
						first = append(first, enc)
						continue
					}
					require.Equal(t, first[i], enc, "%s record %d differs on run %d", file, i, run)
				}
				require.Len(t, b.Records, len(first))
			}
		}
	}
}

// TestPassageSize checks that no passage is larger than max_tokens allows.
func TestPassageSize(t *testing.T) {
	for _, file := range fixtures(t) {
		for _, o := range variants {
			maxTokens := o.MaxTokens
			if maxTokens == 0 {
				maxTokens = 400
			}
			for i, r := range shape(t, file, o).Records {
				require.LessOrEqual(t, len(r.GetContent()), maxTokens*4, "%s record %d", file, i)
				require.NotEmpty(t, strings.TrimSpace(r.GetContent()))
			}
		}
	}
}

func TestTextOptions(t *testing.T) {
	for _, tc := range []struct {
		opts map[string]any
		err  string
	}{
		{opts: nil},
		{opts: map[string]any{"max_tokens": 200, "overlap_tokens": 0}},
		{opts: map[string]any{"max_tokens": 10}, err: "max_tokens must be between"},
		{opts: map[string]any{"max_tokens": 100, "overlap_tokens": 60}, err: "overlap_tokens must be between"},
		{opts: map[string]any{"chunk": 1}, err: "unknown field"},
	} {
		var o builtin.TextOptions
		err := ingest.DecodeOptions(tc.opts, &o)
		if err == nil {
			_, err = builtin.Text(o)
		}
		if tc.err == "" {
			require.NoError(t, err, "%v", tc.opts)
		} else {
			require.ErrorContains(t, err, tc.err, "%v", tc.opts)
		}
	}
}
