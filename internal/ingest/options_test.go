package ingest_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/ingest"
)

func TestFilter(t *testing.T) {
	f := ingest.Filter{Include: []string{"*.md", "guides/*.txt"}, Exclude: []string{"drafts", "*.tmp.md"}}
	require.NoError(t, f.Validate())
	for path, want := range map[string]bool{
		"a.md":             true,
		"x/y/a.md":         true,
		"guides/a.txt":     true,
		"other/a.txt":      false, // the pattern with a "/" matches whole paths
		"a.tmp.md":         false,
		".a.md":            false,
		"drafts/a.md":      false, // MatchKey checks parents
		"x/drafts/a.md":    false,
		"x/.git/a.md":      false,
		"x/notdrafts/a.md": true,
	} {
		assert.Equal(t, want, f.MatchKey(path), path)
	}
	assert.True(t, f.SkipDir("x/drafts"))
	assert.True(t, ingest.Filter{Hidden: true}.Match(".a.md"))
	assert.True(t, ingest.Filter{}.Match("a.txt"), "default include")
	assert.False(t, ingest.Filter{}.Match("a.png"))
	assert.Error(t, ingest.Filter{Exclude: []string{"[x"}}.Validate())
}

func TestDecodeOptions(t *testing.T) {
	var o struct {
		Root string `json:"root"`
		ingest.Filter
	}
	require.NoError(t, ingest.DecodeOptions(map[string]any{"root": "/x", "include": []any{"*.md"}, "hidden": true}, &o))
	assert.Equal(t, "/x", o.Root)
	assert.Equal(t, []string{"*.md"}, o.Include)
	assert.True(t, o.Hidden)
	assert.ErrorContains(t, ingest.DecodeOptions(map[string]any{"rot": "/x"}, &o), `unknown field "rot"`)
	assert.ErrorContains(t, ingest.DecodeOptions(map[string]any{"root": 3}, &o), "root")
}

func TestContentTypeOf(t *testing.T) {
	assert.Equal(t, "text/markdown", ingest.ContentTypeOf("a/B.MD"))
	assert.Equal(t, "text/plain", ingest.ContentTypeOf("x.txt"))
	assert.Equal(t, "application/octet-stream", ingest.ContentTypeOf("Makefile"))
}
