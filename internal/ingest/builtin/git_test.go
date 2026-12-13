package builtin_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	gogit "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A repository's Markdown becomes searchable with its path and commit; a
// commit that changes one file reprocesses that file only, and a removed file
// is retired.
func TestEndToEnd_Git(t *testing.T) {
	dir := t.TempDir()
	repo, err := gogit.PlainInit(dir, false)
	require.NoError(t, err)
	wt, err := repo.Worktree()
	require.NoError(t, err)
	put := func(rel, body string) {
		p := filepath.Join(dir, rel)
		require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o750))
		require.NoError(t, os.WriteFile(p, []byte(body), 0o600))
		_, err := wt.Add(rel)
		require.NoError(t, err)
	}
	commit := func() string {
		h, err := wt.Commit("c", &gogit.CommitOptions{Author: &object.Signature{Name: "t", Email: "t@example.com", When: time.Now()}})
		require.NoError(t, err)
		return h.String()
	}
	put("docs/backup.md", "# Backups\n\nThe nightly backup runs at two.\n")
	put("docs/keys.md", "# Keys\n\nSigning keys rotate every ninety days.\n")
	put("src/main.go", "package main\n")
	first := commit()

	p := newPlaneWith(t, "git", map[string]any{"url": "file://" + dir, "path": "docs"})
	res := p.sync()
	assert.Equal(t, 2, res.Indexed, "only the Markdown under docs/")

	rec := p.search("# Backups\n\nThe nightly backup runs at two.")
	require.NotNil(t, rec, "the passage is searchable")
	assert.Equal(t, "file://"+dir+"#docs/backup.md", rec.GetUri())
	assert.Equal(t, "Backups", rec.GetMetadata()["title"])
	assert.True(t, strings.HasPrefix(rec.GetDerivedFrom()[0].GetFragment(), "lines="))

	assert.Zero(t, p.sync().Indexed, "nothing changed: nothing reprocessed")

	put("docs/backup.md", "# Backups\n\nThe nightly backup runs at three.\n")
	_, err = wt.Remove("docs/keys.md")
	require.NoError(t, err)
	second := commit()
	require.NotEqual(t, first, second)
	res = p.sync()
	assert.Equal(t, 1, res.Indexed, "one file changed")
	assert.Equal(t, 1, res.Deleted, "one file removed")
	assert.NotNil(t, p.search("# Backups\n\nThe nightly backup runs at three."))
	assert.Nil(t, p.search("# Keys\n\nSigning keys rotate every ninety days."), "the removed file's passage is retired")
}
