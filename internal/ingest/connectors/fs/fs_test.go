package fs_test

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/ingest"
	"github.com/vibed-project/mindD/internal/ingest/connectors/fs"
)

func write(t *testing.T, root, rel, body string) {
	t.Helper()
	p := filepath.Join(root, filepath.FromSlash(rel))
	require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o750))
	require.NoError(t, os.WriteFile(p, []byte(body), 0o600))
}

func open(t *testing.T, o fs.Options) *fs.Connector {
	t.Helper()
	c, err := fs.New(o)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// list runs Discover and returns the items and the next cursor. stopAfter > 0
// stops after that many items, like max_items_per_run.
func list(t *testing.T, c *fs.Connector, cursor string, stopAfter int) ([]ingest.Item, string) {
	t.Helper()
	var out []ingest.Item
	next, err := c.Discover(context.Background(), cursor, func(it ingest.Item) error {
		if stopAfter > 0 && len(out) == stopAfter {
			return ingest.ErrStopDiscovery
		}
		out = append(out, it)
		return nil
	})
	require.NoError(t, err)
	return out, next
}

func ids(items []ingest.Item) []string {
	var out []string
	for _, it := range items {
		out = append(out, it.ID)
	}
	return out
}

func TestDiscover_OrderFilterAndLinks(t *testing.T) {
	root := t.TempDir()
	for _, p := range []string{"a/b.md", "a-c.md", "z.txt", "notes.markdown", "img.png", ".hidden.md", ".git/x.md", "drafts/d.md", "deep/drafts/e.md"} {
		write(t, root, p, "x")
	}
	outside := t.TempDir()
	write(t, outside, "secret.md", "secret")
	require.NoError(t, os.Symlink(filepath.Join(outside, "secret.md"), filepath.Join(root, "link.md")))
	require.NoError(t, os.Symlink(outside, filepath.Join(root, "linkdir")))

	c := open(t, fs.Options{Root: root, Filter: ingest.Filter{Exclude: []string{"drafts"}}})
	items, next := list(t, c, "", 0)
	// Whole-path byte order: "a-c.md" < "a/b.md", although a walk visits a/ first.
	assert.Equal(t, []string{"a-c.md", "a/b.md", "notes.markdown", "z.txt"}, ids(items),
		"default include; hidden, excluded, unknown types and links skipped")
	assert.Empty(t, next, "a complete listing returns an empty cursor")

	it := items[1]
	assert.Equal(t, "text/markdown", it.ContentType)
	assert.EqualValues(t, 1, it.Size)
	assert.Equal(t, "file://"+filepath.ToSlash(root)+"/a/b.md", it.URI)
	assert.NotEmpty(t, it.Rev)
}

func TestDiscover_Cursor(t *testing.T) {
	root := t.TempDir()
	for _, p := range []string{"1.md", "2.md", "3.md", "4.md", "5.md"} {
		write(t, root, p, p)
	}
	c := open(t, fs.Options{Root: root})
	items, next := list(t, c, "", 2)
	assert.Equal(t, []string{"1.md", "2.md"}, ids(items))
	assert.Equal(t, "2.md", next, "a stopped listing resumes after the last item")
	items, next = list(t, c, next, 2)
	assert.Equal(t, []string{"3.md", "4.md"}, ids(items))
	items, next = list(t, c, next, 2)
	assert.Equal(t, []string{"5.md"}, ids(items))
	assert.Empty(t, next)
}

func TestRevisionAndFetch(t *testing.T) {
	for _, mode := range []string{fs.RevisionStat, fs.RevisionDigest} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			write(t, root, "a.md", "first")
			c := open(t, fs.Options{Root: root, Revision: mode, URIBase: "https://wiki.example/docs/"})
			items, _ := list(t, c, "", 0)
			require.Len(t, items, 1)
			it := items[0]
			assert.Equal(t, "https://wiki.example/docs/a.md", it.URI)

			rc, err := c.Fetch(context.Background(), it)
			require.NoError(t, err)
			b, _ := io.ReadAll(rc)
			_ = rc.Close()
			assert.Equal(t, "first", string(b))

			// Same listing again: same revision.
			again, _ := list(t, c, "", 0)
			assert.Equal(t, it.Rev, again[0].Rev)

			// The file changes after it was listed: Fetch refuses the stale item.
			write(t, root, "a.md", "second, longer")
			future := time.Now().Add(time.Hour)
			require.NoError(t, os.Chtimes(filepath.Join(root, "a.md"), future, future))
			_, err = c.Fetch(context.Background(), it)
			require.ErrorContains(t, err, "changed since it was listed")
			changed, _ := list(t, c, "", 0)
			assert.NotEqual(t, it.Rev, changed[0].Rev)

			// Removed after listing.
			require.NoError(t, os.Remove(filepath.Join(root, "a.md")))
			_, err = c.Fetch(context.Background(), changed[0])
			require.Error(t, err)
		})
	}
}

func TestFetchStaysInsideRoot(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	write(t, outside, "secret.md", "secret")
	require.NoError(t, os.Symlink(filepath.Join(outside, "secret.md"), filepath.Join(root, "link.md")))
	c := open(t, fs.Options{Root: root})
	for _, id := range []string{"../" + filepath.Base(outside) + "/secret.md", "link.md", filepath.Join(outside, "secret.md")} {
		_, err := c.Fetch(context.Background(), ingest.Item{ID: id})
		assert.Error(t, err, id)
	}
}

func TestNew_Errors(t *testing.T) {
	_, err := fs.New(fs.Options{})
	assert.ErrorContains(t, err, "root is required")
	_, err = fs.New(fs.Options{Root: filepath.Join(t.TempDir(), "missing")})
	assert.True(t, errors.Is(err, os.ErrNotExist), "a missing root fails at start: %v", err)
	_, err = fs.New(fs.Options{Root: t.TempDir(), Revision: "mtime"})
	assert.ErrorContains(t, err, "revision must be")
	_, err = fs.New(fs.Options{Root: t.TempDir(), Filter: ingest.Filter{Include: []string{"[a"}}})
	assert.ErrorContains(t, err, "bad pattern")
}

func TestRegistered(t *testing.T) {
	assert.Contains(t, ingest.Connectors(), fs.Name)
}
