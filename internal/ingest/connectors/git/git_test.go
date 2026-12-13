package git_test

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	gogit "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/ingest"
	"github.com/vibed-project/mindD/internal/ingest/connectors/git"
)

// upstream is a repository with a worktree that a test commits to.
type upstream struct {
	t    *testing.T
	dir  string
	repo *gogit.Repository
	wt   *gogit.Worktree
}

func newUpstream(t *testing.T) *upstream {
	t.Helper()
	dir := t.TempDir()
	repo, err := gogit.PlainInit(dir, false)
	require.NoError(t, err)
	wt, err := repo.Worktree()
	require.NoError(t, err)
	return &upstream{t: t, dir: dir, repo: repo, wt: wt}
}

func (u *upstream) url() string { return "file://" + u.dir }

func (u *upstream) write(rel, body string) {
	u.t.Helper()
	p := filepath.Join(u.dir, filepath.FromSlash(rel))
	require.NoError(u.t, os.MkdirAll(filepath.Dir(p), 0o750))
	require.NoError(u.t, os.WriteFile(p, []byte(body), 0o600))
	_, err := u.wt.Add(rel)
	require.NoError(u.t, err)
}

func (u *upstream) remove(rel string) {
	u.t.Helper()
	_, err := u.wt.Remove(rel)
	require.NoError(u.t, err)
}

func (u *upstream) commit(msg string) plumbing.Hash {
	u.t.Helper()
	h, err := u.wt.Commit(msg, &gogit.CommitOptions{Author: &object.Signature{Name: "t", Email: "t@example.com", When: time.Unix(1700000000, 0)}})
	require.NoError(u.t, err)
	return h
}

func (u *upstream) blob(rel string) string {
	u.t.Helper()
	head, err := u.repo.Head()
	require.NoError(u.t, err)
	c, err := u.repo.CommitObject(head.Hash())
	require.NoError(u.t, err)
	f, err := c.File(rel)
	require.NoError(u.t, err)
	return f.Hash.String()
}

func open(t *testing.T, o git.Options) *git.Connector {
	t.Helper()
	c, err := git.New(o)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func list(t *testing.T, c *git.Connector, cursor string, stopAfter int) ([]ingest.Item, string) {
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

func read(t *testing.T, c *git.Connector, it ingest.Item) string {
	t.Helper()
	rc, err := c.Fetch(context.Background(), it)
	require.NoError(t, err)
	defer func() { _ = rc.Close() }()
	b, err := io.ReadAll(rc)
	require.NoError(t, err)
	return string(b)
}

func TestListsTheTree(t *testing.T) {
	u := newUpstream(t)
	u.write("README.md", "# root\n")
	u.write("docs/guide.md", "# Guide\n")
	u.write("docs/a-b.md", "# a-b\n")
	u.write("docs/a/b.md", "# a/b\n")
	u.write("docs/.hidden.md", "hidden\n")
	u.write("docs/drafts/wip.md", "wip\n")
	u.write("docs/image.png", "png")
	require.NoError(t, os.Symlink("guide.md", filepath.Join(u.dir, "docs", "link.md")))
	_, err := u.wt.Add("docs/link.md")
	require.NoError(t, err)
	head := u.commit("first")

	c := open(t, git.Options{URL: u.url(), Path: "docs", Filter: ingest.Filter{Exclude: []string{"drafts"}}})
	items, next := list(t, c, "", 0)
	assert.Empty(t, next, "a complete pass ends with an empty cursor")
	// Byte order of whole paths ("a-b" before "a/b"); no hidden file, no
	// excluded directory, no non-document, no symbolic link, nothing outside
	// path.
	assert.Equal(t, []string{"docs/a-b.md", "docs/a/b.md", "docs/guide.md"}, ids(items))

	g := items[2]
	assert.Equal(t, u.blob("docs/guide.md"), g.Rev, "the revision is the blob hash")
	assert.Equal(t, u.url()+"#docs/guide.md", g.URI)
	assert.Equal(t, "text/markdown", g.ContentType)
	assert.Equal(t, int64(len("# Guide\n")), g.Size)
	assert.Equal(t, head.String(), g.Meta["commit"])
	assert.Equal(t, "# Guide\n", read(t, c, g))
}

func TestRevisionsFollowTheBlobs(t *testing.T) {
	u := newUpstream(t)
	u.write("a.md", "a1")
	u.write("b.md", "b1")
	u.write("c.md", "c1")
	u.commit("one")
	c := open(t, git.Options{URL: u.url()})
	before, _ := list(t, c, "", 0)

	u.write("a.md", "a2")
	u.remove("c.md")
	u.write("d.md", "d1")
	u.commit("two")
	after, _ := list(t, c, "", 0)

	require.Equal(t, []string{"a.md", "b.md", "d.md"}, ids(after))
	assert.NotEqual(t, before[0].Rev, after[0].Rev, "a.md changed")
	assert.Equal(t, before[1].Rev, after[1].Rev, "b.md did not change, so its revision is the same")
	assert.Equal(t, "a2", read(t, c, after[0]))
	// The old revision is still readable by its hash: what is stored always
	// matches the revision it is recorded under.
	assert.Equal(t, "a1", read(t, c, before[0]))
}

func TestPagedPass(t *testing.T) {
	u := newUpstream(t)
	for _, f := range []string{"1.md", "2.md", "3.md", "4.md", "5.md"} {
		u.write(f, f)
	}
	u.commit("five")
	c := open(t, git.Options{URL: u.url()})
	first, next := list(t, c, "", 2)
	assert.Equal(t, []string{"1.md", "2.md"}, ids(first))
	assert.Equal(t, "2.md", next, "stopped: the cursor is the last item yielded")
	rest, next := list(t, c, next, 0)
	assert.Equal(t, []string{"3.md", "4.md", "5.md"}, ids(rest))
	assert.Empty(t, next)
}

func TestRefs(t *testing.T) {
	u := newUpstream(t)
	u.write("v.md", "on main")
	main := u.commit("main")
	_, err := u.repo.CreateTag("v1", main, &gogit.CreateTagOptions{Message: "v1", Tagger: &object.Signature{Name: "t", Email: "t@example.com"}})
	require.NoError(t, err)
	_, err = u.repo.CreateTag("light", main, nil)
	require.NoError(t, err)
	require.NoError(t, u.wt.Checkout(&gogit.CheckoutOptions{Branch: plumbing.NewBranchReferenceName("next"), Create: true}))
	u.write("v.md", "on next")
	u.commit("next")
	require.NoError(t, u.wt.Checkout(&gogit.CheckoutOptions{Branch: plumbing.NewBranchReferenceName("master")}))

	body := func(ref string) string {
		c := open(t, git.Options{URL: u.url(), Ref: ref})
		items, _ := list(t, c, "", 0)
		require.Len(t, items, 1)
		return read(t, c, items[0])
	}
	assert.Equal(t, "on main", body(""), "default: the remote's HEAD")
	assert.Equal(t, "on next", body("next"))
	assert.Equal(t, "on main", body("v1"), "an annotated tag")
	assert.Equal(t, "on main", body("light"), "a lightweight tag")
	assert.Equal(t, "on next", body("refs/heads/next"))

	c := open(t, git.Options{URL: u.url(), Ref: "nope"})
	_, err = c.Discover(context.Background(), "", func(ingest.Item) error { return nil })
	assert.ErrorContains(t, err, `no branch or tag "nope"`)
}

func TestCacheDir(t *testing.T) {
	u := newUpstream(t)
	u.write("a.md", "a")
	u.commit("one")
	cache := t.TempDir()
	c := open(t, git.Options{URL: u.url(), CacheDir: cache})
	items, _ := list(t, c, "", 0)
	require.Len(t, items, 1)
	require.NoError(t, c.Close())
	_, err := os.Stat(filepath.Join(cache, "HEAD"))
	assert.NoError(t, err, "a configured cache_dir is kept")

	// Reopened, it reads what it fetched before.
	c2 := open(t, git.Options{URL: u.url(), CacheDir: cache})
	assert.Equal(t, "a", read(t, c2, items[0]))

	_, err = git.New(git.Options{URL: "file:///elsewhere", CacheDir: cache})
	assert.ErrorContains(t, err, "holds a clone of")
}

func TestTemporaryCacheIsRemoved(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	c, err := git.New(git.Options{URL: "https://example.com/r.git"})
	require.NoError(t, err)
	entries, _ := os.ReadDir(tmp)
	require.Len(t, entries, 1)
	require.NoError(t, c.Close())
	entries, _ = os.ReadDir(tmp)
	assert.Empty(t, entries)
}

func TestOptions(t *testing.T) {
	t.Setenv("GIT_TOKEN", "secret")
	t.Setenv("EMPTY_TOKEN", "")
	known := filepath.Join(t.TempDir(), "known_hosts")
	require.NoError(t, os.WriteFile(known, nil, 0o600))
	for name, c := range map[string]struct {
		o    git.Options
		want string
	}{
		"no url":            {git.Options{}, "url is required"},
		"password in url":   {git.Options{URL: "https://me:pw@example.com/r.git"}, "no password in the URL"},
		"empty token":       {git.Options{URL: "https://example.com/r.git", TokenEnv: "EMPTY_TOKEN"}, "EMPTY_TOKEN is empty"},
		"ssh without hosts": {git.Options{URL: "git@example.com:r.git", SSHKeyFile: "/k"}, "ssh_known_hosts_file"},
		"ssh with token":    {git.Options{URL: "ssh://git@example.com/r.git", TokenEnv: "GIT_TOKEN"}, "token_env is for https"},
		"key for https":     {git.Options{URL: "https://example.com/r.git", SSHKeyFile: "/k"}, "for ssh URLs"},
		"bad key file":      {git.Options{URL: "ssh://git@example.com/r.git", SSHKeyFile: "/nope", SSHKnownHostsFile: known}, "ssh_key_file"},
		"creds for file":    {git.Options{URL: "file:///r", TokenEnv: "GIT_TOKEN"}, "takes no credentials"},
		"bad pattern":       {git.Options{URL: "https://example.com/r.git", Filter: ingest.Filter{Include: []string{"["}}}, "bad pattern"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := git.New(c.o)
			require.Error(t, err)
			assert.Contains(t, err.Error(), c.want)
		})
	}

	c := open(t, git.Options{URL: "https://example.com/r.git", TokenEnv: "GIT_TOKEN", URIBase: "https://example.com/r/blob/main/"})
	assert.NotNil(t, c)
}

func TestURIBase(t *testing.T) {
	u := newUpstream(t)
	u.write("docs/a b.md", "a")
	u.commit("one")
	c := open(t, git.Options{URL: u.url(), URIBase: "https://example.com/r/blob/main"})
	items, _ := list(t, c, "", 0)
	require.Len(t, items, 1)
	assert.Equal(t, "https://example.com/r/blob/main/docs/a%20b.md", items[0].URI)
}

func TestUnreachableRemote(t *testing.T) {
	c := open(t, git.Options{URL: "file://" + filepath.Join(t.TempDir(), "missing")})
	_, err := c.Discover(context.Background(), "", func(ingest.Item) error { return nil })
	require.Error(t, err)
	assert.False(t, errors.Is(err, ingest.ErrStopDiscovery))
}
