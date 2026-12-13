// Package git is the ingest connector for a git repository.
//
// On each pass it fetches one branch or tag (shallow: only its newest commit)
// and lists every file of that commit's tree (it is an ingest.Lister), so files
// that are removed or renamed are noticed and their records retired. A file's
// revision is its blob hash: a commit that leaves a file unchanged does not
// reprocess it. Fetch reads the blob by that hash, so the bytes stored always
// match the revision listed, however far the branch has moved since.
//
// It needs no git binary: transport, storage and tree walking are pure Go
// (go-git), local repositories included.
//
//	connector: git
//	options:
//	  url: https://github.com/acme/handbook.git   # required: https://, http://, ssh://, git@host:path or file://
//	  ref: main                                   # a branch or tag; default: the remote's HEAD
//	  path: docs/                                 # only files under it
//	  include: ["*.md"]                           # as for the fs connector, below path
//	  exclude: ["drafts"]
//	  hidden: false
//	  username: ""                                # for token_env; default "git"
//	  token_env: HANDBOOK_GIT_TOKEN               # HTTPS password or access token, from the environment
//	  ssh_key_file: /etc/git/id_ed25519           # SSH private key (unencrypted)
//	  ssh_known_hosts_file: /etc/git/known_hosts  # required with ssh_key_file: the server's key is always checked
//	  cache_dir: ""                               # where fetched objects are kept; default: a temporary directory
//	  uri_base: https://github.com/acme/handbook/blob/main/   # default: <url>#<path in the repository>
package git

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path"
	"slices"
	"strings"
	"sync"

	gogit "github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/config"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/transport"
	"github.com/go-git/go-git/v5/plumbing/transport/client"
	githttp "github.com/go-git/go-git/v5/plumbing/transport/http"
	"github.com/go-git/go-git/v5/plumbing/transport/server"
	gitssh "github.com/go-git/go-git/v5/plumbing/transport/ssh"

	"github.com/vibed-project/mindD/internal/ingest"
)

// Name is the connector's name in ingest.yaml.
const Name = "git"

// tipRef is where the fetched commit is kept in the local repository.
const tipRef = plumbing.ReferenceName("refs/mindd/tip")

func init() {
	// go-git's file:// client runs git-upload-pack, which the container image
	// does not have; its in-process server reads local repositories itself.
	client.InstallProtocol("file", server.DefaultServer)
	ingest.RegisterConnector(Name, func(_ context.Context, options map[string]any) (ingest.Connector, error) {
		var o Options
		if err := ingest.DecodeOptions(options, &o); err != nil {
			return nil, err
		}
		return New(o)
	})
}

// Options configure the connector.
type Options struct {
	URL               string `json:"url"`
	Ref               string `json:"ref"`
	Path              string `json:"path"`
	Username          string `json:"username"`
	TokenEnv          string `json:"token_env"`
	SSHKeyFile        string `json:"ssh_key_file"`
	SSHKnownHostsFile string `json:"ssh_known_hosts_file"`
	CacheDir          string `json:"cache_dir"`
	URIBase           string `json:"uri_base"`
	ingest.Filter
}

// Connector lists and reads the files of one ref of one repository.
type Connector struct {
	opts     Options
	fetchURL string // opts.URL, or for a local working copy its .git directory
	prefix   string // path in the repository the listing is limited to, "" or ending in "/"
	auth     transport.AuthMethod
	dir      string // the local repository; removed by Close when temporary
	temp     bool
	depth    int // 1: only the newest commit; 0 for a local repository, whose in-process server cannot cut history

	mu   sync.Mutex // go-git repositories are not safe for concurrent use
	repo *gogit.Repository
}

// New checks the options and opens (or creates) the local repository. It does
// not contact the remote: a pass does.
func New(o Options) (*Connector, error) {
	if o.URL == "" {
		return nil, errors.New("url is required")
	}
	ep, err := transport.NewEndpoint(o.URL)
	if err != nil {
		return nil, fmt.Errorf("url: %w", err)
	}
	if ep.User != "" && ep.Password != "" {
		return nil, errors.New("url: put no password in the URL; use token_env")
	}
	if err := o.Validate(); err != nil {
		return nil, err
	}
	c := &Connector{opts: o, fetchURL: o.URL, depth: 1}
	if ep.Protocol == "file" {
		c.depth = 0
		// The in-process server reads the git directory itself: for a
		// working copy, that is its .git.
		if fi, err := os.Stat(path.Join(ep.Path, ".git")); err == nil && fi.IsDir() {
			c.fetchURL = "file://" + path.Join(ep.Path, ".git")
		}
	}
	if p := strings.Trim(path.Clean("/"+o.Path), "/"); p != "" {
		c.prefix = p + "/"
	}
	if c.auth, err = authFor(ep, o); err != nil {
		return nil, err
	}
	c.dir, c.temp = o.CacheDir, o.CacheDir == ""
	if c.temp {
		if c.dir, err = os.MkdirTemp("", "mindd-git-"); err != nil {
			return nil, fmt.Errorf("cache_dir: %w", err)
		}
	}
	c.repo, err = gogit.PlainOpen(c.dir)
	if errors.Is(err, gogit.ErrRepositoryNotExists) {
		c.repo, err = gogit.PlainInit(c.dir, true)
	}
	if err != nil {
		c.cleanup()
		return nil, fmt.Errorf("cache_dir %s: %w", c.dir, err)
	}
	if _, err := c.repo.Remote("origin"); errors.Is(err, gogit.ErrRemoteNotFound) {
		_, err = c.repo.CreateRemote(&config.RemoteConfig{Name: "origin", URLs: []string{c.fetchURL}})
		if err != nil {
			c.cleanup()
			return nil, fmt.Errorf("cache_dir %s: %w", c.dir, err)
		}
	} else if err != nil {
		c.cleanup()
		return nil, err
	}
	if c.remoteURL() != c.fetchURL {
		c.cleanup()
		return nil, fmt.Errorf("cache_dir %s holds a clone of %s, not %s", c.dir, c.remoteURL(), c.fetchURL)
	}
	return c, nil
}

func authFor(ep *transport.Endpoint, o Options) (transport.AuthMethod, error) {
	switch ep.Protocol {
	case "http", "https":
		if o.SSHKeyFile != "" || o.SSHKnownHostsFile != "" {
			return nil, errors.New("ssh_key_file and ssh_known_hosts_file are for ssh URLs")
		}
		if o.TokenEnv == "" {
			return nil, nil
		}
		tok := strings.TrimSpace(os.Getenv(o.TokenEnv))
		if tok == "" {
			return nil, fmt.Errorf("token_env: environment variable %s is empty or unset", o.TokenEnv)
		}
		user := o.Username
		if user == "" {
			user = "git"
		}
		return &githttp.BasicAuth{Username: user, Password: tok}, nil
	case "ssh":
		if o.TokenEnv != "" {
			return nil, errors.New("token_env is for https URLs; use ssh_key_file")
		}
		if o.SSHKeyFile == "" || o.SSHKnownHostsFile == "" {
			return nil, errors.New("an ssh URL needs ssh_key_file and ssh_known_hosts_file: the server's key is always checked")
		}
		user := ep.User
		if user == "" {
			user = "git"
		}
		keys, err := gitssh.NewPublicKeysFromFile(user, o.SSHKeyFile, "")
		if err != nil {
			return nil, fmt.Errorf("ssh_key_file: %w", err)
		}
		hosts, err := gitssh.NewKnownHostsCallback(o.SSHKnownHostsFile)
		if err != nil {
			return nil, fmt.Errorf("ssh_known_hosts_file: %w", err)
		}
		keys.HostKeyCallback = hosts
		return keys, nil
	case "file":
		if o.TokenEnv != "" || o.SSHKeyFile != "" || o.SSHKnownHostsFile != "" {
			return nil, errors.New("a file URL takes no credentials")
		}
		return nil, nil
	default:
		return nil, fmt.Errorf("url: unsupported protocol %q (https, http, ssh, file)", ep.Protocol)
	}
}

func (c *Connector) remoteURL() string {
	r, err := c.repo.Remote("origin")
	if err != nil || len(r.Config().URLs) == 0 {
		return ""
	}
	return r.Config().URLs[0]
}

func (c *Connector) cleanup() {
	if c.temp && c.dir != "" {
		_ = os.RemoveAll(c.dir)
	}
}

// Close removes a temporary local repository.
func (c *Connector) Close() error {
	c.cleanup()
	return nil
}

// ListsEverything marks the connector as an ingest.Lister.
func (c *Connector) ListsEverything() {}

// Discover fetches the ref and lists the files after cursor in ascending
// order of their path.
func (c *Connector) Discover(ctx context.Context, cursor string, yield func(ingest.Item) error) (string, error) {
	items, err := c.list(ctx)
	if err != nil {
		return "", err
	}
	last := ""
	for _, it := range items {
		if it.ID <= cursor {
			continue
		}
		if err := yield(it); err != nil {
			if errors.Is(err, ingest.ErrStopDiscovery) {
				return last, nil
			}
			return "", err
		}
		last = it.ID
	}
	return "", nil
}

func (c *Connector) list(ctx context.Context) ([]ingest.Item, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	commit, err := c.fetch(ctx)
	if err != nil {
		return nil, err
	}
	tree, err := commit.Tree()
	if err != nil {
		return nil, fmt.Errorf("commit %s: %w", commit.Hash, err)
	}
	var items []ingest.Item
	err = tree.Files().ForEach(func(f *object.File) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// Regular and executable files only: links and submodules are skipped.
		if f.Mode != filemode.Regular && f.Mode != filemode.Executable {
			return nil
		}
		rel, ok := strings.CutPrefix(f.Name, c.prefix)
		if !ok || !c.opts.MatchKey(rel) {
			return nil
		}
		items = append(items, ingest.Item{
			ID: f.Name, Rev: f.Hash.String(), URI: c.uri(f.Name),
			ContentType: ingest.ContentTypeOf(f.Name), Size: f.Size,
			Meta: map[string]string{"path": f.Name, "commit": commit.Hash.String()},
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	// Tree order is per directory, not the byte order of whole paths that a
	// Lister promises.
	slices.SortFunc(items, func(a, b ingest.Item) int { return strings.Compare(a.ID, b.ID) })
	return items, nil
}

// fetch brings the ref's newest commit into the local repository.
func (c *Connector) fetch(ctx context.Context) (*object.Commit, error) {
	remote, err := c.repo.Remote("origin")
	if err != nil {
		return nil, err
	}
	refs, err := remote.ListContext(ctx, &gogit.ListOptions{Auth: c.auth})
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", c.opts.URL, err)
	}
	if len(refs) == 0 {
		return nil, fmt.Errorf("%s lists no branches or tags: not a repository, or an empty one", c.opts.URL)
	}
	name, err := c.resolve(refs)
	if err != nil {
		return nil, err
	}
	err = c.repo.FetchContext(ctx, &gogit.FetchOptions{
		RemoteName: "origin",
		RefSpecs:   []config.RefSpec{config.RefSpec(fmt.Sprintf("+%s:%s", name, tipRef))},
		Depth:      c.depth, Auth: c.auth, Tags: gogit.NoTags, Force: true,
	})
	if err != nil && !errors.Is(err, gogit.NoErrAlreadyUpToDate) {
		return nil, fmt.Errorf("fetch %s from %s: %w", name, c.opts.URL, err)
	}
	ref, err := c.repo.Reference(tipRef, true)
	if err != nil {
		return nil, fmt.Errorf("fetch %s from %s: %w", name, c.opts.URL, err)
	}
	if commit, err := c.repo.CommitObject(ref.Hash()); err == nil {
		return commit, nil
	}
	tag, err := c.repo.TagObject(ref.Hash()) // an annotated tag
	if err != nil {
		return nil, fmt.Errorf("%s is neither a commit nor a tag: %w", name, err)
	}
	return tag.Commit()
}

// resolve finds the full name of the configured ref (a branch first, then a
// tag), or of the branch the remote's HEAD points to.
func (c *Connector) resolve(refs []*plumbing.Reference) (plumbing.ReferenceName, error) {
	byName := map[plumbing.ReferenceName]*plumbing.Reference{}
	for _, r := range refs {
		byName[r.Name()] = r
	}
	if c.opts.Ref == "" {
		head, ok := byName[plumbing.HEAD]
		if !ok {
			return "", fmt.Errorf("%s has no HEAD; set ref", c.opts.URL)
		}
		if head.Type() == plumbing.SymbolicReference {
			return head.Target(), nil
		}
		return plumbing.HEAD, nil
	}
	for _, n := range []plumbing.ReferenceName{
		plumbing.ReferenceName(c.opts.Ref), plumbing.NewBranchReferenceName(c.opts.Ref), plumbing.NewTagReferenceName(c.opts.Ref),
	} {
		if _, ok := byName[n]; ok && strings.HasPrefix(n.String(), "refs/") {
			return n, nil
		}
	}
	return "", fmt.Errorf("%s has no branch or tag %q", c.opts.URL, c.opts.Ref)
}

func (c *Connector) uri(p string) string {
	if c.opts.URIBase != "" {
		parts := strings.Split(p, "/")
		for i, s := range parts {
			parts[i] = url.PathEscape(s)
		}
		return strings.TrimRight(c.opts.URIBase, "/") + "/" + strings.Join(parts, "/")
	}
	return c.opts.URL + "#" + p
}

// Fetch reads the file's blob, by the hash it was listed with.
func (c *Connector) Fetch(_ context.Context, it ingest.Item) (io.ReadCloser, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	blob, err := c.repo.BlobObject(plumbing.NewHash(it.Rev))
	if err != nil {
		return nil, fmt.Errorf("%s at %s: %w", it.ID, it.Rev, err)
	}
	r, err := blob.Reader()
	if err != nil {
		return nil, err
	}
	defer func() { _ = r.Close() }()
	// Read under the lock: the repository's object files are not safe to
	// read from two goroutines at once.
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, fmt.Errorf("%s at %s: %w", it.ID, it.Rev, err)
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}
