// Package fs is the ingest connector for a directory tree.
//
// It lists every file under its root on each pass (it is an ingest.Lister), so
// files that disappear are noticed and their records retired. Every path is
// resolved through an os.Root: nothing outside the root can be read, and
// symbolic links are skipped, not followed.
//
//	connector: fs
//	options:
//	  root: /data/docs          # required
//	  include: ["*.md"]         # default: *.md, *.markdown, *.txt
//	  exclude: ["drafts"]       # files or directories to skip
//	  hidden: false             # also take names starting with "."
//	  revision: stat            # stat (size and mtime, default) or digest (SHA-256 of the content)
//	  uri_base: https://wiki.example.com/docs   # default: file:// URIs under the root
package fs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	iofs "io/fs"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/vibed-project/mindD/internal/ingest"
)

// Name is the connector's name in ingest.yaml.
const Name = "fs"

// Revision modes.
const (
	RevisionStat   = "stat"
	RevisionDigest = "digest"
)

func init() {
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
	Root     string `json:"root"`
	Revision string `json:"revision"`
	URIBase  string `json:"uri_base"`
	ingest.Filter
}

// Connector lists and reads the files under one root.
type Connector struct {
	root   *os.Root
	opts   Options
	prefix string // what a file's relative path is appended to for its URI
}

// New opens the root. It fails if the root is not a readable directory, so a
// missing mount is reported at start rather than read as an empty source.
func New(o Options) (*Connector, error) {
	if o.Root == "" {
		return nil, errors.New("root is required")
	}
	switch o.Revision {
	case "":
		o.Revision = RevisionStat
	case RevisionStat, RevisionDigest:
	default:
		return nil, fmt.Errorf("revision must be %q or %q, got %q", RevisionStat, RevisionDigest, o.Revision)
	}
	if err := o.Validate(); err != nil {
		return nil, err
	}
	abs, err := filepath.Abs(o.Root)
	if err != nil {
		return nil, fmt.Errorf("root: %w", err)
	}
	root, err := os.OpenRoot(abs)
	if err != nil {
		return nil, fmt.Errorf("root: %w", err)
	}
	c := &Connector{root: root, opts: o}
	if o.URIBase != "" {
		c.prefix = strings.TrimRight(o.URIBase, "/") + "/"
	} else {
		c.prefix = (&url.URL{Scheme: "file", Path: filepath.ToSlash(abs) + "/"}).String()
	}
	return c, nil
}

// Close releases the root.
func (c *Connector) Close() error { return c.root.Close() }

// ListsEverything marks the connector as an ingest.Lister.
func (c *Connector) ListsEverything() {}

// Discover lists the files after cursor in ascending order of their path.
func (c *Connector) Discover(ctx context.Context, cursor string, yield func(ingest.Item) error) (string, error) {
	var paths []string
	err := iofs.WalkDir(c.root.FS(), ".", func(p string, d iofs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if p == "." {
			return nil
		}
		if d.IsDir() {
			if c.opts.SkipDir(p) {
				return iofs.SkipDir
			}
			return nil
		}
		// Regular files only: links, devices, sockets and pipes are skipped.
		if d.Type() != 0 || !c.opts.Match(p) {
			return nil
		}
		paths = append(paths, p)
		return nil
	})
	if err != nil {
		return "", fmt.Errorf("walk %s: %w", c.root.Name(), err)
	}
	// WalkDir sorts each directory by name, which is not the order of whole
	// paths ("a-b" sorts before "a/b"); a Lister promises the latter.
	slices.Sort(paths)
	last := ""
	for _, p := range paths {
		if p <= cursor {
			continue
		}
		it, err := c.item(p)
		if errors.Is(err, iofs.ErrNotExist) {
			continue // removed since the walk
		}
		if err != nil {
			return "", err
		}
		if err := yield(it); err != nil {
			if errors.Is(err, ingest.ErrStopDiscovery) {
				return last, nil
			}
			return "", err
		}
		last = p
	}
	return "", nil
}

func (c *Connector) item(p string) (ingest.Item, error) {
	fi, err := c.root.Lstat(p)
	if err != nil {
		return ingest.Item{}, err
	}
	it := ingest.Item{
		ID: p, URI: c.uri(p), ContentType: ingest.ContentTypeOf(p), Size: fi.Size(),
		Meta: map[string]string{"path": p},
	}
	if !fi.Mode().IsRegular() {
		return ingest.Item{}, fmt.Errorf("%s: %w", p, iofs.ErrNotExist)
	}
	if c.opts.Revision == RevisionDigest {
		f, err := c.root.Open(p)
		if err != nil {
			return ingest.Item{}, err
		}
		defer func() { _ = f.Close() }()
		h := sha256.New()
		if _, err := io.Copy(h, f); err != nil {
			return ingest.Item{}, fmt.Errorf("read %s: %w", p, err)
		}
		it.Rev = "sha256:" + hex.EncodeToString(h.Sum(nil))
	} else {
		it.Rev = statRev(fi)
	}
	return it, nil
}

func statRev(fi iofs.FileInfo) string {
	return fmt.Sprintf("%d.%d", fi.Size(), fi.ModTime().UnixNano())
}

func (c *Connector) uri(p string) string {
	parts := strings.Split(p, "/")
	for i, s := range parts {
		parts[i] = url.PathEscape(s)
	}
	return c.prefix + strings.Join(parts, "/")
}

// Fetch opens the file. If it changed since it was listed, Fetch fails, so
// the bytes stored never disagree with the revision recorded for them; the
// next pass lists the new revision.
func (c *Connector) Fetch(_ context.Context, it ingest.Item) (io.ReadCloser, error) {
	fi, err := c.root.Lstat(it.ID)
	if err != nil {
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is no longer a regular file", it.ID)
	}
	f, err := c.root.Open(it.ID)
	if err != nil {
		return nil, err
	}
	if c.opts.Revision == RevisionDigest {
		defer func() { _ = f.Close() }()
		data, err := io.ReadAll(f)
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(data)
		if "sha256:"+hex.EncodeToString(sum[:]) != it.Rev {
			return nil, fmt.Errorf("%s changed since it was listed", it.ID)
		}
		return io.NopCloser(bytes.NewReader(data)), nil
	}
	ofi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if statRev(ofi) != it.Rev {
		_ = f.Close()
		return nil, fmt.Errorf("%s changed since it was listed", it.ID)
	}
	return f, nil
}
