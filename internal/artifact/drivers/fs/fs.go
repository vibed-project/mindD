// Package fs is a local-filesystem artifact driver.
//
// Layout: <base>/<namespace>/<id> for the bytes, plus <base>/<namespace>/<id>.json
// for metadata. Atomic writes use a temp file + rename so partially-written
// artifacts never become readable. Two-character sharding (the first two hex
// chars of the id) keeps any one directory shallow.
package fs

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/vibed-project/mindD/internal/artifact"
)

// Options configures a Driver.
type Options struct {
	BaseDir string
	NowFunc func() time.Time
}

// Driver persists artifacts to a local directory tree.
type Driver struct {
	base string
	now  func() time.Time
	mu   sync.Mutex // serialises shard mkdir
}

func New(opts Options) (*Driver, error) {
	if opts.BaseDir == "" {
		return nil, errors.New("artifact/fs: base_dir required")
	}
	if err := os.MkdirAll(opts.BaseDir, 0o750); err != nil {
		return nil, fmt.Errorf("artifact/fs: mkdir base: %w", err)
	}
	d := &Driver{base: opts.BaseDir, now: time.Now}
	if opts.NowFunc != nil {
		d.now = opts.NowFunc
	}
	return d, nil
}

func (d *Driver) Close() error { return nil }

func (d *Driver) Put(_ context.Context, namespace string, header artifact.PutHeader, r io.Reader) (artifact.Meta, error) {
	id := header.ID
	if id == "" {
		id = randomID()
	}
	dir, dataPath, metaPath, err := d.paths(namespace, id)
	if err != nil {
		return artifact.Meta{}, err
	}
	d.mu.Lock()
	if err := os.MkdirAll(dir, 0o750); err != nil {
		d.mu.Unlock()
		return artifact.Meta{}, err
	}
	d.mu.Unlock()

	tmp, err := os.CreateTemp(dir, ".put-*")
	if err != nil {
		return artifact.Meta{}, err
	}
	tmpName := tmp.Name()
	cleanup := func() { _ = os.Remove(tmpName) }
	if _, err := io.Copy(tmp, r); err != nil {
		_ = tmp.Close()
		cleanup()
		return artifact.Meta{}, err
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return artifact.Meta{}, err
	}
	if err := os.Rename(tmpName, dataPath); err != nil {
		cleanup()
		return artifact.Meta{}, err
	}

	meta := artifact.Meta{
		ID:          id,
		Size:        header.Size,
		ContentType: header.ContentType,
		SHA256:      header.SHA256,
		Metadata:    cloneMeta(header.Metadata),
		CreatedAt:   d.now().UTC(),
		DerivedFrom: slices.Clone(header.DerivedFrom),
	}
	if err := writeMeta(metaPath, meta); err != nil {
		_ = os.Remove(dataPath)
		return artifact.Meta{}, err
	}
	return meta, nil
}

func (d *Driver) Open(ctx context.Context, namespace, id string, opts artifact.GetOptions) (artifact.Meta, io.ReadCloser, error) {
	meta, err := d.Stat(ctx, namespace, id)
	if err != nil {
		return artifact.Meta{}, nil, err
	}
	_, dataPath, _, err := d.paths(namespace, id)
	if err != nil {
		return artifact.Meta{}, nil, err
	}
	f, err := os.Open(dataPath) //nolint:gosec // paths() validates namespace and id
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return artifact.Meta{}, nil, artifact.ErrNotFound
		}
		return artifact.Meta{}, nil, err
	}
	if opts.Offset > 0 {
		if _, err := f.Seek(int64(opts.Offset), io.SeekStart); err != nil {
			_ = f.Close()
			return artifact.Meta{}, nil, err
		}
	}
	var rc io.ReadCloser = f
	if opts.Length > 0 {
		rc = &limitedReadCloser{R: io.LimitReader(f, int64(opts.Length)), C: f}
	}
	return meta, rc, nil
}

func (d *Driver) Stat(_ context.Context, namespace, id string) (artifact.Meta, error) {
	_, _, metaPath, err := d.paths(namespace, id)
	if err != nil {
		return artifact.Meta{}, err
	}
	body, err := os.ReadFile(metaPath) //nolint:gosec // paths() validates namespace and id
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return artifact.Meta{}, artifact.ErrNotFound
		}
		return artifact.Meta{}, err
	}
	var meta artifact.Meta
	if err := json.Unmarshal(body, &meta); err != nil {
		return artifact.Meta{}, fmt.Errorf("artifact/fs: unmarshal meta: %w", err)
	}
	return meta, nil
}

// PatchMeta rewrites the metadata JSON to include the size and sha256 the
// service computed after the upload stream completed. Implements the
// optional metaPatcher interface in internal/artifact/service.go.
func (d *Driver) PatchMeta(ctx context.Context, namespace, id, sha256Hex string, size uint64) error {
	meta, err := d.Stat(ctx, namespace, id)
	if err != nil {
		return err
	}
	meta.SHA256 = sha256Hex
	meta.Size = size
	_, _, metaPath, err := d.paths(namespace, id)
	if err != nil {
		return err
	}
	return writeMeta(metaPath, meta)
}

func (d *Driver) List(ctx context.Context, namespace string, opts artifact.ListOptions, yield func(artifact.Meta) error) error {
	if err := artifact.ValidateNamespace(namespace); err != nil {
		return err
	}
	nsDir := filepath.Join(d.base, namespace)
	shards, err := os.ReadDir(nsDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil // empty namespace
		}
		return err
	}

	// Enumerate the id/.json metadata sidecars across every shard, then sort by
	// id so the StartAfter cursor and stream order are deterministic.
	var metas []artifact.Meta
	for _, shard := range shards {
		if !shard.IsDir() {
			continue
		}
		files, err := os.ReadDir(filepath.Join(nsDir, shard.Name()))
		if err != nil {
			return err
		}
		for _, f := range files {
			name := f.Name()
			if f.IsDir() || !strings.HasSuffix(name, ".json") {
				continue
			}
			id := strings.TrimSuffix(name, ".json")
			if opts.StartAfter != "" && id <= opts.StartAfter {
				continue
			}
			meta, err := d.Stat(ctx, namespace, id)
			if err != nil {
				// A data file that happens to end in .json, a half-written temp,
				// or a removed sidecar: skip rather than fail the whole listing.
				continue
			}
			if !artifact.MatchesFilter(meta.Metadata, opts.Filter) {
				continue
			}
			metas = append(metas, meta)
		}
	}

	sort.Slice(metas, func(i, j int) bool { return metas[i].ID < metas[j].ID })
	var n uint32
	for _, m := range metas {
		if opts.Limit > 0 && n >= opts.Limit {
			break
		}
		if err := yield(m); err != nil {
			return err
		}
		n++
	}
	return nil
}

func (d *Driver) Delete(_ context.Context, namespace, id string) (bool, error) {
	_, dataPath, metaPath, err := d.paths(namespace, id)
	if err != nil {
		return false, err
	}
	if _, err := os.Stat(dataPath); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	if err := os.Remove(dataPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	if err := os.Remove(metaPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	return true, nil
}

// paths computes (dir, data, meta) on disk. Two-char sharding keeps any one
// dir reasonably shallow when ids are UUIDs.
// paths resolves the on-disk locations for an artifact, validating both
// inputs first. Every filesystem path in this driver is built here, so this is
// the single place that has to be right: an unvalidated id reaches
// filepath.Join and a value like "./../../other/secret" resolves outside the
// namespace directory entirely.
func (d *Driver) paths(namespace, id string) (dir, data, meta string, err error) {
	if err := artifact.ValidateNamespace(namespace); err != nil {
		return "", "", "", err
	}
	if err := artifact.ValidateID(id); err != nil {
		return "", "", "", err
	}
	shard := id
	if len(shard) >= 2 {
		shard = shard[:2]
	}
	dir = filepath.Join(d.base, namespace, shard)
	data = filepath.Join(dir, id)
	meta = filepath.Join(dir, id+".json")
	return dir, data, meta, nil
}

func writeMeta(path string, m artifact.Meta) error {
	body, err := json.Marshal(m)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, body, 0o640); err != nil { //nolint:gosec // metadata sidecar file; 0640 (group-readable) is intentional
		return err
	}
	return os.Rename(tmp, path)
}

type limitedReadCloser struct {
	R io.Reader
	C io.Closer
}

func (l *limitedReadCloser) Read(p []byte) (int, error) { return l.R.Read(p) }
func (l *limitedReadCloser) Close() error               { return l.C.Close() }

func randomID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return time.Now().UTC().Format("20060102T150405.000000000")
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return hex.EncodeToString(b[0:4]) + "-" + hex.EncodeToString(b[4:6]) + "-" +
		hex.EncodeToString(b[6:8]) + "-" + hex.EncodeToString(b[8:10]) + "-" +
		hex.EncodeToString(b[10:16])
}

func cloneMeta(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}
