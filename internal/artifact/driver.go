package artifact

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/vibed-project/mindD/internal/lineage"
)

// ErrNotFound is returned when an artifact id is absent from a namespace.
var ErrNotFound = errors.New("artifact: not found")

// ErrDerivedFromTooLarge is returned by a driver that cannot hold the given
// derived_from references, which the S3 driver cannot when they exceed what an
// object's user metadata allows. Nothing is stored.
var ErrDerivedFromTooLarge = errors.New("artifact: derived_from is too large for this driver")

// Meta captures everything we know about a stored artifact except its bytes.
type Meta struct {
	ID          string
	Size        uint64
	ContentType string
	SHA256      string
	Metadata    map[string]string
	CreatedAt   time.Time
	// DerivedFrom names what the artifact was derived from. Stored and
	// returned as given; never followed.
	DerivedFrom []lineage.Ref
}

// PutHeader is the per-call metadata passed to Driver.Put.
type PutHeader struct {
	ID          string // empty → server assigns
	ContentType string
	Metadata    map[string]string
	// SHA256 and Size are computed by the service layer (TeeReader → hash)
	// and passed to the driver so it can persist them in metadata. Drivers
	// MUST trust these values rather than recompute.
	SHA256 string
	Size   uint64
	// DerivedFrom is validated by the service (at most lineage.MaxRefs).
	DerivedFrom []lineage.Ref
}

// GetOptions carries optional read parameters.
type GetOptions struct {
	Offset uint64
	Length uint64 // 0 = until end
}

// ListOptions narrows a List enumeration.
type ListOptions struct {
	Filter     map[string]string // exact-match on metadata; empty matches all
	StartAfter string            // exclusive lower bound on id (resume cursor)
	Limit      uint32            // 0 = unbounded
}

// MatchesFilter reports whether meta contains every key/value pair in filter.
// An empty (or nil) filter matches anything.
func MatchesFilter(meta, filter map[string]string) bool {
	for k, v := range filter {
		if meta[k] != v {
			return false
		}
	}
	return true
}

// Driver is the contract every artifact backend implements. Implementations
// MUST be safe for concurrent use.
type Driver interface {
	// Put consumes r until EOF and persists the bytes under (namespace, header.ID).
	// If header.ID is empty, the driver assigns one (UUID v4).
	// The driver must return Meta with the assigned id and CreatedAt set.
	Put(ctx context.Context, namespace string, header PutHeader, r io.Reader) (Meta, error)

	// Open returns metadata and a reader for the artifact's bytes. The reader
	// honours GetOptions.Offset/Length. The caller is responsible for closing
	// the returned io.ReadCloser.
	Open(ctx context.Context, namespace, id string, opts GetOptions) (Meta, io.ReadCloser, error)

	Stat(ctx context.Context, namespace, id string) (Meta, error)
	Delete(ctx context.Context, namespace, id string) (existed bool, err error)

	// List yields each artifact's Meta in ascending id order, applying
	// opts.Filter/StartAfter/Limit. It does not read artifact bytes.
	List(ctx context.Context, namespace string, opts ListOptions, yield func(Meta) error) error

	Close() error
}
