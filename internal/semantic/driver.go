package semantic

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/vibed-project/mindD/internal/lineage"
)

// ErrNotFound is returned by drivers when a record id is absent.
var ErrNotFound = errors.New("semantic: not found")

// ErrVersionMismatch is returned when an Upsert's if_version CAS check fails
// (ADR-0003, U4).
var ErrVersionMismatch = errors.New("semantic: version mismatch")

// Record is the canonical in-memory representation of a stored vector.
type Record struct {
	// Tenant scopes the record for storage isolation. Set by the service from
	// the caller's capability tenant when tenant isolation is enabled, else "".
	// Part of the record's identity: (tenant, id) is unique, so two tenants may
	// reuse the same id.
	Tenant    string
	ID        string
	Content   string
	Payload   []byte
	Vector    []float32
	Metadata  map[string]string
	CreatedAt time.Time

	// Lifecycle (ADR-0003). Zero values mean "live and open-ended".
	// ValidFrom is when the fact becomes true (application/valid time);
	// drivers default it to now() on write when zero. ValidTo is the exclusive
	// upper bound (zero = open-ended). DeletedAt is a soft-delete tombstone
	// (zero = live).
	ValidFrom time.Time
	ValidTo   time.Time
	DeletedAt time.Time

	// Provenance & revisability (ADR-0003, U2). Supersedes lists ids this
	// record revises; on Upsert drivers set those records' ValidTo to this
	// record's ValidFrom (localized invalidation, self-references ignored).
	// Source is an opaque provenance handle, stored and returned verbatim.
	Supersedes []string
	Source     string

	// Optimistic concurrency (ADR-0003, U4). Version is the monotonic per-id
	// revision counter, set by drivers on Upsert and Search. IfVersion is an
	// optional write precondition: when non-nil, Upsert fails with
	// ErrVersionMismatch unless it equals the current version (0 = must not yet
	// exist). IfVersion is input-only and never stored.
	Version   uint64
	IfVersion *uint64

	// Document fields. DocID names the document this record is a part of ("" if
	// it is not part of one) and ChunkIndex its position within it. URI and
	// ContentType describe the source. Modality is the kind of content the
	// record was made from; drivers store the zero value as ModalityText.
	DocID       string
	ChunkIndex  uint32
	URI         string
	ContentType string
	Modality    Modality

	// DerivedFrom names what this record was derived from. Drivers store and
	// return it, and answer ListDerived from it. It survives invalidation and
	// soft deletion.
	DerivedFrom []lineage.Ref
}

// Modality is the kind of content a record was made from. The values are
// persisted by drivers, so they must not be renumbered.
type Modality uint8

const (
	// ModalityUnspecified is the zero value and means text.
	ModalityUnspecified Modality = iota
	ModalityText
	ModalityImage
	ModalityAudio
	ModalityStructured
)

// OrText returns m, reading the zero value as ModalityText.
func (m Modality) OrText() Modality {
	if m == ModalityUnspecified {
		return ModalityText
	}
	return m
}

// Hit is a single search result.
type Hit struct {
	Record Record
	Score  float32
}

// SearchOptions narrows a Search call.
type SearchOptions struct {
	// Tenant scopes the search to one tenant's records (storage isolation).
	// Empty when tenant isolation is disabled — matches records stored with the
	// empty tenant, i.e. the whole namespace.
	Tenant      string
	QueryVector []float32
	// QueryText is the raw query for the sparse lane (SPARSE/HYBRID). Empty for
	// pure dense search.
	QueryText string
	// Mode selects the retrieval lanes (Q4). Zero value is ModeDense.
	Mode SearchMode
	// RerankCandidateK is the per-lane candidate depth for SPARSE/HYBRID before
	// fusion. 0 uses DefaultRerankCandidateK.
	RerankCandidateK uint32
	TopK             uint32
	Filter           map[string]string
	IncludePayload   bool
	IncludeVector    bool
	// IDsOnly makes Search return only each hit's record id and score, skipping
	// content, payload, vector, and metadata (and the storage load they cost).
	// It overrides IncludePayload/IncludeVector. See ADR-0002 §8 / plan Q5.
	IDsOnly bool
	// Predicates are structured metadata filters (Q3), ANDed with each other and
	// with Filter. Empty = no additional filtering.
	Predicates []FieldPredicate
	// CreatedAfter / CreatedBefore bound the record creation time (Q2),
	// exclusive on each side; a zero value means unbounded. Applied before
	// ranking — no recency scoring.
	CreatedAfter  time.Time
	CreatedBefore time.Time

	// Lifecycle-aware read (ADR-0003). By default Search returns only records
	// that are live and valid as of AsOf (or now() when AsOf is zero).
	// AsOf evaluates validity at a past instant for point-in-time recall.
	AsOf time.Time
	// IncludeInvalidated bypasses the lifecycle filter and also returns
	// tombstoned, expired, and not-yet-valid records. Metadata filtering still
	// applies.
	IncludeInvalidated bool
	// DocID restricts the search to one document's records. Empty = any.
	DocID string
	// Modalities restricts the search to records of one of these modalities.
	// Empty = any.
	Modalities []Modality
	// IDPrefixes restricts the call to records whose id starts with one of
	// these prefixes: the key_prefixes of a confined token. Empty = any.
	IDPrefixes []string
}

// GetOptions controls a Get call. Tenant, AsOf and IncludeInvalidated mean the
// same as in SearchOptions, so a read by id sees what a Search would.
type GetOptions struct {
	Tenant             string
	IncludePayload     bool
	IncludeVector      bool
	AsOf               time.Time
	IncludeInvalidated bool
}

// ScanOptions controls a Scan call. Tenant, AsOf and IncludeInvalidated mean
// the same as in SearchOptions.
type ScanOptions struct {
	Tenant string
	// StartAfter is an exclusive lower bound on id, in byte order. Empty starts
	// from the beginning.
	StartAfter string
	// Limit caps the number of records. 0 = unbounded.
	Limit uint32
	// DocID restricts the scan to one document's records. Empty = any.
	DocID              string
	IncludePayload     bool
	IncludeVector      bool
	AsOf               time.Time
	IncludeInvalidated bool
	// IDPrefixes restricts the call to records whose id starts with one of
	// these prefixes: the key_prefixes of a confined token. Empty = any.
	IDPrefixes []string
}

// ListDerivedOptions controls a ListDerived call. Tenant, AsOf and
// IncludeInvalidated mean the same as in SearchOptions.
type ListDerivedOptions struct {
	Tenant string
	// Ref is the source. Records match on its block, namespace and id.
	Ref lineage.Ref
	// StartAfter is an exclusive lower bound on id, in byte order.
	StartAfter string
	// Limit caps the number of records. 0 = unbounded.
	Limit uint32
	// IDsOnly returns records holding their id alone.
	IDsOnly            bool
	IncludePayload     bool
	IncludeVector      bool
	AsOf               time.Time
	IncludeInvalidated bool
	// IDPrefixes restricts the call to records whose id starts with one of
	// these prefixes: the key_prefixes of a confined token. Empty = any.
	IDPrefixes []string
}

// DeleteOptions controls a Delete call.
type DeleteOptions struct {
	// Tenant scopes the delete so a tenant can only remove its own record with
	// the given id (storage isolation). Empty = the un-scoped namespace.
	Tenant string
	// Hard physically removes the row. Default (false) is a soft delete that
	// sets DeletedAt=now() and retains the row (ADR-0003).
	Hard bool
}

// ExpireAction selects what Expire does to each matched record (ADR-0003, U3).
type ExpireAction uint8

const (
	// ExpireActionUnspecified is the zero value; drivers must reject it.
	ExpireActionUnspecified ExpireAction = iota
	// ExpireInvalidate sets ValidTo=now() on live records.
	ExpireInvalidate
	// ExpireSoftDelete sets DeletedAt=now(), retaining the row.
	ExpireSoftDelete
	// ExpireHardDelete physically removes the row.
	ExpireHardDelete
)

// ExpireOptions configures a bounded, filter-scoped lifecycle operation.
type ExpireOptions struct {
	// Tenant scopes the operation to one tenant's records (storage isolation).
	// Empty = the un-scoped namespace.
	Tenant string
	// Filter is the exact-match metadata predicate; empty matches every record.
	Filter map[string]string
	// DocID, when set, further restricts the operation to one document's
	// records. It is ANDed with Filter.
	DocID  string
	Action ExpireAction
	// MaxRows caps the affected set. Must be > 0 so maintenance stays localized.
	MaxRows uint32
}

// Driver is the contract every semantic backend implements. Implementations
// must be safe for concurrent use.
type Driver interface {
	Upsert(ctx context.Context, records []Record) error
	Search(ctx context.Context, opts SearchOptions) ([]Hit, error)
	// Get returns the visible records among ids, at most one per distinct id,
	// in the order of each id's first appearance. Ids that are missing or not
	// visible are skipped; that is not an error.
	Get(ctx context.Context, ids []string, opts GetOptions) ([]Record, error)
	// Scan calls yield for each visible record in ascending byte order of id.
	// It stops and returns yield's error if yield fails.
	Scan(ctx context.Context, opts ScanOptions, yield func(Record) error) error
	// ListDerived returns the visible records whose DerivedFrom names opts.Ref,
	// in ascending byte order of id.
	ListDerived(ctx context.Context, opts ListDerivedOptions) ([]Record, error)
	Delete(ctx context.Context, id string, opts DeleteOptions) (existed bool, err error)
	// Expire applies opts.Action to at most opts.MaxRows records matching
	// opts.Filter, returning the number affected (ADR-0003, U3).
	Expire(ctx context.Context, opts ExpireOptions) (affected uint64, err error)
	Close() error
}

// Dimensions returns the expected vector dimension for the bound driver
// instance. Implementations should embed this so the service can validate
// queries before they hit the driver.
type Dimensioned interface {
	Dimensions() int
}

// HasIDPrefix reports whether id starts with one of prefixes, or prefixes is
// empty: the IDPrefixes test for drivers that filter in Go.
func HasIDPrefix(id string, prefixes []string) bool {
	if len(prefixes) == 0 {
		return true
	}
	for _, p := range prefixes {
		if strings.HasPrefix(id, p) {
			return true
		}
	}
	return false
}
