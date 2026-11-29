// Package lineage holds the typed reference that says what a record was
// derived from. The sidecar stores and returns references; it never follows
// one. The context plane may import this package, so it depends on nothing in
// internal/.
package lineage

import (
	"encoding/base64"
	"errors"
	"fmt"
	"strings"

	commonv1 "github.com/vibed-project/mindD/gen/mindd/common/v1"
)

// MaxRefs bounds the references one record may carry.
const MaxRefs = 16

// Ref names a record in some block. A reverse lookup matches on Block,
// Namespace and ID; Version and Fragment only describe.
//
// The JSON form is what drivers persist and query, so the tags must not change.
type Ref struct {
	Block     string `json:"block"`
	Namespace string `json:"namespace"`
	ID        string `json:"id"`
	Version   string `json:"version,omitempty"`
	Fragment  string `json:"fragment,omitempty"`
}

// blocks are those whose records can be a source. Leases hold no data.
var blocks = map[string]bool{
	"artifact": true, "episodic": true, "graph": true, "kv": true, "semantic": true,
}

// Validate checks that r names a record: a known block, a namespace and an id.
// It does not check that the record exists.
func (r Ref) Validate() error {
	switch {
	case !blocks[r.Block]:
		return fmt.Errorf("block must be artifact, episodic, graph, kv or semantic, got %q", r.Block)
	case r.Namespace == "":
		return errors.New("namespace required")
	case r.ID == "":
		return errors.New("id required")
	}
	// Postgres cannot store U+0000 in jsonb.
	for _, v := range []string{r.Namespace, r.ID, r.Version, r.Fragment} {
		if strings.ContainsRune(v, 0) {
			return errors.New("fields must not contain a NUL character")
		}
	}
	return nil
}

// SameTarget reports whether r and o name the same record.
func (r Ref) SameTarget(o Ref) bool {
	return r.Block == o.Block && r.Namespace == o.Namespace && r.ID == o.ID
}

// Names reports whether any of refs names the same record as target.
func Names(refs []Ref, target Ref) bool {
	for _, r := range refs {
		if r.SameTarget(target) {
			return true
		}
	}
	return false
}

// FromProto converts one wire reference without validating it.
func FromProto(p *commonv1.Ref) Ref {
	return Ref{
		Block:     p.GetBlock(),
		Namespace: p.GetNamespace(),
		ID:        p.GetId(),
		Version:   p.GetVersion(),
		Fragment:  p.GetFragment(),
	}
}

// ListFromProto converts and validates a record's references. It returns nil
// for an empty list.
func ListFromProto(pb []*commonv1.Ref) ([]Ref, error) {
	if len(pb) == 0 {
		return nil, nil
	}
	if len(pb) > MaxRefs {
		return nil, fmt.Errorf("derived_from: at most %d references, got %d", MaxRefs, len(pb))
	}
	out := make([]Ref, len(pb))
	for i, p := range pb {
		r := FromProto(p)
		if err := r.Validate(); err != nil {
			return nil, fmt.Errorf("derived_from[%d]: %w", i, err)
		}
		out[i] = r
	}
	return out, nil
}

// ListToProto converts references to their wire form.
func ListToProto(refs []Ref) []*commonv1.Ref {
	if len(refs) == 0 {
		return nil
	}
	out := make([]*commonv1.Ref, len(refs))
	for i, r := range refs {
		out[i] = &commonv1.Ref{
			Block: r.Block, Namespace: r.Namespace, Id: r.ID, Version: r.Version, Fragment: r.Fragment,
		}
	}
	return out
}

// Page bounds of a reverse lookup, shared by every block.
const (
	DefaultPageSize uint32 = 100
	MaxPageSize     uint32 = 1000
)

// PageSize applies the default and the cap to a requested limit.
func PageSize(limit uint32) uint32 {
	switch {
	case limit == 0:
		return DefaultPageSize
	case limit > MaxPageSize:
		return MaxPageSize
	}
	return limit
}

// ErrPageToken is returned for a page token this server did not issue.
var ErrPageToken = errors.New("invalid page_token")

// PageToken encodes where the next page of a reverse lookup starts: after
// lastID, within the section named by kind. Callers treat it as opaque.
func PageToken(kind byte, lastID string) string {
	return base64.RawURLEncoding.EncodeToString(append([]byte{kind}, lastID...))
}

// ParsePageToken reverses PageToken for a non-empty token.
func ParsePageToken(token string) (kind byte, lastID string, err error) {
	b, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil || len(b) == 0 {
		return 0, "", ErrPageToken
	}
	return b[0], string(b[1:]), nil
}
