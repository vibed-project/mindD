package auth

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// Limits on the key_prefixes claim, so that a token stays small and every
// check on it stays cheap.
const (
	MaxKeyPrefixEntries  = 32
	MaxKeyPrefixesPerKey = 16
	MaxKeyPrefixLen      = 256
)

// AllNamespaces is the pattern the list form of the claim applies to.
const AllNamespaces = "*"

// KeyPrefixes confines a token to part of the namespaces it reaches. It maps a
// namespace pattern, with the rule namespace patterns use ("<block>/<name>",
// a trailing "*", or "*" alone), to the key prefixes the token is confined to
// there. A namespace that no pattern matches is not confined; one that several
// match gets the union of their prefixes. The claim only narrows: it never
// grants a namespace the token's namespace patterns do not.
//
// On the wire the claim "key_prefixes" is either a list, which confines every
// namespace (it is read as the single pattern "*"), or an object of pattern to
// list.
type KeyPrefixes map[string][]string

// UnmarshalJSON reads both forms of the claim.
func (k *KeyPrefixes) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if bytes.Equal(b, []byte("null")) {
		return nil
	}
	if len(b) > 0 && b[0] == '[' {
		var list []string
		if err := json.Unmarshal(b, &list); err != nil {
			return fmt.Errorf("key_prefixes: %w", err)
		}
		*k = KeyPrefixes{AllNamespaces: list}
		return nil
	}
	var m map[string][]string
	if err := json.Unmarshal(b, &m); err != nil {
		return fmt.Errorf("key_prefixes: a list of prefixes or an object of namespace pattern to prefixes: %w", err)
	}
	*k = m
	return nil
}

// MarshalJSON writes the list form when the claim confines every namespace
// alike, and the object form otherwise.
func (k KeyPrefixes) MarshalJSON() ([]byte, error) {
	if list, ok := k[AllNamespaces]; ok && len(k) == 1 {
		return json.Marshal(list)
	}
	return json.Marshal(map[string][]string(k))
}

// Validate reports a claim that is malformed or over the limits. A pattern or
// list that is present but empty is an error, never read as "nothing" or as
// "everything".
func (k KeyPrefixes) Validate() error {
	if k == nil {
		return nil
	}
	if len(k) == 0 {
		return errors.New("key_prefixes: empty")
	}
	if len(k) > MaxKeyPrefixEntries {
		return fmt.Errorf("key_prefixes: %d entries, at most %d", len(k), MaxKeyPrefixEntries)
	}
	for pattern, prefixes := range k {
		if pattern == "" || len(pattern) > MaxKeyPrefixLen {
			return fmt.Errorf("key_prefixes: pattern %q must be 1 to %d bytes", pattern, MaxKeyPrefixLen)
		}
		if pattern != AllNamespaces && !strings.Contains(pattern, "/") {
			return fmt.Errorf("key_prefixes: pattern %q must be <block>/<name> (a trailing * allowed) or *", pattern)
		}
		if len(prefixes) == 0 {
			return fmt.Errorf("key_prefixes: %q has no prefixes", pattern)
		}
		if len(prefixes) > MaxKeyPrefixesPerKey {
			return fmt.Errorf("key_prefixes: %q has %d prefixes, at most %d", pattern, len(prefixes), MaxKeyPrefixesPerKey)
		}
		for _, p := range prefixes {
			if p == "" || len(p) > MaxKeyPrefixLen {
				return fmt.Errorf("key_prefixes: prefix %q under %q must be 1 to %d bytes", p, pattern, MaxKeyPrefixLen)
			}
		}
	}
	return nil
}

// Filter returns the key filter for one namespace of one block.
func (k KeyPrefixes) Filter(block, namespace string) KeyFilter {
	target := block + "/" + namespace
	var prefixes []string
	matched := false
	for pattern, ps := range k {
		if matchNamespace(pattern, target) {
			matched = true
			prefixes = append(prefixes, ps...)
		}
	}
	if !matched {
		return KeyFilter{All: true}
	}
	return KeyFilter{Prefixes: minimalPrefixes(prefixes)}
}

// minimalPrefixes sorts prefixes and drops every one that a shorter one
// covers. What is left is disjoint: no prefix starts another, so the keys under
// each form a range, and the ranges are in the same order as the prefixes.
func minimalPrefixes(ps []string) []string {
	ps = slices.Clone(ps)
	slices.Sort(ps)
	out := ps[:0]
	for _, p := range ps {
		if len(out) > 0 && strings.HasPrefix(p, out[len(out)-1]) {
			continue // covered by (or equal to) the previous one
		}
		out = append(out, p)
	}
	return out
}

// KeyFilter is the part of a namespace a request may reach: every key, or the
// keys under one of Prefixes (sorted and disjoint). What counts as the key is
// the block's own: a kv key, a lease key, an artifact id.
type KeyFilter struct {
	All      bool
	Prefixes []string
}

// Permits reports whether a point operation may touch key.
func (f KeyFilter) Permits(key string) bool {
	if f.All {
		return true
	}
	for _, p := range f.Prefixes {
		if strings.HasPrefix(key, p) {
			return true
		}
	}
	return false
}

// Clip narrows an enumeration under requested ("" for all) to what the filter
// permits, as a list of prefixes to enumerate in order: requested itself when
// it lies inside a permitted prefix, the permitted prefixes that lie inside
// requested otherwise. An empty result means there is nothing to see; it is
// not an error.
func (f KeyFilter) Clip(requested string) []string {
	if f.All {
		return []string{requested}
	}
	var out []string
	for _, p := range f.Prefixes {
		switch {
		case strings.HasPrefix(requested, p):
			return []string{requested} // the prefixes are disjoint: no other one overlaps it
		case strings.HasPrefix(p, requested):
			out = append(out, p)
		}
	}
	return out
}
