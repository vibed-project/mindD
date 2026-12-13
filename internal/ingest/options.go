package ingest

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strings"
)

// DecodeOptions copies a connector's or pipeline's options, as read from YAML,
// into dst, a pointer to a struct with json tags. An option dst has no field for
// is an error, so that a misspelt key is reported instead of ignored.
func DecodeOptions(options map[string]any, dst any) error {
	if len(options) == 0 {
		return nil
	}
	b, err := json.Marshal(options)
	if err != nil {
		return fmt.Errorf("options: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("options: %s", strings.TrimPrefix(err.Error(), "json: "))
	}
	return nil
}

// DefaultInclude is what a file or object connector takes when its options
// name no include patterns: the formats the built-in text pipeline reads.
var DefaultInclude = []string{"*.md", "*.markdown", "*.txt", "*.html", "*.htm", "*.pdf", "*.docx", "*.pptx"}

// Filter decides which paths a file or object connector lists. Paths are
// relative and use "/".
//
// A pattern without a "/" is matched against the last element of a path (so
// "*.md" matches "a/b/c.md" and "drafts" matches the directory "x/drafts");
// a pattern with a "/" is matched against the whole path. Patterns use the
// syntax of path.Match.
type Filter struct {
	// Include lists the files to take. Empty takes DefaultInclude.
	Include []string `json:"include"`
	// Exclude lists files and directories to skip, whatever Include says.
	Exclude []string `json:"exclude"`
	// Hidden also takes files and directories whose names start with ".".
	Hidden bool `json:"hidden"`
}

// Validate reports a malformed pattern.
func (f Filter) Validate() error {
	var errs []error
	for _, p := range append(append([]string{}, f.Include...), f.Exclude...) {
		if _, err := path.Match(p, ""); err != nil || p == "" {
			errs = append(errs, fmt.Errorf("bad pattern %q", p))
		}
	}
	return errors.Join(errs...)
}

func matchAny(patterns []string, rel string) bool {
	base := path.Base(rel)
	for _, p := range patterns {
		name := base
		if strings.Contains(p, "/") {
			name = rel
		}
		if ok, _ := path.Match(p, name); ok {
			return true
		}
	}
	return false
}

// SkipDir reports whether a directory, and everything under it, is skipped.
func (f Filter) SkipDir(rel string) bool {
	if !f.Hidden && strings.HasPrefix(path.Base(rel), ".") {
		return true
	}
	return matchAny(f.Exclude, rel)
}

// Match reports whether a file is taken. It looks only at the file's own path:
// for an object store, whose keys have no real directories, every element of
// the key is checked with SkipDir by MatchKey.
func (f Filter) Match(rel string) bool {
	if !f.Hidden && strings.HasPrefix(path.Base(rel), ".") {
		return false
	}
	if matchAny(f.Exclude, rel) {
		return false
	}
	include := f.Include
	if len(include) == 0 {
		include = DefaultInclude
	}
	return matchAny(include, rel)
}

// MatchKey is Match for a path whose directories were never visited on their
// own, such as an object key: it also applies SkipDir to each parent.
func (f Filter) MatchKey(rel string) bool {
	for dir := path.Dir(rel); dir != "." && dir != "/" && dir != ""; dir = path.Dir(dir) {
		if f.SkipDir(dir) {
			return false
		}
	}
	return f.Match(rel)
}

// contentTypes is fixed here rather than taken from mime.TypeByExtension,
// which reads the host's MIME tables: the same file must get the same type,
// and so the same records, on every machine.
var contentTypes = map[string]string{
	".md":       "text/markdown",
	".markdown": "text/markdown",
	".txt":      "text/plain",
	".text":     "text/plain",
	".html":     "text/html",
	".htm":      "text/html",
	".pdf":      "application/pdf",
	".docx":     "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
	".pptx":     "application/vnd.openxmlformats-officedocument.presentationml.presentation",
	".json":     "application/json",
	".csv":      "text/csv",
}

// ContentTypeOf names the content type of a file from its extension, or
// "application/octet-stream" when the extension is not known.
func ContentTypeOf(name string) string {
	if t, ok := contentTypes[strings.ToLower(path.Ext(name))]; ok {
		return t
	}
	return "application/octet-stream"
}
