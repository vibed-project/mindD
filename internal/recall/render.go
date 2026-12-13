package recall

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	episodicv1 "github.com/vibed-project/mindD/gen/mindd/episodic/v1"
	graphv1 "github.com/vibed-project/mindD/gen/mindd/graph/v1"
	kvv1 "github.com/vibed-project/mindD/gen/mindd/kv/v1"
)

// CharsPerToken is the token estimate: characters (bytes of UTF-8) divided
// by four, rounded up, the same estimate the ingest chunker cuts by.
const CharsPerToken = 4

// approxTokens estimates the tokens of s. Every item counts at least one.
func approxTokens(s string) int {
	return max(1, (len(s)+CharsPerToken-1)/CharsPerToken)
}

// truncate cuts s to about maxTokens tokens, at a word where one is near.
func truncate(s string, maxTokens int) (string, bool) {
	limit := maxTokens * CharsPerToken
	if maxTokens <= 0 || len(s) <= limit {
		return s, false
	}
	cut := limit
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	// Back up to a space if one is in the last fifth.
	if i := strings.LastIndexFunc(s[:cut], unicode.IsSpace); i > cut*4/5 {
		cut = i
	}
	return strings.TrimRightFunc(s[:cut], unicode.IsSpace), true
}

// asText returns b as text if it is UTF-8 without NULs.
func asText(b []byte) (string, bool) {
	if len(b) == 0 || !utf8.Valid(b) || bytes.IndexByte(b, 0) >= 0 {
		return "", false
	}
	return string(b), true
}

func sortedProps(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	lines := make([]string, len(keys))
	for i, k := range keys {
		lines[i] = k + ": " + m[k]
	}
	return lines
}

// nodeText renders a node: its labels and id, then its properties sorted by
// key, one per line.
func nodeText(n *graphv1.Node) string {
	head := n.GetId()
	if len(n.GetLabels()) > 0 {
		head = strings.Join(n.GetLabels(), ", ") + " " + head
	}
	return strings.Join(append([]string{head}, sortedProps(n.GetProps())...), "\n")
}

// edgeText renders an edge as "from TYPE to", then its properties.
func edgeText(e *graphv1.Edge) string {
	head := fmt.Sprintf("%s %s %s", e.GetFrom(), e.GetType(), e.GetTo())
	return strings.Join(append([]string{head}, sortedProps(e.GetProps())...), "\n")
}

// eventText renders an event: when, who and what kind, then its payload if
// that is text.
func eventText(e *episodicv1.Event) string {
	var head []string
	if ts := e.GetTimestamp(); ts != nil {
		head = append(head, "["+ts.AsTime().UTC().Format(time.RFC3339)+"]")
	}
	for _, s := range []string{e.GetRole(), e.GetType()} {
		if s != "" {
			head = append(head, s)
		}
	}
	text := strings.Join(head, " ")
	switch body, ok := asText(e.GetPayload()); {
	case ok:
		text += "\n" + body
	case len(e.GetPayload()) > 0:
		text += fmt.Sprintf("\n(%d bytes of binary payload)", len(e.GetPayload()))
	}
	return strings.TrimSpace(text)
}

// kvText renders a value as "key: value" if it is text.
func kvText(it *kvv1.KVItem) string {
	if v, ok := asText(it.GetValue()); ok {
		return it.GetKey() + ": " + v
	}
	return fmt.Sprintf("%s: (%d bytes of binary value)", it.GetKey(), len(it.GetValue()))
}
