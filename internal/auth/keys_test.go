package auth

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestKeyPrefixes_JSON(t *testing.T) {
	var kp KeyPrefixes
	require.NoError(t, json.Unmarshal([]byte(`["run/42/"]`), &kp))
	assert.Equal(t, KeyPrefixes{"*": {"run/42/"}}, kp, "the list form confines every namespace")
	b, err := json.Marshal(kp)
	require.NoError(t, err)
	assert.JSONEq(t, `["run/42/"]`, string(b), "and is written back as a list")

	kp = nil
	require.NoError(t, json.Unmarshal([]byte(`{"kv/run-state":["run/42/"],"episodic/*":["run/42/","s/"]}`), &kp))
	assert.Equal(t, KeyPrefixes{"kv/run-state": {"run/42/"}, "episodic/*": {"run/42/", "s/"}}, kp)
	b, err = json.Marshal(kp)
	require.NoError(t, err)
	assert.JSONEq(t, `{"kv/run-state":["run/42/"],"episodic/*":["run/42/","s/"]}`, string(b))

	kp = nil
	require.NoError(t, json.Unmarshal([]byte(`null`), &kp))
	assert.Nil(t, kp)
	assert.Error(t, json.Unmarshal([]byte(`"run/"`), &kp))
	assert.Error(t, json.Unmarshal([]byte(`[1]`), &kp))
}

func TestKeyPrefixes_Validate(t *testing.T) {
	assert.NoError(t, KeyPrefixes(nil).Validate())
	assert.NoError(t, KeyPrefixes{"*": {"a/"}, "kv/x*": {"b/"}}.Validate())

	many := KeyPrefixes{}
	for i := range MaxKeyPrefixEntries + 1 {
		many[fmt.Sprintf("kv/n%d", i)] = []string{"a/"}
	}
	long := strings.Repeat("x", MaxKeyPrefixLen+1)
	for name, c := range map[string]struct {
		kp   KeyPrefixes
		want string
	}{
		"empty claim":     {KeyPrefixes{}, "empty"},
		"empty list":      {KeyPrefixes{"*": {}}, "no prefixes"},
		"empty prefix":    {KeyPrefixes{"*": {""}}, "must be 1 to"},
		"long prefix":     {KeyPrefixes{"*": {long}}, "must be 1 to"},
		"bad pattern":     {KeyPrefixes{"scratchpad": {"a/"}}, "<block>/<name>"},
		"too many":        {many, "at most 32"},
		"too many in one": {KeyPrefixes{"*": strings.Split(strings.Repeat("p,", MaxKeyPrefixesPerKey+1), ",")[:MaxKeyPrefixesPerKey+1]}, "at most 16"},
	} {
		t.Run(name, func(t *testing.T) {
			assert.ErrorContains(t, c.kp.Validate(), c.want)
		})
	}
}

func TestKeyPrefixes_Filter(t *testing.T) {
	assert.Equal(t, KeyFilter{All: true}, KeyPrefixes(nil).Filter("kv", "x"), "no claim: every key")

	kp := KeyPrefixes{
		"kv/run-state": {"run/42/", "run/4"}, // run/42/ is covered by run/4
		"kv/run-*":     {"session/a/"},
		"episodic/*":   {"run/42/"},
	}
	assert.Equal(t, KeyFilter{Prefixes: []string{"run/4", "session/a/"}}, kp.Filter("kv", "run-state"), "union of every matching pattern, minimal")
	assert.Equal(t, KeyFilter{Prefixes: []string{"session/a/"}}, kp.Filter("kv", "run-log"))
	assert.Equal(t, KeyFilter{All: true}, kp.Filter("kv", "shared"), "a namespace no pattern matches is not confined")
	assert.Equal(t, KeyFilter{All: true}, kp.Filter("lease", "run-state"), "patterns name the block")
	assert.Equal(t, KeyFilter{Prefixes: []string{"a/"}}, KeyPrefixes{"*": {"a/", "a/b/"}}.Filter("lease", "locks"))
}

func TestKeyFilter_Permits(t *testing.T) {
	f := KeyFilter{Prefixes: []string{"run/42/", "session/a/"}}
	assert.True(t, f.Permits("run/42/x"))
	assert.True(t, f.Permits("run/42/"))
	assert.True(t, f.Permits("session/a/run/43/x"), "hierarchy is a plain prefix")
	assert.False(t, f.Permits("run/43/x"))
	assert.False(t, f.Permits("run/42"), "the prefix is matched whole")
	assert.False(t, f.Permits(""))
	assert.True(t, KeyFilter{All: true}.Permits("anything"))
}

func TestKeyFilter_Clip(t *testing.T) {
	f := KeyFilter{Prefixes: []string{"run/42/", "run/43/", "session/a/"}}
	assert.Equal(t, []string{"run/42/", "run/43/", "session/a/"}, f.Clip(""), "everything permitted, in order")
	assert.Equal(t, []string{"run/42/", "run/43/"}, f.Clip("run/"), "the permitted prefixes inside the requested one")
	assert.Equal(t, []string{"run/42/x/"}, f.Clip("run/42/x/"), "a request inside a permitted prefix is itself")
	assert.Equal(t, []string{"run/42/"}, f.Clip("run/42/"))
	assert.Empty(t, f.Clip("run/44/"), "nothing visible: not an error")
	assert.Empty(t, f.Clip("other/"))
	assert.Equal(t, []string{"x/"}, KeyFilter{All: true}.Clip("x/"))
	assert.Equal(t, []string{""}, KeyFilter{All: true}.Clip(""))
}
