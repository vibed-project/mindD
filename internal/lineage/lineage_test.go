package lineage

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonv1 "github.com/vibed-project/mindD/gen/mindd/common/v1"
)

func valid() *commonv1.Ref {
	return &commonv1.Ref{Block: "artifact", Namespace: "blobs", Id: "a", Version: "sha", Fragment: "page=3"}
}

func TestListFromProto(t *testing.T) {
	got, err := ListFromProto(nil)
	require.NoError(t, err)
	assert.Nil(t, got)

	got, err = ListFromProto([]*commonv1.Ref{valid()})
	require.NoError(t, err)
	require.Equal(t, []Ref{{Block: "artifact", Namespace: "blobs", ID: "a", Version: "sha", Fragment: "page=3"}}, got)
	back := ListToProto(got)
	require.Len(t, back, 1)
	assert.Equal(t, got[0], FromProto(back[0]))

	for _, block := range []string{"artifact", "episodic", "graph", "kv", "semantic"} {
		r := valid()
		r.Block = block
		_, err := ListFromProto([]*commonv1.Ref{r})
		assert.NoError(t, err, block)
	}
}

func TestListFromProto_Refuses(t *testing.T) {
	many := make([]*commonv1.Ref, MaxRefs+1)
	for i := range many {
		many[i] = valid()
	}
	_, err := ListFromProto(many)
	assert.ErrorContains(t, err, "at most 16")
	_, err = ListFromProto(many[:MaxRefs])
	assert.NoError(t, err)

	for name, change := range map[string]func(*commonv1.Ref){
		"no block":        func(r *commonv1.Ref) { r.Block = "" },
		"unknown block":   func(r *commonv1.Ref) { r.Block = "lease" },
		"no namespace":    func(r *commonv1.Ref) { r.Namespace = "" },
		"no id":           func(r *commonv1.Ref) { r.Id = "" },
		"NUL in id":       func(r *commonv1.Ref) { r.Id = "a\x00b" },
		"NUL in fragment": func(r *commonv1.Ref) { r.Fragment = "\x00" },
	} {
		bad := valid()
		change(bad)
		_, err := ListFromProto([]*commonv1.Ref{valid(), bad})
		assert.ErrorContains(t, err, "derived_from[1]", name)
	}
	_, err = ListFromProto([]*commonv1.Ref{nil})
	assert.Error(t, err)
}

func TestNames_IgnoresVersionAndFragment(t *testing.T) {
	refs := []Ref{{Block: "artifact", Namespace: "blobs", ID: "a", Version: "1", Fragment: "page=1"}}
	assert.True(t, Names(refs, Ref{Block: "artifact", Namespace: "blobs", ID: "a", Version: "2"}))
	for _, other := range []Ref{
		{Block: "kv", Namespace: "blobs", ID: "a"},
		{Block: "artifact", Namespace: "other", ID: "a"},
		{Block: "artifact", Namespace: "blobs", ID: "b"},
	} {
		assert.False(t, Names(refs, other), "%+v", other)
	}
}

// Drivers persist and query this form.
func TestRefJSON(t *testing.T) {
	b, err := json.Marshal(Ref{Block: "kv", Namespace: "n", ID: "i"})
	require.NoError(t, err)
	assert.JSONEq(t, `{"block":"kv","namespace":"n","id":"i"}`, string(b))
}

func TestPageToken(t *testing.T) {
	for _, id := range []string{"", "a", "doc#r1#0", "ünï/+=\n"} {
		kind, got, err := ParsePageToken(PageToken('e', id))
		require.NoError(t, err)
		assert.Equal(t, byte('e'), kind)
		assert.Equal(t, id, got)
	}
	for _, bad := range []string{"", "not base64!", "="} {
		_, _, err := ParsePageToken(bad)
		assert.ErrorIs(t, err, ErrPageToken, "%q", bad)
	}
}

func TestPageSize(t *testing.T) {
	assert.Equal(t, DefaultPageSize, PageSize(0))
	assert.Equal(t, uint32(7), PageSize(7))
	assert.Equal(t, MaxPageSize, PageSize(1_000_000))
}
