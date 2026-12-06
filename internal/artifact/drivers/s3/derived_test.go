package s3

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/artifact"
	"github.com/vibed-project/mindD/internal/lineage"
)

func TestDerivedFromHeaderRoundTrip(t *testing.T) {
	refs := []lineage.Ref{
		{Block: "artifact", Namespace: "raw", ID: "scan-ü", Version: "v1", Fragment: "page=2"},
		{Block: "kv", Namespace: "cfg", ID: "k"},
	}
	enc, err := encodeDerivedFrom(refs)
	require.NoError(t, err)
	for _, c := range enc {
		assert.Less(t, c, rune(0x80), "a header value must be ASCII")
	}
	got, err := decodeDerivedFrom(enc)
	require.NoError(t, err)
	assert.Equal(t, refs, got)
}

// S3 caps an object's user metadata at 2 KiB, so references that cannot fit
// are refused rather than leaving a failed or truncated upload.
func TestDerivedFromTooLarge(t *testing.T) {
	var refs []lineage.Ref
	for i := 0; i < lineage.MaxRefs; i++ {
		refs = append(refs, lineage.Ref{Block: "artifact", Namespace: "raw", ID: fmt.Sprintf("%0100d", i)})
	}
	_, err := encodeDerivedFrom(refs)
	assert.ErrorIs(t, err, artifact.ErrDerivedFromTooLarge)

	// Sixteen references with ordinary ids fit.
	var small []lineage.Ref
	for i := 0; i < lineage.MaxRefs; i++ {
		small = append(small, lineage.Ref{Block: "artifact", Namespace: "raw", ID: fmt.Sprintf("doc-%02d", i)})
	}
	_, err = encodeDerivedFrom(small)
	assert.NoError(t, err)
}
