package edge

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	adminv1 "github.com/vibed-project/mindD/gen/mindd/admin/v1"
)

// fakeAdmin answers WhoAmI from a table of tokens and counts the calls.
type fakeAdmin struct {
	calls  atomic.Int32
	expiry map[string]time.Time
	err    error
}

func (f *fakeAdmin) WhoAmI(_ context.Context, tok string) (*adminv1.WhoAmIResponse, error) {
	f.calls.Add(1)
	if f.err != nil {
		return nil, f.err
	}
	exp, ok := f.expiry[tok]
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "invalid token: bad signature")
	}
	return &adminv1.WhoAmIResponse{Subject: "sub-" + tok, ExpiresAt: timestamppb.New(exp)}, nil
}

func TestCheck(t *testing.T) {
	clock := time.Unix(1_000_000, 0)
	f := &fakeAdmin{expiry: map[string]time.Time{"long": clock.Add(time.Hour), "short": clock.Add(10 * time.Second)}}
	var results []string
	c := &Checker{WhoAmI: f.WhoAmI, Recorder: func(r string) { results = append(results, r) }, now: func() time.Time { return clock }}
	ctx := context.Background()

	me, err := c.Check(ctx, "long")
	require.NoError(t, err)
	assert.Equal(t, "sub-long", me.GetSubject())
	_, err = c.Check(ctx, "long")
	require.NoError(t, err)
	assert.EqualValues(t, 1, f.calls.Load(), "the second check is answered from the cache")

	clock = clock.Add(TTL)
	_, err = c.Check(ctx, "long")
	require.NoError(t, err)
	assert.EqualValues(t, 2, f.calls.Load(), "asked again after TTL")

	f.calls.Store(0)

	for range 2 {
		_, err = c.Check(ctx, "forged")
		assert.Equal(t, codes.Unauthenticated, status.Code(err))
		assert.Contains(t, err.Error(), "bad signature")
	}
	assert.EqualValues(t, 2, f.calls.Load(), "a refusal is not cached")

	_, err = c.Check(ctx, "")
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
	assert.Equal(t, []string{ResultVerified, ResultCached, ResultVerified, ResultRejected, ResultRejected}, results)
}

func TestCheck_ExpiryBeforeTTL(t *testing.T) {
	clock := time.Unix(1_000_000, 0)
	f := &fakeAdmin{expiry: map[string]time.Time{"t": clock.Add(10 * time.Second)}}
	c := &Checker{WhoAmI: f.WhoAmI, now: func() time.Time { return clock }}
	_, err := c.Check(context.Background(), "t")
	require.NoError(t, err)
	clock = clock.Add(10 * time.Second)
	_, _ = c.Check(context.Background(), "t")
	assert.EqualValues(t, 2, f.calls.Load(), "the cache entry ends at the token's expiry, not at TTL")
}

func TestCheck_MinddUnreachableOrOld(t *testing.T) {
	f := &fakeAdmin{err: status.Error(codes.Unavailable, "connection refused")}
	c := &Checker{WhoAmI: f.WhoAmI}
	for range 2 {
		_, err := c.Check(context.Background(), "t")
		assert.Equal(t, codes.Unavailable, status.Code(err))
	}
	assert.EqualValues(t, 2, f.calls.Load(), "a failed check is not cached")

	f = &fakeAdmin{err: status.Error(codes.Unimplemented, "unknown method WhoAmI")}
	c = &Checker{WhoAmI: f.WhoAmI}
	me, err := c.Check(context.Background(), "t")
	require.NoError(t, err, "a server without WhoAmI leaves the check to mindd's reads")
	assert.Nil(t, me)
	_, err = c.Check(context.Background(), "t")
	require.NoError(t, err)
	assert.EqualValues(t, 1, f.calls.Load())
}

func TestCheck_CacheIsBounded(t *testing.T) {
	far := time.Now().Add(time.Hour)
	f := &fakeAdmin{expiry: map[string]time.Time{}}
	for i := range MaxEntries + 50 {
		f.expiry[string(rune(i+1))] = far
	}
	c := &Checker{WhoAmI: f.WhoAmI}
	for tok := range f.expiry {
		_, err := c.Check(context.Background(), tok)
		require.NoError(t, err)
	}
	assert.LessOrEqual(t, len(c.cache), MaxEntries)
}
