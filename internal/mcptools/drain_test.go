package mcptools

import (
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	episodicv1 "github.com/vibed-project/mindD/gen/mindd/episodic/v1"
)

// stream replays events, then ends with err.
func stream(err error, events ...*episodicv1.Event) func() (*episodicv1.Event, error) {
	return func() (*episodicv1.Event, error) {
		if len(events) == 0 {
			return nil, err
		}
		ev := events[0]
		events = events[1:]
		return ev, nil
	}
}

func TestDrain(t *testing.T) {
	got, err := drain(stream(io.EOF, &episodicv1.Event{Cursor: 1, Type: "a"}, &episodicv1.Event{Cursor: 2, Type: "b", Payload: []byte("x")}))
	require.NoError(t, err)
	assert.Equal(t, []Event{{Cursor: 1, Type: "a"}, {Cursor: 2, Type: "b", Payload: "x"}}, got)

	got, err = drain(stream(io.EOF))
	require.NoError(t, err)
	assert.NotNil(t, got)
	assert.Empty(t, got)

	// An error after some events fails the call: it used to return the
	// events read so far as if they were the whole range.
	_, err = drain(stream(status.Error(codes.Unavailable, "connection reset"), &episodicv1.Event{Cursor: 1}))
	assert.Equal(t, codes.Unavailable, status.Code(err))
}
