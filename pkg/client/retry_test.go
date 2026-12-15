package client

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	kvv1 "github.com/vibed-project/mindD/gen/mindd/kv/v1"
	"github.com/vibed-project/mindD/internal/interceptor"
)

// The retry list is written by hand because the client cannot import the
// sidecar. This keeps it equal to what the server classes as a read, so that a
// new RPC has to be placed on one side or the other.
// unmappedReads are reads the server runs without a policy mapping.
var unmappedReads = map[string]bool{"/mindd.admin.v1.Admin/WhoAmI": true}

func TestRetryListMatchesServerReads(t *testing.T) {
	listed := map[string]bool{}
	for service, methods := range readMethods {
		for _, m := range methods {
			full := "/" + service + "/" + m
			listed[full] = true
			write, mapped := interceptor.MethodWrites(full)
			assert.Truef(t, mapped || unmappedReads[full], "%s is retried but the server does not know it", full)
			assert.Falsef(t, write, "%s writes, so the client must not retry it", full)
		}
	}
	for _, full := range interceptor.MappedMethods() {
		if write, _ := interceptor.MethodWrites(full); !write {
			assert.Truef(t, listed[full], "%s is a read: add it to readMethods", full)
		}
	}
}

// flaky answers Unavailable until it has been called `failures` times.
type flaky struct {
	kvv1.UnimplementedKVServer
	failures int32
	calls    atomic.Int32
}

func (f *flaky) attempt() error {
	if f.calls.Add(1) <= f.failures {
		return status.Error(codes.Unavailable, "not yet")
	}
	return nil
}

func (f *flaky) Get(context.Context, *kvv1.GetRequest) (*kvv1.GetResponse, error) {
	return &kvv1.GetResponse{}, f.attempt()
}

func (f *flaky) Put(context.Context, *kvv1.PutRequest) (*kvv1.PutResponse, error) {
	return &kvv1.PutResponse{}, f.attempt()
}

func (f *flaky) Scan(_ *kvv1.ScanRequest, s kvv1.KV_ScanServer) error {
	if err := f.attempt(); err != nil {
		return err
	}
	return s.Send(&kvv1.KVItem{Key: "k"})
}

// brokenScan fails after it has sent an item.
type brokenScan struct{ flaky }

func (b *brokenScan) Scan(_ *kvv1.ScanRequest, s kvv1.KV_ScanServer) error {
	b.calls.Add(1)
	if err := s.Send(&kvv1.KVItem{Key: "k"}); err != nil {
		return err
	}
	return status.Error(codes.Unavailable, "connection lost")
}

func dialFake(t *testing.T, impl kvv1.KVServer, opts ...Option) *Client {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	kvv1.RegisterKVServer(srv, impl)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	opts = append(opts, WithInsecure(), WithDialOptions(grpc.WithContextDialer(
		func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) })))
	c, err := Dial(context.Background(), "passthrough:///bufnet", opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestRetries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	t.Run("unary read is retried", func(t *testing.T) {
		f := &flaky{failures: 2}
		_, err := dialFake(t, f).KV().Get(ctx, &kvv1.GetRequest{})
		assert.NoError(t, err)
		assert.EqualValues(t, 3, f.calls.Load())
	})
	t.Run("streaming read is retried", func(t *testing.T) {
		f := &flaky{failures: 2}
		var items int
		for _, err := range dialFake(t, f).ScanKV(ctx, &kvv1.ScanRequest{}) {
			require.NoError(t, err)
			items++
		}
		assert.Equal(t, 1, items)
		assert.EqualValues(t, 3, f.calls.Load())
	})
	t.Run("write is sent once", func(t *testing.T) {
		f := &flaky{failures: 2}
		_, err := dialFake(t, f).KV().Put(ctx, &kvv1.PutRequest{})
		assert.Equal(t, codes.Unavailable, status.Code(err))
		assert.EqualValues(t, 1, f.calls.Load())
	})
	t.Run("stream that already delivered is not restarted", func(t *testing.T) {
		b := &brokenScan{}
		var items int
		var last error
		for _, err := range dialFake(t, b).ScanKV(ctx, &kvv1.ScanRequest{}) {
			if err == nil {
				items++
			}
			last = err
		}
		assert.Equal(t, 1, items, "a retry would have repeated the item")
		assert.Equal(t, codes.Unavailable, status.Code(last))
		assert.EqualValues(t, 1, b.calls.Load())
	})
}

// slow never answers a Get, and sends a Scan item only after a delay.
type slow struct{ kvv1.UnimplementedKVServer }

func (slow) Get(ctx context.Context, _ *kvv1.GetRequest) (*kvv1.GetResponse, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (slow) Scan(_ *kvv1.ScanRequest, s kvv1.KV_ScanServer) error {
	time.Sleep(300 * time.Millisecond)
	return s.Send(&kvv1.KVItem{Key: "k"})
}

func TestDefaultTimeout(t *testing.T) {
	c := dialFake(t, slow{}, WithDefaultTimeout(100*time.Millisecond))

	_, err := c.KV().Get(context.Background(), &kvv1.GetRequest{})
	assert.Equal(t, codes.DeadlineExceeded, status.Code(err))

	t.Run("a caller's deadline wins", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
		defer cancel()
		start := time.Now()
		_, err := c.KV().Get(ctx, &kvv1.GetRequest{})
		assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
		assert.GreaterOrEqual(t, time.Since(start), 350*time.Millisecond)
	})
	t.Run("streams are not bounded", func(t *testing.T) {
		for _, err := range c.ScanKV(context.Background(), &kvv1.ScanRequest{}) {
			assert.NoError(t, err)
		}
	})
}
