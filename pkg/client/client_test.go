package client_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/durationpb"

	adminv1 "github.com/vibed-project/mindD/gen/mindd/admin/v1"
	artifactv1 "github.com/vibed-project/mindD/gen/mindd/artifact/v1"
	episodicv1 "github.com/vibed-project/mindD/gen/mindd/episodic/v1"
	graphv1 "github.com/vibed-project/mindD/gen/mindd/graph/v1"
	kvv1 "github.com/vibed-project/mindD/gen/mindd/kv/v1"
	leasev1 "github.com/vibed-project/mindD/gen/mindd/lease/v1"
	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
	"github.com/vibed-project/mindD/internal/admin"
	"github.com/vibed-project/mindD/internal/artifact"
	artifactmem "github.com/vibed-project/mindD/internal/artifact/drivers/memory"
	"github.com/vibed-project/mindD/internal/auth"
	"github.com/vibed-project/mindD/internal/config"
	"github.com/vibed-project/mindD/internal/episodic"
	episodicmem "github.com/vibed-project/mindD/internal/episodic/drivers/memory"
	"github.com/vibed-project/mindD/internal/graph"
	graphmem "github.com/vibed-project/mindD/internal/graph/drivers/memory"
	"github.com/vibed-project/mindD/internal/kv"
	kvmem "github.com/vibed-project/mindD/internal/kv/drivers/memory"
	"github.com/vibed-project/mindD/internal/lease"
	leasemem "github.com/vibed-project/mindD/internal/lease/drivers/memory"
	"github.com/vibed-project/mindD/internal/obs"
	"github.com/vibed-project/mindD/internal/semantic"
	semanticmem "github.com/vibed-project/mindD/internal/semantic/drivers/memory"
	"github.com/vibed-project/mindD/internal/semantic/embedder"
	"github.com/vibed-project/mindD/internal/server"
	"github.com/vibed-project/mindD/pkg/client"
)

// sidecar is a mindd serving all six blocks from memory drivers.
type sidecar struct {
	t        *testing.T
	deps     server.Deps
	mint     func(ops ...string) string
	fullAuth string
}

func newDeps(t *testing.T) (server.Deps, func(ops ...string) string) {
	t.Helper()
	secret, public, err := auth.GeneratePASETOKeyPair()
	require.NoError(t, err)
	verifier, err := auth.NewPASETOVerifier(config.PASETOConfig{PublicKeyHex: public})
	require.NoError(t, err)
	logs, err := obs.NewLogger(config.LoggingConfig{Level: "error", Format: "json"})
	require.NoError(t, err)

	kvReg := kv.NewRegistry()
	require.NoError(t, kvReg.Bind("ns", kvmem.New(kvmem.Options{SweeperInterval: -1})))
	epReg := episodic.NewRegistry()
	require.NoError(t, epReg.Bind("ns", episodicmem.New(episodicmem.Options{})))
	emb, err := embedder.NewFake(embedder.FakeOptions{Dimensions: 16})
	require.NoError(t, err)
	semDriver, err := semanticmem.New(semanticmem.Options{Dimensions: 16})
	require.NoError(t, err)
	semReg := semantic.NewRegistry()
	require.NoError(t, semReg.Bind("ns", semantic.BoundNamespace{Driver: semDriver, Embedder: emb}))
	artReg := artifact.NewRegistry()
	require.NoError(t, artReg.Bind("ns", artifactmem.New(artifactmem.Options{})))
	leaseReg := lease.NewRegistry()
	require.NoError(t, leaseReg.Bind("ns", leasemem.New(leasemem.Options{PollInterval: 10 * time.Millisecond})))
	graphReg := graph.NewRegistry()
	require.NoError(t, graphReg.Bind("ns", graphmem.New(graphmem.Options{})))
	t.Cleanup(func() {
		_ = kvReg.Close()
		_ = epReg.Close()
		_ = semReg.Close()
		_ = artReg.Close()
		_ = leaseReg.Close()
		_ = graphReg.Close()
	})

	mint := func(ops ...string) string {
		tok, err := auth.IssuePASETO(secret, auth.Scope{
			Tenant: "acme", NamespacePattern: []string{"*"}, AllowedOps: ops,
		}, time.Minute, "")
		require.NoError(t, err)
		return tok
	}
	return server.Deps{
		Logger: logs.Logger, Verifier: verifier,
		KV: kvReg, Episodic: epReg, Semantic: semReg, Artifact: artReg, Lease: leaseReg, Graph: graphReg,
		Admin: admin.NewService(&config.Config{}, nil, nil, "test", "none"),
	}, mint
}

func newSidecar(t *testing.T) *sidecar {
	t.Helper()
	deps, mint := newDeps(t)
	return &sidecar{t: t, deps: deps, mint: mint, fullAuth: mint("*")}
}

// dial starts the sidecar on an in-memory listener and returns a client for it.
func (s *sidecar) dial(opts ...client.Option) *client.Client {
	s.t.Helper()
	srv, err := server.New(config.ServerConfig{ShutdownTimeout: time.Second}, s.deps)
	require.NoError(s.t, err)
	lis := bufconn.Listen(1 << 20)
	served := srv.ServeListener(lis)
	s.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		<-served
	})
	opts = append([]client.Option{
		client.WithInsecure(),
		client.WithDialOptions(grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		})),
	}, opts...)
	c, err := client.Dial(context.Background(), "passthrough:///bufnet", opts...)
	require.NoError(s.t, err)
	s.t.Cleanup(func() { _ = c.Close() })
	return c
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestAccessorsReachEveryService(t *testing.T) {
	s := newSidecar(t)
	c := s.dial(client.WithToken(s.fullAuth))
	ctx := testContext(t)

	_, err := c.KV().Put(ctx, &kvv1.PutRequest{Namespace: "ns", Key: "k", Value: []byte("v")})
	require.NoError(t, err)
	_, err = c.Episodic().Append(ctx, &episodicv1.AppendRequest{Namespace: "ns", Type: "message"})
	require.NoError(t, err)
	_, err = c.Semantic().Upsert(ctx, &semanticv1.UpsertRequest{
		Namespace: "ns", Records: []*semanticv1.Record{{Content: "hello"}},
	})
	require.NoError(t, err)
	_, err = c.Artifact().Stat(ctx, &artifactv1.StatRequest{Namespace: "ns", Id: "absent"})
	require.NoError(t, err)
	_, err = c.Lease().Acquire(ctx, &leasev1.AcquireRequest{Namespace: "ns", Key: "k", Ttl: durationpb.New(time.Minute)})
	require.NoError(t, err)
	_, err = c.Graph().UpsertNodes(ctx, &graphv1.UpsertNodesRequest{
		Namespace: "ns", Nodes: []*graphv1.Node{{Id: "a"}},
	})
	require.NoError(t, err)
	_, err = c.Admin().ListNamespaces(ctx, &adminv1.ListNamespacesRequest{})
	require.NoError(t, err)
}

func TestCredentials(t *testing.T) {
	s := newSidecar(t)
	readOnly := s.mint("kv.get")
	full := s.fullAuth
	put := func(ctx context.Context, c *client.Client) codes.Code {
		_, err := c.KV().Put(ctx, &kvv1.PutRequest{Namespace: "ns", Key: "k", Value: []byte("v")})
		return status.Code(err)
	}
	// A stream reports its status on the first Recv, or already when opening.
	scan := func(ctx context.Context, c *client.Client) codes.Code {
		for _, err := range c.ScanKV(ctx, &kvv1.ScanRequest{Namespace: "ns"}) {
			return status.Code(err)
		}
		return codes.OK
	}
	withSource := s.dial(client.WithToken(full))
	withoutSource := s.dial()
	ctx := testContext(t)

	t.Run("source token is sent on unary and streaming calls", func(t *testing.T) {
		assert.Equal(t, codes.OK, put(ctx, withSource))
		assert.Equal(t, codes.OK, scan(ctx, withSource))
	})
	t.Run("per-call token wins over the source", func(t *testing.T) {
		narrow := client.WithCallToken(ctx, readOnly)
		assert.Equal(t, codes.PermissionDenied, put(narrow, withSource))
		assert.Equal(t, codes.PermissionDenied, scan(narrow, withSource))
	})
	t.Run("empty per-call token never falls back to the source", func(t *testing.T) {
		for _, empty := range []string{"", "   "} {
			none := client.WithCallToken(ctx, empty)
			assert.Equal(t, codes.Unauthenticated, put(none, withSource))
			assert.Equal(t, codes.Unauthenticated, scan(none, withSource))
		}
	})
	t.Run("source replaces a capability header set by hand", func(t *testing.T) {
		manual := metadata.AppendToOutgoingContext(ctx, "x-mindd-capability", "Bearer "+readOnly)
		assert.Equal(t, codes.OK, put(manual, withSource))
	})
	t.Run("other outgoing metadata is kept and the caller's is not mutated", func(t *testing.T) {
		parent := metadata.AppendToOutgoingContext(ctx, "x-request-id", "1")
		assert.Equal(t, codes.OK, put(parent, withSource))
		md, _ := metadata.FromOutgoingContext(parent)
		assert.Equal(t, metadata.Pairs("x-request-id", "1"), md)
	})
	t.Run("client without a source needs a per-call token", func(t *testing.T) {
		assert.Equal(t, codes.Unauthenticated, put(ctx, withoutSource))
		assert.Equal(t, codes.OK, put(client.WithCallToken(ctx, full), withoutSource))
	})
	t.Run("client without a source reaches public methods", func(t *testing.T) {
		var conn *grpc.ClientConn
		probe := s.dial(client.WithDialOptions(grpc.WithChainUnaryInterceptor(
			func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				conn = cc
				return invoker(ctx, method, req, reply, cc, opts...)
			})))
		_ = put(ctx, probe) // captures the connection
		require.NotNil(t, conn)
		_, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
		assert.NoError(t, err)
	})
	t.Run("failing source fails the call", func(t *testing.T) {
		broken := s.dial(client.WithTokenSource(client.FileToken(filepath.Join(t.TempDir(), "missing"))))
		assert.Equal(t, codes.Unauthenticated, put(ctx, broken))
		assert.Equal(t, codes.Unauthenticated, scan(ctx, broken))
	})
}

func TestFileTokenRereadsOnRotation(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) string {
		p := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(p, []byte(content), 0o600))
		return p
	}
	// Kubernetes rotates a projected secret by repointing a symlink. Both files
	// have the same size and modification time, so only identity tells them
	// apart.
	first, second := write("v1", "token-1\n"), write("v2", "token-2\n")
	stamp := time.Now().Add(-time.Hour)
	require.NoError(t, os.Chtimes(first, stamp, stamp))
	require.NoError(t, os.Chtimes(second, stamp, stamp))
	link := filepath.Join(dir, "token")
	require.NoError(t, os.Symlink(first, link))

	src := client.FileToken(link)
	read := func() (string, error) { return src.Token(context.Background()) }
	got, err := read()
	require.NoError(t, err)
	assert.Equal(t, "token-1", got)

	require.NoError(t, os.Remove(link))
	require.NoError(t, os.Symlink(second, link))
	got, err = read()
	require.NoError(t, err)
	assert.Equal(t, "token-2", got)

	// An in-place rewrite.
	require.NoError(t, os.WriteFile(second, []byte("a-longer-token"), 0o600))
	got, err = read()
	require.NoError(t, err)
	assert.Equal(t, "a-longer-token", got)

	require.NoError(t, os.WriteFile(second, []byte(" \n"), 0o600))
	_, err = read()
	assert.ErrorContains(t, err, "empty")

	require.NoError(t, os.Remove(link))
	_, err = read()
	assert.Error(t, err, "a removed token must not be served from the cache")
}

func TestStaticAndEnvTokens(t *testing.T) {
	ctx := context.Background()
	got, err := client.StaticToken("abc").Token(ctx)
	require.NoError(t, err)
	assert.Equal(t, "abc", got)
	_, err = client.StaticToken("").Token(ctx)
	assert.Error(t, err)

	t.Setenv("MINDD_TEST_TOKEN", " first ")
	src := client.EnvToken("MINDD_TEST_TOKEN")
	got, err = src.Token(ctx)
	require.NoError(t, err)
	assert.Equal(t, "first", got)
	t.Setenv("MINDD_TEST_TOKEN", "second")
	got, err = src.Token(ctx)
	require.NoError(t, err)
	assert.Equal(t, "second", got)
	t.Setenv("MINDD_TEST_TOKEN", "")
	_, err = src.Token(ctx)
	assert.ErrorContains(t, err, "MINDD_TEST_TOKEN")
}

func TestArtifactHelpers(t *testing.T) {
	s := newSidecar(t)
	c := s.dial(client.WithToken(s.fullAuth))
	ctx := testContext(t)

	stored := func(id string) bool {
		resp, err := c.Artifact().Stat(ctx, &artifactv1.StatRequest{Namespace: "ns", Id: id})
		require.NoError(t, err)
		return resp.GetFound()
	}

	for name, size := range map[string]int{"empty": 0, "small": 5, "multi-chunk": 5<<20 + 17} {
		t.Run("round trip "+name, func(t *testing.T) {
			data := make([]byte, size)
			_, _ = rand.Read(data)
			// HalfReader makes short reads, which the upload must tolerate.
			ref, err := c.PutArtifact(ctx, &artifactv1.PutInit{Namespace: "ns", Id: name, ContentType: "x/y"},
				iotest.HalfReader(bytes.NewReader(data)))
			require.NoError(t, err)
			assert.EqualValues(t, size, ref.GetSize())

			meta, r, err := c.OpenArtifact(ctx, "ns", name)
			require.NoError(t, err)
			defer func() { _ = r.Close() }()
			assert.Equal(t, "x/y", meta.GetContentType())
			got, err := io.ReadAll(r)
			require.NoError(t, err)
			assert.True(t, bytes.Equal(data, got), "content differs")
		})
	}

	t.Run("reader that returns data together with EOF", func(t *testing.T) {
		_, err := c.PutArtifact(ctx, &artifactv1.PutInit{Namespace: "ns", Id: "data-eof"},
			iotest.DataErrReader(bytes.NewReader([]byte("abc"))))
		require.NoError(t, err)
		_, r, err := c.OpenArtifact(ctx, "ns", "data-eof")
		require.NoError(t, err)
		defer func() { _ = r.Close() }()
		assert.NoError(t, iotest.TestReader(r, []byte("abc")))
	})

	t.Run("failed read stores nothing", func(t *testing.T) {
		boom := errors.New("disk on fire")
		partial := io.MultiReader(bytes.NewReader(make([]byte, 1<<20)), iotest.ErrReader(boom))
		_, err := c.PutArtifact(ctx, &artifactv1.PutInit{Namespace: "ns", Id: "truncated"}, partial)
		require.ErrorIs(t, err, boom)
		assert.Never(t, func() bool { return stored("truncated") }, 500*time.Millisecond, 20*time.Millisecond,
			"a truncated artifact was committed")
	})

	t.Run("server rejection is reported, not EOF", func(t *testing.T) {
		_, err := c.PutArtifact(ctx, &artifactv1.PutInit{Namespace: "no-such-namespace", Id: "x"},
			bytes.NewReader(make([]byte, 4<<20)))
		assert.Equal(t, codes.NotFound, status.Code(err), "%v", err)
	})

	t.Run("missing artifact fails at open", func(t *testing.T) {
		_, _, err := c.OpenArtifact(ctx, "ns", "absent")
		assert.Equal(t, codes.NotFound, status.Code(err), "%v", err)
	})

	t.Run("closed reader returns an error", func(t *testing.T) {
		_, r, err := c.OpenArtifact(ctx, "ns", "multi-chunk")
		require.NoError(t, err)
		require.NoError(t, r.Close())
		_, err = r.Read(make([]byte, 1))
		require.Error(t, err)
		assert.NotErrorIs(t, err, io.EOF, "a closed reader must not look complete")
		assert.NoError(t, r.Close())
	})

	t.Run("list", func(t *testing.T) {
		var ids []string
		for meta, err := range c.ListArtifacts(ctx, &artifactv1.ListRequest{Namespace: "ns"}) {
			require.NoError(t, err)
			ids = append(ids, meta.GetId())
		}
		assert.Equal(t, []string{"data-eof", "empty", "multi-chunk", "small"}, ids)
	})
}

func TestStreamIterators(t *testing.T) {
	s := newSidecar(t)
	ended := make(chan string, 16)
	c := s.dial(client.WithToken(s.fullAuth), client.WithDialOptions(grpc.WithChainStreamInterceptor(
		func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			context.AfterFunc(ctx, func() { ended <- method })
			return streamer(ctx, desc, cc, method, opts...)
		})))
	ctx := testContext(t)

	for _, k := range []string{"a", "b", "c"} {
		_, err := c.KV().Put(ctx, &kvv1.PutRequest{Namespace: "ns", Key: k, Value: []byte(k)})
		require.NoError(t, err)
		_, err = c.Episodic().Append(ctx, &episodicv1.AppendRequest{Namespace: "ns", Type: k})
		require.NoError(t, err)
	}

	var keys []string
	for item, err := range c.ScanKV(ctx, &kvv1.ScanRequest{Namespace: "ns"}) {
		require.NoError(t, err)
		keys = append(keys, item.GetKey())
	}
	assert.Equal(t, []string{"a", "b", "c"}, keys)
	assert.Equal(t, kvv1.KV_Scan_FullMethodName, <-ended)

	var types []string
	for ev, err := range c.RangeEvents(ctx, &episodicv1.RangeRequest{Namespace: "ns"}) {
		require.NoError(t, err)
		types = append(types, ev.GetType())
	}
	assert.Equal(t, []string{"a", "b", "c"}, types)
	assert.Equal(t, episodicv1.Episodic_Range_FullMethodName, <-ended)

	for _, id := range []string{"b", "a"} {
		_, err := c.Semantic().Upsert(ctx, &semanticv1.UpsertRequest{
			Namespace: "ns", Records: []*semanticv1.Record{{Id: id, Content: id}},
		})
		require.NoError(t, err)
	}
	var recordIDs []string
	for r, err := range c.ScanRecords(ctx, &semanticv1.ScanRequest{Namespace: "ns"}) {
		require.NoError(t, err)
		recordIDs = append(recordIDs, r.GetId())
	}
	assert.Equal(t, []string{"a", "b"}, recordIDs)
	assert.Equal(t, semanticv1.Semantic_Scan_FullMethodName, <-ended)

	// Tail never ends by itself, so leaving the loop must cancel it.
	seen := 0
	for _, err := range c.TailEvents(ctx, &episodicv1.TailRequest{Namespace: "ns", IncludeHistorical: true}) {
		require.NoError(t, err)
		if seen++; seen == 2 {
			break
		}
	}
	select {
	case method := <-ended:
		assert.Equal(t, episodicv1.Episodic_Tail_FullMethodName, method)
	case <-time.After(2 * time.Second):
		t.Fatal("leaving the loop did not cancel the Tail")
	}

	// An error is yielded once and ends the sequence.
	yields := 0
	for item, err := range c.ScanKV(ctx, &kvv1.ScanRequest{Namespace: "no-such-namespace"}) {
		yields++
		assert.Nil(t, item)
		assert.Equal(t, codes.NotFound, status.Code(err))
	}
	assert.Equal(t, 1, yields)
}
