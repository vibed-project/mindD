package semantic_test

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	commonv1 "github.com/vibed-project/mindD/gen/mindd/common/v1"
	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
	"github.com/vibed-project/mindD/internal/auth"
	"github.com/vibed-project/mindD/internal/lineage"
	"github.com/vibed-project/mindD/internal/semantic"
	memdrv "github.com/vibed-project/mindD/internal/semantic/drivers/memory"
	"github.com/vibed-project/mindD/internal/semantic/embedder"
)

const testDim = 64

func newTestServer(t *testing.T, cap *auth.Capability) semanticv1.SemanticClient {
	t.Helper()
	emb, err := embedder.NewFake(embedder.FakeOptions{Dimensions: testDim})
	require.NoError(t, err)
	drv, err := memdrv.New(memdrv.Options{Dimensions: testDim})
	require.NoError(t, err)

	reg := semantic.NewRegistry()
	require.NoError(t, reg.Bind("notes", semantic.BoundNamespace{Driver: drv, Embedder: emb}))
	t.Cleanup(func() { _ = reg.Close() })

	return serve(t, semantic.NewService(reg, false), cap)
}

type capStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s capStream) Context() context.Context { return s.ctx }

// serve runs svc behind a connection whose every call carries cap.
func serve(t *testing.T, svc *semantic.Service, cap *auth.Capability) semanticv1.SemanticClient {
	t.Helper()
	inject := func(ctx context.Context) context.Context {
		if cap == nil {
			return ctx
		}
		return auth.WithCapability(ctx, cap)
	}

	srv := grpc.NewServer(
		grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
			return h(inject(ctx), req)
		}),
		grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, h grpc.StreamHandler) error {
			return h(srv, capStream{ServerStream: ss, ctx: inject(ss.Context())})
		}),
	)
	semanticv1.RegisterSemanticServer(srv, svc)

	lis := bufconn.Listen(1 << 16)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.GracefulStop()
	})

	conn, err := grpc.NewClient("passthrough:bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return semanticv1.NewSemanticClient(conn)
}

func fullScope() *auth.Capability {
	return &auth.Capability{Scope: auth.Scope{
		Tenant:           "acme",
		NamespacePattern: []string{"semantic/notes"},
		AllowedOps:       []string{"*"},
	}}
}

func TestService_UpsertSearch_TextQuery(t *testing.T) {
	c := newTestServer(t, fullScope())
	ctx := context.Background()

	upsert, err := c.Upsert(ctx, &semanticv1.UpsertRequest{
		Namespace: "notes",
		Records: []*semanticv1.Record{
			{Id: "a", Content: "apple"},
			{Id: "b", Content: "banana"},
			{Content: "cherry"}, // server-assigned id
		},
	})
	require.NoError(t, err)
	require.Len(t, upsert.GetIds(), 3)
	assert.Equal(t, "a", upsert.GetIds()[0])
	assert.Equal(t, "b", upsert.GetIds()[1])
	assert.NotEmpty(t, upsert.GetIds()[2])

	// Querying with the exact same content should put that record at the top
	// with cosine ~ 1.
	res, err := c.Search(ctx, &semanticv1.SearchRequest{
		Namespace: "notes",
		QueryText: "apple",
		TopK:      3,
	})
	require.NoError(t, err)
	require.NotEmpty(t, res.GetHits())
	assert.Equal(t, "a", res.GetHits()[0].GetRecord().GetId())
	assert.InDelta(t, 1.0, res.GetHits()[0].GetScore(), 1e-3)
}

func TestService_Search_VectorQuery(t *testing.T) {
	c := newTestServer(t, fullScope())
	ctx := context.Background()

	// Direct vector record.
	vec := make([]float32, testDim)
	vec[0] = 1
	_, err := c.Upsert(ctx, &semanticv1.UpsertRequest{
		Namespace: "notes",
		Records:   []*semanticv1.Record{{Id: "v1", Vector: vec}},
	})
	require.NoError(t, err)

	res, err := c.Search(ctx, &semanticv1.SearchRequest{
		Namespace:   "notes",
		QueryVector: vec,
		TopK:        1,
	})
	require.NoError(t, err)
	require.Len(t, res.GetHits(), 1)
	assert.Equal(t, "v1", res.GetHits()[0].GetRecord().GetId())
}

func TestService_Search_BothQueriesIsError(t *testing.T) {
	c := newTestServer(t, fullScope())
	vec := make([]float32, testDim)
	vec[0] = 1
	_, err := c.Search(context.Background(), &semanticv1.SearchRequest{
		Namespace: "notes", QueryText: "x", QueryVector: vec,
	})
	require.Error(t, err)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestService_Search_FilterAndIncludes(t *testing.T) {
	c := newTestServer(t, fullScope())
	ctx := context.Background()
	_, err := c.Upsert(ctx, &semanticv1.UpsertRequest{
		Namespace: "notes",
		Records: []*semanticv1.Record{
			{Id: "a", Content: "apple", Metadata: map[string]string{"color": "red"}, Payload: []byte("p")},
			{Id: "b", Content: "apple", Metadata: map[string]string{"color": "green"}, Payload: []byte("q")},
		},
	})
	require.NoError(t, err)

	res, err := c.Search(ctx, &semanticv1.SearchRequest{
		Namespace:      "notes",
		QueryText:      "apple",
		Filter:         map[string]string{"color": "red"},
		IncludePayload: true,
	})
	require.NoError(t, err)
	require.Len(t, res.GetHits(), 1)
	assert.Equal(t, "a", res.GetHits()[0].GetRecord().GetId())
	assert.Equal(t, []byte("p"), res.GetHits()[0].GetRecord().GetPayload())
}

func TestService_Delete(t *testing.T) {
	c := newTestServer(t, fullScope())
	ctx := context.Background()
	_, _ = c.Upsert(ctx, &semanticv1.UpsertRequest{
		Namespace: "notes",
		Records:   []*semanticv1.Record{{Id: "a", Content: "apple"}},
	})
	del, err := c.Delete(ctx, &semanticv1.DeleteRequest{Namespace: "notes", Id: "a"})
	require.NoError(t, err)
	assert.True(t, del.GetExisted())

	del, _ = c.Delete(ctx, &semanticv1.DeleteRequest{Namespace: "notes", Id: "a"})
	assert.False(t, del.GetExisted())
}

func TestService_MissingCapability(t *testing.T) {
	c := newTestServer(t, nil)
	_, err := c.Search(context.Background(), &semanticv1.SearchRequest{Namespace: "notes", QueryText: "x"})
	require.Error(t, err)
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
}

func TestService_OpNotAllowed(t *testing.T) {
	cap := &auth.Capability{Scope: auth.Scope{
		Tenant:           "acme",
		NamespacePattern: []string{"semantic/notes"},
		AllowedOps:       []string{"semantic.search"},
	}}
	c := newTestServer(t, cap)
	_, err := c.Upsert(context.Background(), &semanticv1.UpsertRequest{
		Namespace: "notes",
		Records:   []*semanticv1.Record{{Content: "x"}},
	})
	require.Error(t, err)
	assert.Equal(t, codes.PermissionDenied, status.Code(err))
}

func TestService_Upsert_DimMismatch(t *testing.T) {
	c := newTestServer(t, fullScope())
	_, err := c.Upsert(context.Background(), &semanticv1.UpsertRequest{
		Namespace: "notes",
		Records:   []*semanticv1.Record{{Id: "a", Vector: []float32{1, 2, 3}}},
	})
	require.Error(t, err)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

// With isolation on, every read and the document-scoped Expire must be limited
// to the caller's tenant, even when ids and document ids collide.
func TestService_DocumentReads_TenantIsolation(t *testing.T) {
	emb, err := embedder.NewFake(embedder.FakeOptions{Dimensions: testDim})
	require.NoError(t, err)
	drv, err := memdrv.New(memdrv.Options{Dimensions: testDim})
	require.NoError(t, err)
	reg := semantic.NewRegistry()
	require.NoError(t, reg.Bind("notes", semantic.BoundNamespace{Driver: drv, Embedder: emb}))
	t.Cleanup(func() { _ = reg.Close() })
	svc := semantic.NewService(reg, true)

	tenant := func(name string) semanticv1.SemanticClient {
		cap := fullScope()
		cap.Scope.Tenant = name
		return serve(t, svc, cap)
	}
	acme, beta := tenant("acme"), tenant("beta")
	ctx := context.Background()
	source := &commonv1.Ref{Block: "artifact", Namespace: "blobs", Id: "same"}
	for name, c := range map[string]semanticv1.SemanticClient{"acme": acme, "beta": beta} {
		_, err := c.Upsert(ctx, &semanticv1.UpsertRequest{Namespace: "notes", Records: []*semanticv1.Record{
			{Id: "shared", DocId: "doc", Content: name, DerivedFrom: []*commonv1.Ref{source}},
			{Id: name + "-only", DocId: "doc", Content: name, DerivedFrom: []*commonv1.Ref{source}},
		}})
		require.NoError(t, err)
	}

	contents := func(c semanticv1.SemanticClient) map[string]string {
		stream, err := c.Scan(ctx, &semanticv1.ScanRequest{Namespace: "notes", DocId: "doc"})
		require.NoError(t, err)
		out := map[string]string{}
		for {
			r, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				return out
			}
			require.NoError(t, err)
			out[r.GetId()] = r.GetContent()
		}
	}

	got, err := acme.Get(ctx, &semanticv1.GetRequest{Namespace: "notes", Id: "shared"})
	require.NoError(t, err)
	assert.Equal(t, "acme", got.GetRecord().GetContent())
	got, err = acme.Get(ctx, &semanticv1.GetRequest{Namespace: "notes", Id: "beta-only", IncludeInvalidated: true})
	require.NoError(t, err)
	assert.False(t, got.GetFound())
	multi, err := acme.MultiGet(ctx, &semanticv1.MultiGetRequest{Namespace: "notes", Ids: []string{"shared", "beta-only"}})
	require.NoError(t, err)
	require.Len(t, multi.GetRecords(), 1)
	assert.Equal(t, "acme", multi.GetRecords()[0].GetContent())
	assert.Equal(t, map[string]string{"shared": "acme", "acme-only": "acme"}, contents(acme))
	listed, err := acme.ListDerived(ctx, &semanticv1.ListDerivedRequest{
		Namespace: "notes", Ref: source, IncludeRecords: true, IncludeInvalidated: true,
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"acme-only", "shared"}, listed.GetIds())
	for _, r := range listed.GetRecords() {
		assert.Equal(t, "acme", r.GetContent())
	}

	resp, err := acme.Expire(ctx, &semanticv1.ExpireRequest{
		Namespace: "notes", DocId: "doc", Action: semanticv1.ExpireAction_EXPIRE_ACTION_HARD_DELETE, MaxRows: 10,
	})
	require.NoError(t, err)
	assert.Equal(t, uint64(2), resp.GetAffected())
	assert.Equal(t, map[string]string{"shared": "beta", "beta-only": "beta"}, contents(beta))
}

func TestService_ListDerived(t *testing.T) {
	c := newTestServer(t, fullScope())
	ctx := context.Background()
	ref := &commonv1.Ref{Block: "artifact", Namespace: "blobs", Id: "report", Fragment: "page=1"}
	var recs []*semanticv1.Record
	for _, id := range []string{"c", "a", "e", "b", "d"} {
		recs = append(recs, &semanticv1.Record{Id: id, Content: id, DerivedFrom: []*commonv1.Ref{ref}})
	}
	recs = append(recs, &semanticv1.Record{Id: "unrelated", Content: "x"})
	_, err := c.Upsert(ctx, &semanticv1.UpsertRequest{Namespace: "notes", Records: recs})
	require.NoError(t, err)
	target := &commonv1.Ref{Block: "artifact", Namespace: "blobs", Id: "report"}

	// limit 5 matches exactly: no token may promise a page that is not there.
	for limit, wantPages := range map[uint32]int{0: 1, 1: 5, 2: 3, 4: 2, 5: 1, 6: 1} {
		for _, includeRecords := range []bool{false, true} {
			var ids []string
			token, pages := "", 0
			for {
				resp, err := c.ListDerived(ctx, &semanticv1.ListDerivedRequest{
					Namespace: "notes", Ref: target, Limit: limit, PageToken: token, IncludeRecords: includeRecords,
				})
				require.NoError(t, err)
				pages++
				require.LessOrEqual(t, pages, 10, "paging does not terminate")
				ids = append(ids, resp.GetIds()...)
				if includeRecords {
					require.Len(t, resp.GetRecords(), len(resp.GetIds()))
					for i, r := range resp.GetRecords() {
						assert.Equal(t, resp.GetIds()[i], r.GetId(), "records align with ids")
						require.Len(t, r.GetDerivedFrom(), 1)
						assert.Equal(t, "page=1", r.GetDerivedFrom()[0].GetFragment())
					}
				} else {
					assert.Empty(t, resp.GetRecords())
				}
				if token = resp.GetNextPageToken(); token == "" {
					break
				}
			}
			assert.Equal(t, []string{"a", "b", "c", "d", "e"}, ids, "limit %d", limit)
			assert.Equal(t, wantPages, pages, "limit %d", limit)
		}
	}

	for name, req := range map[string]*semanticv1.ListDerivedRequest{
		"no ref":          {Namespace: "notes"},
		"bad block":       {Namespace: "notes", Ref: &commonv1.Ref{Block: "lease", Namespace: "n", Id: "i"}},
		"bad token":       {Namespace: "notes", Ref: target, PageToken: "!"},
		"foreign section": {Namespace: "notes", Ref: target, PageToken: lineage.PageToken('n', "a")},
	} {
		_, err := c.ListDerived(ctx, req)
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "%s: %v", name, err)
	}
}

// The server caps a page whatever the caller asks for.
func TestService_ListDerived_Cap(t *testing.T) {
	c := newTestServer(t, fullScope())
	ctx := context.Background()
	ref := &commonv1.Ref{Block: "artifact", Namespace: "blobs", Id: "big"}
	recs := make([]*semanticv1.Record, lineage.MaxPageSize+1)
	for i := range recs {
		recs[i] = &semanticv1.Record{Content: "x", DerivedFrom: []*commonv1.Ref{ref}}
	}
	_, err := c.Upsert(ctx, &semanticv1.UpsertRequest{Namespace: "notes", Records: recs})
	require.NoError(t, err)
	for limit, want := range map[uint32]uint32{0: lineage.DefaultPageSize, 1_000_000: lineage.MaxPageSize} {
		resp, err := c.ListDerived(ctx, &semanticv1.ListDerivedRequest{Namespace: "notes", Ref: ref, Limit: limit})
		require.NoError(t, err)
		assert.Len(t, resp.GetIds(), int(want), "limit %d", limit)
		assert.NotEmpty(t, resp.GetNextPageToken())
	}
}
