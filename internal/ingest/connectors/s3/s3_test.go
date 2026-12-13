//go:build integration

package s3_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
	"github.com/vibed-project/mindD/internal/ingest"
	_ "github.com/vibed-project/mindD/internal/ingest/builtin"
	"github.com/vibed-project/mindD/internal/ingest/connectors/s3"
	"github.com/vibed-project/mindD/internal/s3compat"
	"github.com/vibed-project/mindD/internal/testenv"
)

// As in the artifact driver's tests: SeaweedFS, which does not check the keys
// when started without an identities config, so they only exercise signing.
// MINDD_TEST_S3_ENDPOINT (host:port, plain HTTP) uses a running store instead.
const (
	seaweedImage = "chrislusf/seaweedfs:4.55"
	accessKey    = "mindd"
	secretKey    = "mindd-secret"
	endpointEnv  = "MINDD_TEST_S3_ENDPOINT"
)

var bucketSeq atomic.Int64

type store struct {
	endpoint, bucket string
	admin            *awss3.Client
}

func newStore(t *testing.T) *store {
	t.Helper()
	ctx := context.Background()
	endpoint := os.Getenv(endpointEnv)
	if endpoint == "" {
		c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
			ContainerRequest: testcontainers.ContainerRequest{
				Image:        seaweedImage,
				Cmd:          []string{"server", "-s3", "-dir=/data", "-volume.max=200", "-master.volumeSizeLimitMB=16"},
				ExposedPorts: []string{"8333/tcp"},
				WaitingFor:   wait.ForListeningPort("8333/tcp").WithStartupTimeout(2 * time.Minute),
			},
			Started: true,
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = c.Terminate(ctx) })
		host, err := c.Host(ctx)
		require.NoError(t, err)
		port, err := c.MappedPort(ctx, "8333/tcp")
		require.NoError(t, err)
		endpoint = fmt.Sprintf("%s:%s", host, port.Port())
	}
	bucket := fmt.Sprintf("ingest-%d-%d", time.Now().UnixNano(), bucketSeq.Add(1))
	admin, err := s3compat.NewClient(ctx, s3compat.Config{
		Endpoint: endpoint, Bucket: bucket, PathStyle: true,
		Credentials: credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
	})
	require.NoError(t, err)
	s := &store{endpoint: endpoint, bucket: bucket, admin: admin}
	// SeaweedFS opens its port before it can store anything.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		_, err := admin.HeadBucket(ctx, &awss3.HeadBucketInput{Bucket: aws.String(bucket)})
		if s3compat.IsNotFound(err) {
			_, err = admin.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String(bucket)})
		}
		if !assert.NoError(c, err) {
			return
		}
		s.put(c, ".probe", "ok")
		_, err = admin.DeleteObject(ctx, &awss3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(".probe")})
		assert.NoError(c, err)
	}, 90*time.Second, 500*time.Millisecond)
	t.Setenv("TEST_S3_ACCESS", accessKey)
	t.Setenv("TEST_S3_SECRET", secretKey)
	return s
}

func (s *store) put(t require.TestingT, key, body string) {
	_, err := s.admin.PutObject(context.Background(), &awss3.PutObjectInput{
		Bucket: aws.String(s.bucket), Key: aws.String(key),
		Body: bytes.NewReader([]byte(body)), ContentLength: aws.Int64(int64(len(body))),
	})
	require.NoError(t, err)
}

func (s *store) remove(t *testing.T, key string) {
	_, err := s.admin.DeleteObject(context.Background(), &awss3.DeleteObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key)})
	require.NoError(t, err)
}

func (s *store) options(prefix string) map[string]any {
	return map[string]any{
		"endpoint": s.endpoint, "bucket": s.bucket, "prefix": prefix, "secure": false,
		"access_key_env": "TEST_S3_ACCESS", "secret_key_env": "TEST_S3_SECRET",
		"exclude": []any{"drafts"},
	}
}

func connector(t *testing.T, s *store, prefix string) ingest.Connector {
	t.Helper()
	var o s3.Options
	require.NoError(t, ingest.DecodeOptions(s.options(prefix), &o))
	c, err := s3.New(context.Background(), o)
	require.NoError(t, err)
	return c
}

func list(t *testing.T, c ingest.Connector, cursor string, stopAfter int) ([]ingest.Item, string) {
	t.Helper()
	var out []ingest.Item
	next, err := c.Discover(context.Background(), cursor, func(it ingest.Item) error {
		if stopAfter > 0 && len(out) == stopAfter {
			return ingest.ErrStopDiscovery
		}
		out = append(out, it)
		return nil
	})
	require.NoError(t, err)
	return out, next
}

func TestConnector(t *testing.T) {
	s := newStore(t)
	for _, k := range []string{"hb/b.md", "hb/a-c.md", "hb/a/x.md", "hb/drafts/d.md", "hb/logo.png", "hb/.hidden.md", "other/o.md"} {
		s.put(t, k, "body of "+k)
	}
	c := connector(t, s, "hb/")

	items, next := list(t, c, "", 0)
	var keys []string
	for _, it := range items {
		keys = append(keys, it.ID)
	}
	assert.Equal(t, []string{"hb/a-c.md", "hb/a/x.md", "hb/b.md"}, keys, "key order; prefix, exclude, hidden and type filters")
	assert.Empty(t, next)
	it := items[0]
	assert.Equal(t, "s3://"+s.bucket+"/hb/a-c.md", it.URI)
	assert.Equal(t, "text/markdown", it.ContentType)
	assert.NotEmpty(t, it.Rev)
	assert.NotContains(t, it.Rev, `"`)

	page, next := list(t, c, "", 2)
	assert.Len(t, page, 2)
	assert.Equal(t, "hb/a/x.md", next)
	page, next = list(t, c, next, 2)
	require.Len(t, page, 1)
	assert.Equal(t, "hb/b.md", page[0].ID)
	assert.Empty(t, next)

	rc, err := c.Fetch(context.Background(), it)
	require.NoError(t, err)
	b, _ := io.ReadAll(rc)
	_ = rc.Close()
	assert.Equal(t, "body of hb/a-c.md", string(b))

	s.put(t, "hb/a-c.md", "rewritten")
	_, err = c.Fetch(context.Background(), it)
	require.ErrorContains(t, err, "changed since it was listed")
}

func TestNew_Errors(t *testing.T) {
	s := newStore(t)
	o := s3.Options{Endpoint: s.endpoint, Bucket: "no-such-bucket-" + s.bucket, Secure: new(bool)}
	_, err := s3.New(context.Background(), o)
	assert.ErrorContains(t, err, "does not exist")
	_, err = s3.New(context.Background(), s3.Options{Endpoint: "http://" + s.endpoint, Bucket: s.bucket})
	assert.ErrorContains(t, err, "without a scheme")
	_, err = s3.New(context.Background(), s3.Options{Endpoint: s.endpoint, Bucket: s.bucket, AccessKeyEnv: "UNSET_FOR_TEST", SecretKeyEnv: "UNSET_FOR_TEST"})
	assert.ErrorContains(t, err, "UNSET_FOR_TEST is empty or not set")
}

// The M1-10 acceptance: a bucket of Markdown is searchable, every hit names its
// source document and place, and a removed object leaves the index.
func TestBucketIsSearchable(t *testing.T) {
	s := newStore(t)
	s.put(t, "docs/intro.md", "# Intro\n\nThe sidecar keeps agent memory.\n")
	s.put(t, "docs/ops/backup.md", "# Backup\n\n## Postgres\n\nUse pg_dump nightly.\n")

	srv := testenv.New(t)
	eng, err := (&ingest.Service{Client: srv.Client(testenv.IngestScope())}).Engine(context.Background(), ingest.Spec{
		Config: ingest.Config{
			Source: "bucket", Artifact: testenv.Artifact, Semantic: testenv.Semantic,
			State: testenv.State, Lease: testenv.Lease, Audit: testenv.Audit, LeaseTTL: time.Second,
		},
		Connector: s3.Name, ConnectorOptions: s.options("docs/"), Pipeline: "text",
	})
	require.NoError(t, err)
	res, err := eng.Sync(context.Background(), ingest.SyncOptions{})
	require.NoError(t, err)
	assert.Equal(t, 2, res.Indexed)

	reader := srv.Client(testenv.AdminScope())
	find := func(text string) *semanticv1.Record {
		resp, err := reader.Semantic().Search(context.Background(), &semanticv1.SearchRequest{Namespace: testenv.Semantic, QueryText: text, TopK: 1})
		require.NoError(t, err)
		if len(resp.GetHits()) == 0 || resp.GetHits()[0].GetRecord().GetContent() != text {
			return nil
		}
		return resp.GetHits()[0].GetRecord()
	}
	hit := find("## Postgres\n\nUse pg_dump nightly.")
	require.NotNil(t, hit)
	assert.Equal(t, "s3://"+s.bucket+"/docs/ops/backup.md", hit.GetUri())
	assert.Equal(t, "Backup > Postgres", hit.GetMetadata()["heading_path"])
	assert.Equal(t, "lines=3-5", hit.GetDerivedFrom()[0].GetFragment())

	s.remove(t, "docs/intro.md")
	res, err = eng.Sync(context.Background(), ingest.SyncOptions{})
	require.NoError(t, err)
	assert.Equal(t, 1, res.Deleted)
	assert.Nil(t, find("# Intro\n\nThe sidecar keeps agent memory."))
	assert.NotNil(t, find("## Postgres\n\nUse pg_dump nightly."))
}

// A cancelled context stops the listing with the context's error.
func TestDiscover_Cancelled(t *testing.T) {
	s := newStore(t)
	s.put(t, "hb/a.md", "a")
	c := connector(t, s, "hb/")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := c.Discover(ctx, "", func(ingest.Item) error { return nil })
	assert.ErrorIs(t, err, context.Canceled)
}
