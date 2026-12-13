//go:build integration

package s3_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/vibed-project/mindD/internal/artifact"
	"github.com/vibed-project/mindD/internal/artifact/artifacttest"
	s3drv "github.com/vibed-project/mindD/internal/artifact/drivers/s3"
	"github.com/vibed-project/mindD/internal/s3compat"
)

// The conformance suite runs against SeaweedFS, an actively maintained
// S3-compatible store. Started without an identities config, SeaweedFS's S3
// gateway does not enforce credentials, so the static keys below only
// exercise the driver's signing path.
const (
	seaweedImage = "chrislusf/seaweedfs:4.55"
	accessKey    = "mindd"
	secretKey    = "mindd-secret"
)

// MINDD_TEST_S3_ENDPOINT (host:port, plain HTTP) points the suite at an
// already running S3-compatible store instead of starting a container. Each
// test gets its own bucket, so a shared store is fine.
const endpointEnv = "MINDD_TEST_S3_ENDPOINT"

var bucketSeq atomic.Int64

type harness struct{}

func (harness) New(t *testing.T) artifact.Driver { return newEnv(t).d }

// env is a driver on a fresh bucket of the store at endpoint.
type env struct {
	d                *s3drv.Driver
	endpoint, bucket string
}

func newEnv(t *testing.T) env {
	t.Helper()
	ctx := context.Background()

	endpoint := os.Getenv(endpointEnv)
	if endpoint == "" {
		c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
			ContainerRequest: testcontainers.ContainerRequest{
				Image: seaweedImage,
				// Every bucket is a collection that grows its own volumes, so allow
				// plenty of small ones; the default (8 x 30 GB) fits one bucket.
				Cmd: []string{"server", "-s3", "-dir=/data",
					"-volume.max=200", "-master.volumeSizeLimitMB=16"},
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

	bucket := fmt.Sprintf("test-%d-%d", time.Now().UnixNano(), bucketSeq.Add(1))
	waitWritable(t, ctx, endpoint, bucket)

	d, err := s3drv.New(ctx, s3drv.Options{
		Endpoint: endpoint, UseSSL: false, Bucket: bucket,
		AccessKey: accessKey, SecretKey: secretKey,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = d.Close() })
	return env{d: d, endpoint: endpoint, bucket: bucket}
}

// waitWritable creates the bucket (the driver requires it to exist) and waits
// until an object can be written. SeaweedFS opens its S3 port before the
// filer and volume server are ready, so the first requests can fail.
func waitWritable(t *testing.T, ctx context.Context, endpoint, bucket string) {
	t.Helper()
	admin, err := s3compat.NewClient(ctx, s3compat.Config{
		Endpoint: endpoint, Bucket: bucket, PathStyle: true,
		Credentials: credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
	})
	require.NoError(t, err)

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		_, err := admin.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(bucket)})
		if s3compat.IsNotFound(err) {
			_, err = admin.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
		}
		if !assert.NoError(c, err) {
			return
		}
		const probe = ".ready-probe"
		_, err = admin.PutObject(ctx, &s3.PutObjectInput{
			Bucket: aws.String(bucket), Key: aws.String(probe),
			Body: bytes.NewReader([]byte("ok")), ContentLength: aws.Int64(2),
		})
		if !assert.NoError(c, err) {
			return
		}
		_, err = admin.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(probe)})
		assert.NoError(c, err)
	}, 90*time.Second, 500*time.Millisecond, "S3 store at %s never became writable", endpoint)
}

func TestConformance(t *testing.T) {
	artifacttest.RunConformance(t, harness{})
}

// onlyReader hides any Seek or WriteTo of the reader it wraps, as the
// service's io.Pipe does.
type onlyReader struct{ r io.Reader }

func (o onlyReader) Read(p []byte) (int, error) { return o.r.Read(p) }

// An object larger than one upload part goes up as a multipart upload from a
// stream of unknown length, and reads back whole and by range. PatchMeta's
// conditional copy then works on the multipart ETag.
func TestMultipartUpload(t *testing.T) {
	d := newEnv(t).d
	ctx := context.Background()

	const part = 16 << 20
	data := make([]byte, 2*part+12345) // two full parts and a short one
	_, err := rand.Read(data)
	require.NoError(t, err)
	_, err = d.Put(ctx, "ns", artifact.PutHeader{ID: "big", ContentType: "application/x-test"}, onlyReader{bytes.NewReader(data)})
	require.NoError(t, err)

	meta, rc, err := d.Open(ctx, "ns", "big", artifact.GetOptions{})
	require.NoError(t, err)
	got, err := io.ReadAll(rc)
	require.NoError(t, rc.Close())
	require.NoError(t, err)
	assert.Equal(t, uint64(len(data)), meta.Size)
	assert.Equal(t, "application/x-test", meta.ContentType)
	assert.True(t, bytes.Equal(data, got), "content round-trips")

	_, rc, err = d.Open(ctx, "ns", "big", artifact.GetOptions{Offset: part - 3, Length: 10})
	require.NoError(t, err)
	got, err = io.ReadAll(rc)
	require.NoError(t, rc.Close())
	require.NoError(t, err)
	assert.Equal(t, data[part-3:part+7], got, "a range across the part boundary")

	require.NoError(t, d.PatchMeta(ctx, "ns", "big", "feedface", uint64(len(data))))
	meta, err = d.Stat(ctx, "ns", "big")
	require.NoError(t, err)
	assert.Equal(t, "feedface", meta.SHA256)
	assert.Equal(t, "application/x-test", meta.ContentType)
}

// An object of exactly one part ends the upload on the empty read after it.
func TestExactlyOnePart(t *testing.T) {
	d := newEnv(t).d
	ctx := context.Background()
	data := bytes.Repeat([]byte("x"), 16<<20)
	_, err := d.Put(ctx, "ns", artifact.PutHeader{ID: "one"}, onlyReader{bytes.NewReader(data)})
	require.NoError(t, err)
	meta, err := d.Stat(ctx, "ns", "one")
	require.NoError(t, err)
	assert.Equal(t, uint64(len(data)), meta.Size)
}

// An object without a content type is stored as application/octet-stream,
// and an empty object is a plain PUT of length zero.
func TestDefaultContentTypeAndEmptyObject(t *testing.T) {
	d := newEnv(t).d
	ctx := context.Background()
	_, err := d.Put(ctx, "ns", artifact.PutHeader{ID: "empty"}, onlyReader{bytes.NewReader(nil)})
	require.NoError(t, err)
	meta, err := d.Stat(ctx, "ns", "empty")
	require.NoError(t, err)
	assert.Equal(t, uint64(0), meta.Size)
	assert.Equal(t, "application/octet-stream", meta.ContentType)
}

// The store's 404s map to the driver's answers for a missing object, and a
// missing bucket is reported at start.
func TestMissing(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	_, err := e.d.Stat(ctx, "ns", "nope")
	assert.ErrorIs(t, err, artifact.ErrNotFound)
	_, _, err = e.d.Open(ctx, "ns", "nope", artifact.GetOptions{})
	assert.ErrorIs(t, err, artifact.ErrNotFound)
	ok, err := e.d.Delete(ctx, "ns", "nope")
	require.NoError(t, err)
	assert.False(t, ok)
	assert.NoError(t, e.d.PatchMeta(ctx, "ns", "nope", "x", 0), "PatchMeta of a missing object is a no-op")

	_, err = s3drv.New(ctx, s3drv.Options{
		Endpoint: e.endpoint, Bucket: "no-such-bucket-" + e.bucket,
		AccessKey: accessKey, SecretKey: secretKey,
	})
	assert.ErrorContains(t, err, "does not exist")
}
