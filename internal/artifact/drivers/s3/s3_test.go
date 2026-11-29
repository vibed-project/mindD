//go:build integration

package s3_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	miniogo "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/vibed-project/mindD/internal/artifact"
	"github.com/vibed-project/mindD/internal/artifact/artifacttest"
	s3drv "github.com/vibed-project/mindD/internal/artifact/drivers/s3"
)

// The conformance suite runs against SeaweedFS, an actively maintained
// S3-compatible store. (It used MinIO until the minio/minio image was pulled
// from Docker Hub.) Started without an identities config, SeaweedFS's S3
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

func (harness) New(t *testing.T) artifact.Driver {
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
	return d
}

// waitWritable creates the bucket (the driver requires it to exist) and waits
// until an object can be written. SeaweedFS opens its S3 port before the
// filer and volume server are ready, so the first requests can fail.
func waitWritable(t *testing.T, ctx context.Context, endpoint, bucket string) {
	t.Helper()
	admin, err := miniogo.New(endpoint, &miniogo.Options{
		Creds:  credentials.NewStaticV4(accessKey, secretKey, ""),
		Secure: false,
	})
	require.NoError(t, err)

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		ok, err := admin.BucketExists(ctx, bucket)
		if !assert.NoError(c, err) {
			return
		}
		if !ok && !assert.NoError(c, admin.MakeBucket(ctx, bucket, miniogo.MakeBucketOptions{})) {
			return
		}
		const probe = ".ready-probe"
		_, err = admin.PutObject(ctx, bucket, probe, bytes.NewReader([]byte("ok")), 2, miniogo.PutObjectOptions{})
		if !assert.NoError(c, err) {
			return
		}
		assert.NoError(c, admin.RemoveObject(ctx, bucket, probe, miniogo.RemoveObjectOptions{}))
	}, 90*time.Second, 500*time.Millisecond, "S3 store at %s never became writable", endpoint)
}

func TestConformance(t *testing.T) {
	artifacttest.RunConformance(t, harness{})
}
