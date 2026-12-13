package s3compat

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBaseURL(t *testing.T) {
	u, err := baseURL("store.local:8333", false)
	require.NoError(t, err)
	assert.Equal(t, "http://store.local:8333", u.String())
	u, err = baseURL("s3.amazonaws.com", true)
	require.NoError(t, err)
	assert.Equal(t, "https://s3.amazonaws.com", u.String())

	for _, bad := range []string{"", "http://store:9000", "store:9000/path", "user@store"} {
		_, err := baseURL(bad, false)
		assert.Error(t, err, bad)
	}
}

func TestAddressingStyle(t *testing.T) {
	cases := []struct {
		endpoint string
		secure   bool
		bucket   string
		virtual  bool
	}{
		{"s3.amazonaws.com", true, "docs", true},
		{"s3.eu-central-1.amazonaws.com", true, "docs", true},
		{"s3.cn-north-1.amazonaws.com.cn", true, "docs", true},
		{"s3.amazonaws.com", true, "my.docs", false}, // wildcard cert would not match
		{"s3.amazonaws.com", false, "my.docs", true},
		{"storage.googleapis.com", true, "docs", true},
		{"oss-cn-hangzhou.aliyuncs.com", true, "docs", true},
		{"seaweedfs.storage:8333", false, "docs", false},
		{"abc.r2.cloudflarestorage.com", true, "docs", false},
		{"localhost:7070", false, "docs", false},
	}
	for _, c := range cases {
		u, err := baseURL(c.endpoint, c.secure)
		require.NoError(t, err)
		assert.Equal(t, c.virtual, virtualHostSupported(u, c.bucket), "%s %s", c.endpoint, c.bucket)
	}
}

func TestNewClient(t *testing.T) {
	ctx := context.Background()
	c, err := NewClient(ctx, Config{Endpoint: "store:8333", Bucket: "b", Credentials: aws.AnonymousCredentials{}})
	require.NoError(t, err)
	o := c.Options()
	assert.Equal(t, DefaultRegion, o.Region)
	assert.True(t, o.UsePathStyle)
	assert.Equal(t, "http://store:8333", aws.ToString(o.BaseEndpoint))
	assert.Equal(t, aws.RequestChecksumCalculationWhenRequired, o.RequestChecksumCalculation)
	assert.Equal(t, aws.ResponseChecksumValidationWhenRequired, o.ResponseChecksumValidation)

	c, err = NewClient(ctx, Config{Endpoint: "s3.amazonaws.com", Secure: true, Region: "eu-west-1", Bucket: "b", Credentials: aws.AnonymousCredentials{}})
	require.NoError(t, err)
	assert.False(t, c.Options().UsePathStyle)
	assert.Equal(t, "eu-west-1", c.Options().Region)

	c, err = NewClient(ctx, Config{Endpoint: "s3.amazonaws.com", Secure: true, Bucket: "b", PathStyle: true, Credentials: aws.AnonymousCredentials{}})
	require.NoError(t, err)
	assert.True(t, c.Options().UsePathStyle)
}

func respErr(status int, header http.Header, inner error) error {
	return &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: status, Header: header}},
		Err:      inner,
	}
}

func TestErrorHelpers(t *testing.T) {
	assert.True(t, IsNotFound(&types.NotFound{}))
	assert.True(t, IsNotFound(&types.NoSuchKey{}))
	assert.True(t, IsNotFound(&smithy.GenericAPIError{Code: "NotFound"}))
	assert.True(t, IsNotFound(respErr(404, nil, errors.New("x"))))
	assert.False(t, IsNotFound(respErr(403, nil, &smithy.GenericAPIError{Code: "AccessDenied"})))
	assert.False(t, IsNotFound(errors.New("dial tcp: refused")))

	assert.True(t, IsPreconditionFailed(&smithy.GenericAPIError{Code: "PreconditionFailed"}))
	assert.True(t, IsPreconditionFailed(respErr(412, nil, errors.New("x"))))
	assert.False(t, IsPreconditionFailed(&types.NoSuchKey{}))

	assert.Equal(t, "eu-west-2", bucketRegion(nil, respErr(301, http.Header{"X-Amz-Bucket-Region": {"eu-west-2"}}, errors.New("moved"))))
	assert.Equal(t, "ap-south-1", bucketRegion(&s3.HeadBucketOutput{BucketRegion: aws.String("ap-south-1")}, nil))
	assert.Empty(t, bucketRegion(&s3.HeadBucketOutput{}, nil))
}
