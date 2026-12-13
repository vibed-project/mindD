// Package s3compat builds AWS SDK for Go v2 S3 clients that work against any
// S3-compatible store, not only AWS, and holds the error helpers the artifact
// driver and the ingest connector share.
//
// The settings that make that work:
//
//   - The endpoint is host[:port] with no scheme, plus a separate TLS flag,
//     as mindD's configuration has always taken it.
//   - Requests carry checksums only where the S3 API requires them. The SDK's
//     default adds CRC32 headers and aws-chunked trailers that many
//     S3-compatible stores reject.
//   - Buckets are addressed virtual-hosted style only on AWS, Google Cloud
//     Storage and Aliyun OSS, and path style everywhere else, which is what
//     most self-hosted stores expect.
//   - With no region configured, the bucket's region is read from the store
//     (the x-amz-bucket-region header) and us-east-1 is the fallback.
package s3compat

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// DefaultRegion is used when none is configured and the store names none.
const DefaultRegion = "us-east-1"

// Config describes how to reach one bucket.
type Config struct {
	Endpoint string // host[:port]; no scheme
	Secure   bool   // https when true, http otherwise
	Region   string // empty: ask the store, else DefaultRegion
	Bucket   string
	// PathStyle forces path-style requests. When false, the addressing style
	// is chosen from the endpoint, see the package comment.
	PathStyle bool
	// Credentials signs requests. Nil means the AWS default credential chain
	// (environment, shared config files, web identity, ECS and EC2 roles).
	// Use aws.AnonymousCredentials{} for unsigned requests.
	Credentials aws.CredentialsProvider
}

// ErrNoBucket is returned by Connect when the bucket does not exist.
var ErrNoBucket = errors.New("bucket does not exist")

// NewClient builds a client without contacting the store.
func NewClient(ctx context.Context, c Config) (*s3.Client, error) {
	u, err := baseURL(c.Endpoint, c.Secure)
	if err != nil {
		return nil, err
	}
	creds := c.Credentials
	if creds == nil {
		var opts []func(*config.LoadOptions) error
		if c.Region != "" {
			opts = append(opts, config.WithRegion(c.Region))
		} else {
			opts = append(opts, config.WithDefaultRegion(DefaultRegion))
		}
		awsCfg, err := config.LoadDefaultConfig(ctx, opts...)
		if err != nil {
			return nil, fmt.Errorf("load AWS credentials: %w", err)
		}
		creds = awsCfg.Credentials
	}
	region := c.Region
	if region == "" {
		region = DefaultRegion
	}
	return newClient(u, region, creds, c.PathStyle || !virtualHostSupported(u, c.Bucket)), nil
}

// Connect builds a client and checks that the bucket exists, returning
// ErrNoBucket if it does not. With no region configured, it adopts the
// region the store reports for the bucket.
func Connect(ctx context.Context, c Config) (*s3.Client, error) {
	client, err := NewClient(ctx, c)
	if err != nil {
		return nil, err
	}
	out, err := client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(c.Bucket)})
	if c.Region == "" {
		if r := bucketRegion(out, err); r != "" && r != client.Options().Region {
			client = s3.New(client.Options(), func(o *s3.Options) { o.Region = r })
			_, err = client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(c.Bucket)})
		}
	}
	if err != nil {
		if StatusCode(err) == http.StatusNotFound || ErrorCode(err) == "NoSuchBucket" {
			return nil, ErrNoBucket
		}
		return nil, err
	}
	return client, nil
}

func newClient(u *url.URL, region string, creds aws.CredentialsProvider, pathStyle bool) *s3.Client {
	return s3.New(s3.Options{
		Region:                     region,
		Credentials:                creds,
		BaseEndpoint:               aws.String(u.String()),
		UsePathStyle:               pathStyle,
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	})
}

func baseURL(endpoint string, secure bool) (*url.URL, error) {
	if endpoint == "" {
		return nil, errors.New("endpoint required")
	}
	if strings.Contains(endpoint, "://") {
		return nil, fmt.Errorf("endpoint is host[:port] without a scheme, got %q", endpoint)
	}
	scheme := "http"
	if secure {
		scheme = "https"
	}
	u, err := url.Parse(scheme + "://" + endpoint)
	if err != nil || u.Host == "" || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.User != nil {
		return nil, fmt.Errorf("endpoint is host[:port], got %q", endpoint)
	}
	u.Path = ""
	return u, nil
}

// virtualHostSupported mirrors the "auto" bucket lookup the project used
// before the AWS SDK: virtual-hosted style for AWS S3, Google Cloud Storage
// and Aliyun OSS endpoints, path style for every other host. A bucket name
// with dots stays path style over https, where it would not match the
// endpoint's wildcard certificate.
func virtualHostSupported(u *url.URL, bucket string) bool {
	if u.Scheme == "https" && strings.Contains(bucket, ".") {
		return false
	}
	h := strings.ToLower(u.Hostname())
	switch {
	case h == "storage.googleapis.com":
		return true
	case strings.HasSuffix(h, "aliyuncs.com"):
		return true
	case strings.HasSuffix(h, ".amazonaws.com"), strings.HasSuffix(h, ".amazonaws.com.cn"):
		return !strings.Contains(h, "s3-outposts")
	}
	return false
}

// bucketRegion reads the region a HeadBucket response, or its error, names.
func bucketRegion(out *s3.HeadBucketOutput, err error) string {
	if err == nil {
		if out != nil && out.BucketRegion != nil {
			return *out.BucketRegion
		}
		return ""
	}
	var re *smithyhttp.ResponseError
	if errors.As(err, &re) && re.Response != nil && re.Response.Response != nil {
		return re.Response.Header.Get("X-Amz-Bucket-Region")
	}
	return ""
}

// ErrorCode is the S3 error code of err ("NoSuchKey", "PreconditionFailed",
// ...), or "" if err did not come from the store.
func ErrorCode(err error) string {
	var api smithy.APIError
	if errors.As(err, &api) {
		return api.ErrorCode()
	}
	return ""
}

// StatusCode is the HTTP status of the response err came from, or 0.
func StatusCode(err error) int {
	var re *smithyhttp.ResponseError
	if errors.As(err, &re) {
		return re.HTTPStatusCode()
	}
	return 0
}

// IsNotFound reports whether err says the object does not exist. A HEAD has
// no body, so its 404 arrives as types.NotFound; a GET names NoSuchKey.
func IsNotFound(err error) bool {
	var nf *types.NotFound
	var nsk *types.NoSuchKey
	if errors.As(err, &nf) || errors.As(err, &nsk) {
		return true
	}
	switch ErrorCode(err) {
	case "NotFound", "NoSuchKey":
		return true
	}
	return StatusCode(err) == http.StatusNotFound
}

// IsPreconditionFailed reports whether a conditional request (If-Match,
// x-amz-copy-source-if-match) failed because the ETag no longer matched.
func IsPreconditionFailed(err error) bool {
	return ErrorCode(err) == "PreconditionFailed" || StatusCode(err) == http.StatusPreconditionFailed
}
