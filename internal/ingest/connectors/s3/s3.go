// Package s3 is the ingest connector for a bucket of an S3-compatible object
// store (AWS S3, Cloudflare R2, SeaweedFS, Garage, ...).
//
// It lists every object under its prefix on each pass (it is an
// ingest.Lister), in key order, so deleted objects are noticed and their
// records retired. An object's revision is its ETag.
//
//	connector: s3
//	options:
//	  endpoint: seaweedfs.storage:8333     # required, host[:port]
//	  bucket: docs                         # required
//	  prefix: handbook/                    # only keys under it
//	  region: eu-central-1                 # default: as the store reports it, else us-east-1
//	  secure: true                         # https (default true)
//	  path_style: false                    # force path-style requests (default: path style except on AWS, GCS, OSS)
//	  access_key_env: DOCS_S3_ACCESS_KEY   # credentials come from the environment only;
//	  secret_key_env: DOCS_S3_SECRET_KEY   # neither set means anonymous access
//	  session_token_env: ""
//	  include: ["*.md"]                    # as for the fs connector, matched on the key below prefix
//	  exclude: ["drafts"]
//	  hidden: false
//	  uri_base: ""                         # default: s3://<bucket>/<key>
package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/vibed-project/mindD/internal/ingest"
	"github.com/vibed-project/mindD/internal/s3compat"
)

// Name is the connector's name in ingest.yaml.
const Name = "s3"

func init() {
	ingest.RegisterConnector(Name, func(ctx context.Context, options map[string]any) (ingest.Connector, error) {
		var o Options
		if err := ingest.DecodeOptions(options, &o); err != nil {
			return nil, err
		}
		return New(ctx, o)
	})
}

// Options configure the connector.
type Options struct {
	Endpoint        string `json:"endpoint"`
	Bucket          string `json:"bucket"`
	Prefix          string `json:"prefix"`
	Region          string `json:"region"`
	Secure          *bool  `json:"secure"`
	PathStyle       bool   `json:"path_style"`
	AccessKeyEnv    string `json:"access_key_env"`
	SecretKeyEnv    string `json:"secret_key_env"`
	SessionTokenEnv string `json:"session_token_env"`
	URIBase         string `json:"uri_base"`
	ingest.Filter
}

// Connector lists and reads the objects under one prefix of one bucket.
type Connector struct {
	c    *s3.Client
	opts Options
}

// New connects and checks that the bucket exists, so that a wrong bucket name
// is reported at start rather than read as an empty source.
func New(ctx context.Context, o Options) (*Connector, error) {
	if o.Endpoint == "" || o.Bucket == "" {
		return nil, errors.New("endpoint and bucket are required")
	}
	if strings.Contains(o.Endpoint, "://") {
		return nil, fmt.Errorf("endpoint is host[:port] without a scheme (set secure: false for http), got %q", o.Endpoint)
	}
	if err := o.Validate(); err != nil {
		return nil, err
	}
	creds, err := credentialsFrom(o)
	if err != nil {
		return nil, err
	}
	// Without path_style, the addressing style follows the endpoint:
	// virtual-hosted on AWS (and GCS, OSS), path style on any other host.
	c, err := s3compat.Connect(ctx, s3compat.Config{
		Endpoint:    o.Endpoint,
		Secure:      o.Secure == nil || *o.Secure,
		Region:      o.Region,
		Bucket:      o.Bucket,
		PathStyle:   o.PathStyle,
		Credentials: creds,
	})
	if errors.Is(err, s3compat.ErrNoBucket) {
		return nil, fmt.Errorf("bucket %q does not exist", o.Bucket)
	}
	if err != nil {
		return nil, fmt.Errorf("bucket %q: %w", o.Bucket, err)
	}
	return &Connector{c: c, opts: o}, nil
}

// credentialsFrom reads the keys from the environment variables the options
// name. Neither named means anonymous (unsigned) requests; the AWS default
// credential chain is deliberately not consulted, so credentials come only
// from what the source's options point at.
func credentialsFrom(o Options) (aws.CredentialsProvider, error) {
	if o.AccessKeyEnv == "" && o.SecretKeyEnv == "" {
		if o.SessionTokenEnv != "" {
			return nil, errors.New("session_token_env needs access_key_env and secret_key_env")
		}
		return aws.AnonymousCredentials{}, nil
	}
	if o.AccessKeyEnv == "" || o.SecretKeyEnv == "" {
		return nil, errors.New("access_key_env and secret_key_env go together")
	}
	get := func(name string) (string, error) {
		v := os.Getenv(name)
		if v == "" {
			return "", fmt.Errorf("environment variable %s is empty or not set", name)
		}
		return v, nil
	}
	ak, err := get(o.AccessKeyEnv)
	if err != nil {
		return nil, err
	}
	sk, err := get(o.SecretKeyEnv)
	if err != nil {
		return nil, err
	}
	var tok string
	if o.SessionTokenEnv != "" {
		if tok, err = get(o.SessionTokenEnv); err != nil {
			return nil, err
		}
	}
	return credentials.NewStaticCredentialsProvider(ak, sk, tok), nil
}

// ListsEverything marks the connector as an ingest.Lister.
func (c *Connector) ListsEverything() {}

// Discover lists the objects after cursor in key order, which is the order
// S3 lists in.
func (c *Connector) Discover(ctx context.Context, cursor string, yield func(ingest.Item) error) (string, error) {
	in := &s3.ListObjectsV2Input{Bucket: aws.String(c.opts.Bucket), Prefix: aws.String(c.opts.Prefix)}
	if cursor != "" {
		in.StartAfter = aws.String(cursor)
	}
	last := ""
	// No delimiter, so the listing is recursive. Each page is one request:
	// leaving early stops listing, and a cancelled ctx fails the next page.
	pages := s3.NewListObjectsV2Paginator(c.c, in)
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return "", ctxErr
			}
			return "", fmt.Errorf("list %s: %w", c.opts.Bucket, err)
		}
		for _, obj := range page.Contents {
			key := aws.ToString(obj.Key)
			rel := strings.TrimPrefix(key, c.opts.Prefix)
			if rel == "" || strings.HasSuffix(rel, "/") || !c.opts.MatchKey(rel) {
				continue // folder markers and filtered keys
			}
			it := ingest.Item{
				ID: key, Rev: strings.Trim(aws.ToString(obj.ETag), `"`), URI: c.uri(key, rel),
				ContentType: ingest.ContentTypeOf(key), Size: aws.ToInt64(obj.Size),
				Meta: map[string]string{"bucket": c.opts.Bucket, "key": key},
			}
			if err := yield(it); err != nil {
				if errors.Is(err, ingest.ErrStopDiscovery) {
					return last, nil
				}
				return "", err
			}
			last = key
		}
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return "", nil
}

func (c *Connector) uri(key, rel string) string {
	esc := func(p string) string {
		parts := strings.Split(p, "/")
		for i, s := range parts {
			parts[i] = url.PathEscape(s)
		}
		return strings.Join(parts, "/")
	}
	if c.opts.URIBase != "" {
		return strings.TrimRight(c.opts.URIBase, "/") + "/" + esc(rel)
	}
	return "s3://" + c.opts.Bucket + "/" + esc(key)
}

// Fetch reads the object, but only while its ETag is still the listed
// revision: if it changed, Fetch fails and the next pass lists the new one.
// The body streams from the connection as the caller reads it.
func (c *Connector) Fetch(ctx context.Context, it ingest.Item) (io.ReadCloser, error) {
	out, err := c.c.GetObject(ctx, &s3.GetObjectInput{
		Bucket:  aws.String(c.opts.Bucket),
		Key:     aws.String(it.ID),
		IfMatch: aws.String(`"` + it.Rev + `"`),
	})
	if err != nil {
		// GetObject returns once the response headers are in, so a missing
		// object or a changed ETag is reported here.
		if s3compat.IsPreconditionFailed(err) {
			return nil, fmt.Errorf("%s changed since it was listed", it.ID)
		}
		return nil, err
	}
	return out.Body, nil
}
