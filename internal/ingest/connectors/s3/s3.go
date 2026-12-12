// Package s3 is the ingest connector for a bucket of an S3-compatible object
// store (AWS S3, MinIO, SeaweedFS, ...).
//
// It lists every object under its prefix on each pass (it is an
// ingest.Lister), in key order, so deleted objects are noticed and their
// records retired. An object's revision is its ETag.
//
//	connector: s3
//	options:
//	  endpoint: minio.storage:9000         # required, host[:port]
//	  bucket: docs                         # required
//	  prefix: handbook/                    # only keys under it
//	  region: eu-central-1
//	  secure: true                         # https (default true)
//	  path_style: false                    # force path-style requests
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

	miniogo "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/vibed-project/mindD/internal/ingest"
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
	c    *miniogo.Client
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
	secure := o.Secure == nil || *o.Secure
	lookup := miniogo.BucketLookupAuto
	if o.PathStyle {
		lookup = miniogo.BucketLookupPath
	}
	c, err := miniogo.New(o.Endpoint, &miniogo.Options{Creds: creds, Secure: secure, Region: o.Region, BucketLookup: lookup})
	if err != nil {
		return nil, fmt.Errorf("endpoint: %w", err)
	}
	ok, err := c.BucketExists(ctx, o.Bucket)
	if err != nil {
		return nil, fmt.Errorf("bucket %q: %w", o.Bucket, err)
	}
	if !ok {
		return nil, fmt.Errorf("bucket %q does not exist", o.Bucket)
	}
	return &Connector{c: c, opts: o}, nil
}

func credentialsFrom(o Options) (*credentials.Credentials, error) {
	if o.AccessKeyEnv == "" && o.SecretKeyEnv == "" {
		if o.SessionTokenEnv != "" {
			return nil, errors.New("session_token_env needs access_key_env and secret_key_env")
		}
		return credentials.NewStaticV4("", "", ""), nil // anonymous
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
	return credentials.NewStaticV4(ak, sk, tok), nil
}

// ListsEverything marks the connector as an ingest.Lister.
func (c *Connector) ListsEverything() {}

// Discover lists the objects after cursor in key order, which is the order
// S3 lists in.
func (c *Connector) Discover(ctx context.Context, cursor string, yield func(ingest.Item) error) (string, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel() // stops the listing goroutine if we leave early
	last := ""
	for obj := range c.c.ListObjects(ctx, c.opts.Bucket, miniogo.ListObjectsOptions{
		Prefix: c.opts.Prefix, Recursive: true, StartAfter: cursor,
	}) {
		if obj.Err != nil {
			return "", fmt.Errorf("list %s: %w", c.opts.Bucket, obj.Err)
		}
		rel := strings.TrimPrefix(obj.Key, c.opts.Prefix)
		if rel == "" || strings.HasSuffix(rel, "/") || !c.opts.MatchKey(rel) {
			continue // folder markers and filtered keys
		}
		it := ingest.Item{
			ID: obj.Key, Rev: strings.Trim(obj.ETag, `"`), URI: c.uri(obj.Key, rel),
			ContentType: ingest.ContentTypeOf(obj.Key), Size: obj.Size,
			Meta: map[string]string{"bucket": c.opts.Bucket, "key": obj.Key},
		}
		if err := yield(it); err != nil {
			if errors.Is(err, ingest.ErrStopDiscovery) {
				return last, nil
			}
			return "", err
		}
		last = obj.Key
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
func (c *Connector) Fetch(ctx context.Context, it ingest.Item) (io.ReadCloser, error) {
	var opts miniogo.GetObjectOptions
	if err := opts.SetMatchETag(it.Rev); err != nil {
		return nil, err
	}
	obj, err := c.c.GetObject(ctx, c.opts.Bucket, it.ID, opts)
	if err != nil {
		return nil, err
	}
	// GetObject is lazy: Stat makes the request, so a missing object or a
	// changed ETag is reported here.
	if _, err := obj.Stat(); err != nil {
		_ = obj.Close()
		if miniogo.ToErrorResponse(err).Code == "PreconditionFailed" {
			return nil, fmt.Errorf("%s changed since it was listed", it.ID)
		}
		return nil, err
	}
	return obj, nil
}
