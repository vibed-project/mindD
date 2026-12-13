// Package s3 is an artifact driver backed by any S3-compatible object store
// (AWS S3, Cloudflare R2, SeaweedFS, Garage, ...). Each namespace lives under
// a key prefix inside one bucket.
//
// The bucket must exist; the driver does not create or delete it. Per-object
// metadata (content type, sha256, custom k/v) is stored in S3 user-metadata
// headers, which round-trip without an extra GET.
package s3

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/vibed-project/mindD/internal/artifact"
	"github.com/vibed-project/mindD/internal/lineage"
	"github.com/vibed-project/mindD/internal/s3compat"
)

// Options configures a Driver.
type Options struct {
	Endpoint string // host[:port]; no scheme
	UseSSL   bool
	Region   string // empty: the bucket's region as the store reports it, else us-east-1
	Bucket   string
	Prefix   string // object-key prefix (e.g. "mindd/")
	// AccessKey and SecretKey sign requests. Leave both empty to use the AWS
	// default credential chain (environment, shared config, web identity,
	// ECS or EC2 instance role).
	AccessKey string
	SecretKey string
	NowFunc   func() time.Time
}

// Driver persists artifacts to an S3-compatible store.
type Driver struct {
	c      *s3.Client
	bucket string
	prefix string
	now    func() time.Time
}

func New(ctx context.Context, opts Options) (*Driver, error) {
	if opts.Endpoint == "" {
		return nil, errors.New("artifact/s3: endpoint required")
	}
	if opts.Bucket == "" {
		return nil, errors.New("artifact/s3: bucket required")
	}
	if (opts.AccessKey == "") != (opts.SecretKey == "") {
		return nil, errors.New("artifact/s3: access_key and secret_key go together (set both, or neither for the AWS default credential chain)")
	}
	var creds aws.CredentialsProvider // nil: AWS default chain
	if opts.AccessKey != "" {
		creds = credentials.NewStaticCredentialsProvider(opts.AccessKey, opts.SecretKey, "")
	}

	c, err := s3compat.Connect(ctx, s3compat.Config{
		Endpoint:    opts.Endpoint,
		Secure:      opts.UseSSL,
		Region:      opts.Region,
		Bucket:      opts.Bucket,
		Credentials: creds,
	})
	if errors.Is(err, s3compat.ErrNoBucket) {
		return nil, fmt.Errorf("artifact/s3: bucket %q does not exist", opts.Bucket)
	}
	if err != nil {
		return nil, fmt.Errorf("artifact/s3: bucket check: %w", err)
	}

	d := &Driver{c: c, bucket: opts.Bucket, prefix: opts.Prefix, now: time.Now}
	if opts.NowFunc != nil {
		d.now = opts.NowFunc
	}
	return d, nil
}

func (d *Driver) Close() error { return nil }

// key builds the object key for an artifact. Callers must validate first --
// see keyFor, which is what every RPC path uses.
func (d *Driver) key(namespace, id string) string {
	return d.prefix + namespace + "/" + id
}

// keyFor validates before building. S3 object keys are opaque on AWS, so "../"
// is not traversal there, but several S3-compatible stores keep objects on a
// filesystem, and an unvalidated namespace makes the List prefix ambiguous
// between sibling namespaces. Same rule as the fs driver so the two behave
// identically.
func (d *Driver) keyFor(namespace, id string) (string, error) {
	if err := artifact.ValidateNamespace(namespace); err != nil {
		return "", err
	}
	if err := artifact.ValidateID(id); err != nil {
		return "", err
	}
	return d.key(namespace, id), nil
}

const (
	userMetaPrefix  = "mindd-user-"
	metaDerivedFrom = "mindd-derived-from"

	// maxDerivedFromBytes bounds the encoded references. S3 allows 2 KiB of
	// user metadata per object in total, shared with the content type, the
	// checksum and the caller's own metadata, so this leaves them room.
	maxDerivedFromBytes = 1280

	// defaultContentType is what an object without a content type is stored
	// with, as before the move to the AWS SDK (which would send none).
	defaultContentType = "application/octet-stream"
)

// encodeDerivedFrom packs references into one header value. Base64 keeps ids
// that are not ASCII legal in a header.
func encodeDerivedFrom(refs []lineage.Ref) (string, error) {
	b, _ := json.Marshal(refs) // strings only; cannot fail
	enc := base64.RawURLEncoding.EncodeToString(b)
	if len(enc) > maxDerivedFromBytes {
		return "", fmt.Errorf("%w: %d bytes encoded, the S3 driver stores at most %d (fewer or shorter references fit)",
			artifact.ErrDerivedFromTooLarge, len(enc), maxDerivedFromBytes)
	}
	return enc, nil
}

func decodeDerivedFrom(v string) ([]lineage.Ref, error) {
	b, err := base64.RawURLEncoding.DecodeString(v)
	if err != nil {
		return nil, fmt.Errorf("decode derived_from: %w", err)
	}
	var refs []lineage.Ref
	if err := json.Unmarshal(b, &refs); err != nil {
		return nil, fmt.Errorf("decode derived_from: %w", err)
	}
	return refs, nil
}

func (d *Driver) Put(ctx context.Context, namespace string, header artifact.PutHeader, r io.Reader) (artifact.Meta, error) {
	id := header.ID
	if id == "" {
		id = randomID()
	}
	created := d.now().UTC()

	userMeta := map[string]string{
		"mindd-sha256":       header.SHA256,
		"mindd-content-type": header.ContentType,
		"mindd-created-at":   created.Format(time.RFC3339Nano),
	}
	for k, v := range header.Metadata {
		userMeta[userMetaPrefix+k] = v
	}
	if len(header.DerivedFrom) > 0 {
		enc, err := encodeDerivedFrom(header.DerivedFrom)
		if err != nil {
			return artifact.Meta{}, err
		}
		userMeta[metaDerivedFrom] = enc
	}

	objKey, err := d.keyFor(namespace, id)
	if err != nil {
		return artifact.Meta{}, err
	}
	contentType := header.ContentType
	if contentType == "" {
		contentType = defaultContentType
	}
	if err := d.upload(ctx, objKey, contentType, userMeta, r); err != nil {
		return artifact.Meta{}, fmt.Errorf("artifact/s3: put: %w", err)
	}

	return artifact.Meta{
		ID:          id,
		Size:        header.Size,
		ContentType: header.ContentType,
		SHA256:      header.SHA256,
		Metadata:    cloneMeta(header.Metadata),
		CreatedAt:   created,
		DerivedFrom: slices.Clone(header.DerivedFrom),
	}, nil
}

// Upload part sizes. The service hands Put a stream of unknown length, which
// the SDK will not sign over plain HTTP and which some stores refuse to take
// as aws-chunked. So the driver reads the stream into memory one part at a
// time and sends each part as an ordinary PUT of known length: an object
// smaller than the first part is one PutObject, a larger one a multipart
// upload. Parts grow by partSizeBase every 1000 parts, so the 10000-part limit
// allows objects of about 860 GiB while one upload holds at most 160 MiB.
const (
	partSizeBase = 16 << 20
	maxParts     = 10000
)

func partSize(partIndex int) int64 { return partSizeBase * int64(1+partIndex/1000) }

// readPart reads up to n bytes; a short part means the stream ended.
func readPart(r io.Reader, n int64) ([]byte, error) {
	var buf bytes.Buffer
	if _, err := io.CopyN(&buf, r, n); err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (d *Driver) upload(ctx context.Context, key, contentType string, meta map[string]string, r io.Reader) error {
	first, err := readPart(r, partSize(0))
	if err != nil {
		return err
	}
	if int64(len(first)) < partSize(0) {
		_, err := d.c.PutObject(ctx, &s3.PutObjectInput{
			Bucket:        aws.String(d.bucket),
			Key:           aws.String(key),
			Body:          bytes.NewReader(first),
			ContentLength: aws.Int64(int64(len(first))),
			ContentType:   aws.String(contentType),
			Metadata:      meta,
		})
		return err
	}

	mp, err := d.c.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
		Bucket:      aws.String(d.bucket),
		Key:         aws.String(key),
		ContentType: aws.String(contentType),
		Metadata:    meta,
	})
	if err != nil {
		return err
	}
	completed, err := d.uploadParts(ctx, key, mp.UploadId, first, r)
	if err == nil {
		_, err = d.c.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
			Bucket:          aws.String(d.bucket),
			Key:             aws.String(key),
			UploadId:        mp.UploadId,
			MultipartUpload: &types.CompletedMultipartUpload{Parts: completed},
		})
	}
	if err != nil {
		// Best effort, and even after the caller gave up: an upload left open
		// keeps its parts billed until a lifecycle rule removes them.
		abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		_, _ = d.c.AbortMultipartUpload(abortCtx, &s3.AbortMultipartUploadInput{
			Bucket: aws.String(d.bucket), Key: aws.String(key), UploadId: mp.UploadId,
		})
		return err
	}
	return nil
}

func (d *Driver) uploadParts(ctx context.Context, key string, uploadID *string, part []byte, r io.Reader) ([]types.CompletedPart, error) {
	var completed []types.CompletedPart
	for i := 0; len(part) > 0; i++ {
		if i == maxParts {
			return nil, fmt.Errorf("object exceeds %d parts", maxParts)
		}
		num := aws.Int32(int32(i + 1))
		out, err := d.c.UploadPart(ctx, &s3.UploadPartInput{
			Bucket:        aws.String(d.bucket),
			Key:           aws.String(key),
			UploadId:      uploadID,
			PartNumber:    num,
			Body:          bytes.NewReader(part),
			ContentLength: aws.Int64(int64(len(part))),
		})
		if err != nil {
			return nil, err
		}
		completed = append(completed, types.CompletedPart{ETag: out.ETag, PartNumber: num})
		if int64(len(part)) < partSize(i) {
			break // the short part was the last
		}
		if part, err = readPart(r, partSize(i+1)); err != nil {
			return nil, err
		}
	}
	return completed, nil
}

// copySource is the x-amz-copy-source value: bucket and key, URL-encoded.
func copySource(bucket, key string) string {
	parts := strings.Split(key, "/")
	for i, p := range parts {
		parts[i] = url.PathEscape(p)
	}
	return url.PathEscape(bucket) + "/" + strings.Join(parts, "/")
}

// PatchMeta records the digest the service computed once the upload finished.
// The service streams the bytes, so the digest is unknown when Put writes the
// object; S3 cannot change metadata in place, so this copies the object onto
// itself with the metadata replaced. The size needs no patch: Stat reads it
// from the object.
//
// The copy is conditional on the object being the one Put just wrote, so a
// concurrent Put of the same id is never overwritten with an older digest; in
// that case this returns nil and the newer upload patches itself. A single S3
// copy handles objects up to 5 GiB, so a larger one keeps an empty digest and
// PatchMeta returns the store's error.
func (d *Driver) PatchMeta(ctx context.Context, namespace, id, sha256Hex string, _ uint64) error {
	objKey, err := d.keyFor(namespace, id)
	if err != nil {
		return err
	}
	info, err := d.c.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(d.bucket), Key: aws.String(objKey)})
	if err != nil {
		if s3compat.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("artifact/s3: patch stat: %w", err)
	}
	user := make(map[string]string, len(info.Metadata)+1)
	for k, v := range info.Metadata {
		user[strings.ToLower(k)] = v
	}
	user["mindd-sha256"] = sha256Hex
	_, err = d.c.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket:            aws.String(d.bucket),
		Key:               aws.String(objKey),
		CopySource:        aws.String(copySource(d.bucket, objKey)),
		CopySourceIfMatch: info.ETag,
		MetadataDirective: types.MetadataDirectiveReplace,
		Metadata:          user,
		ContentType:       info.ContentType,
	})
	if err != nil {
		if s3compat.IsPreconditionFailed(err) {
			return nil
		}
		return fmt.Errorf("artifact/s3: patch metadata: %w", err)
	}
	return nil
}

func (d *Driver) Open(ctx context.Context, namespace, id string, opts artifact.GetOptions) (artifact.Meta, io.ReadCloser, error) {
	meta, err := d.Stat(ctx, namespace, id)
	if err != nil {
		return artifact.Meta{}, nil, err
	}

	objKey, err := d.keyFor(namespace, id)
	if err != nil {
		return artifact.Meta{}, nil, err
	}
	in := &s3.GetObjectInput{Bucket: aws.String(d.bucket), Key: aws.String(objKey)}
	if opts.Length > 0 {
		in.Range = aws.String(fmt.Sprintf("bytes=%d-%d", opts.Offset, opts.Offset+opts.Length-1))
	} else if opts.Offset > 0 {
		in.Range = aws.String(fmt.Sprintf("bytes=%d-", opts.Offset))
	}
	// GetObject returns once the response headers are in; the body streams
	// from the connection as the caller reads, so nothing is buffered here.
	out, err := d.c.GetObject(ctx, in)
	if err != nil {
		if s3compat.IsNotFound(err) {
			return artifact.Meta{}, nil, artifact.ErrNotFound // deleted since the Stat
		}
		return artifact.Meta{}, nil, fmt.Errorf("artifact/s3: get: %w", err)
	}
	return meta, out.Body, nil
}

func (d *Driver) Stat(ctx context.Context, namespace, id string) (artifact.Meta, error) {
	objKey, err := d.keyFor(namespace, id)
	if err != nil {
		return artifact.Meta{}, err
	}
	info, err := d.c.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(d.bucket), Key: aws.String(objKey)})
	if err != nil {
		if s3compat.IsNotFound(err) {
			return artifact.Meta{}, artifact.ErrNotFound
		}
		return artifact.Meta{}, fmt.Errorf("artifact/s3: stat: %w", err)
	}
	meta := artifact.Meta{
		ID:          id,
		Size:        uint64(aws.ToInt64(info.ContentLength)),
		ContentType: aws.ToString(info.ContentType),
	}
	for k, v := range info.Metadata {
		lk := strings.ToLower(k)
		switch lk {
		case "mindd-sha256":
			meta.SHA256 = v
		case "mindd-content-type":
			if meta.ContentType == "" {
				meta.ContentType = v
			}
		case metaDerivedFrom:
			refs, err := decodeDerivedFrom(v)
			if err != nil {
				return artifact.Meta{}, fmt.Errorf("artifact/s3: stat %q: %w", id, err)
			}
			meta.DerivedFrom = refs
		case "mindd-created-at":
			if t, err := time.Parse(time.RFC3339Nano, v); err == nil {
				meta.CreatedAt = t
			}
		default:
			if strings.HasPrefix(lk, userMetaPrefix) {
				if meta.Metadata == nil {
					meta.Metadata = make(map[string]string)
				}
				meta.Metadata[strings.TrimPrefix(lk, userMetaPrefix)] = v
			}
		}
	}
	if meta.CreatedAt.IsZero() {
		meta.CreatedAt = aws.ToTime(info.LastModified).UTC()
	}
	return meta, nil
}

func (d *Driver) List(ctx context.Context, namespace string, opts artifact.ListOptions, yield func(artifact.Meta) error) error {
	if err := artifact.ValidateNamespace(namespace); err != nil {
		return err
	}
	prefix := d.prefix + namespace + "/"
	in := &s3.ListObjectsV2Input{Bucket: aws.String(d.bucket), Prefix: aws.String(prefix)}
	if opts.StartAfter != "" {
		in.StartAfter = aws.String(prefix + opts.StartAfter)
	}

	var n uint32
	// ListObjectsV2 yields keys in ascending (lexical) order, matching the id
	// ordering the memory/fs drivers sort into. No delimiter: the listing is
	// recursive. Each page is one request, so stopping early stops listing.
	pages := s3.NewListObjectsV2Paginator(d.c, in)
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return fmt.Errorf("artifact/s3: list: %w", err)
		}
		for _, obj := range page.Contents {
			id := strings.TrimPrefix(aws.ToString(obj.Key), prefix)
			if id == "" {
				continue
			}
			// ListObjectsV2 omits user-metadata, so Stat each candidate to get
			// the full Meta the filter and response need.
			meta, err := d.Stat(ctx, namespace, id)
			if errors.Is(err, artifact.ErrNotFound) {
				continue // deleted between list and stat
			}
			if err != nil {
				return err
			}
			if !artifact.MatchesFilter(meta.Metadata, opts.Filter) {
				continue
			}
			if err := yield(meta); err != nil {
				return err
			}
			n++
			if opts.Limit > 0 && n >= opts.Limit {
				return nil
			}
		}
	}
	return nil
}

func (d *Driver) Delete(ctx context.Context, namespace, id string) (bool, error) {
	// S3's DeleteObject succeeds when the object is absent, so probe first.
	if _, err := d.Stat(ctx, namespace, id); err != nil {
		if errors.Is(err, artifact.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	objKey, err := d.keyFor(namespace, id)
	if err != nil {
		return false, err
	}
	_, err = d.c.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(d.bucket), Key: aws.String(objKey)})
	if err != nil {
		return false, fmt.Errorf("artifact/s3: delete: %w", err)
	}
	return true, nil
}

func randomID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return time.Now().UTC().Format("20060102T150405.000000000")
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return hex.EncodeToString(b[0:4]) + "-" + hex.EncodeToString(b[4:6]) + "-" +
		hex.EncodeToString(b[6:8]) + "-" + hex.EncodeToString(b[8:10]) + "-" +
		hex.EncodeToString(b[10:16])
}

func cloneMeta(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}
