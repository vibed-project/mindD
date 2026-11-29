// Package client is the Go client for mindd's gRPC API.
//
// The block accessors return the generated gRPC clients, so every RPC and field
// is available without a wrapper. Helpers exist only where a stream makes the
// generated API clumsy.
//
//	c, err := client.Dial(ctx, "dns:///mindd:7777",
//		client.WithTLS(nil),
//		client.WithTokenSource(client.FileToken("/var/run/secrets/mindd/token")))
//	if err != nil {
//		return err
//	}
//	defer func() { _ = c.Close() }()
//
//	resp, err := c.KV().Get(ctx, &kvv1.GetRequest{Namespace: "scratchpad", Key: "k"})
package client

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"

	adminv1 "github.com/vibed-project/mindD/gen/mindd/admin/v1"
	artifactv1 "github.com/vibed-project/mindD/gen/mindd/artifact/v1"
	episodicv1 "github.com/vibed-project/mindD/gen/mindd/episodic/v1"
	graphv1 "github.com/vibed-project/mindD/gen/mindd/graph/v1"
	kvv1 "github.com/vibed-project/mindD/gen/mindd/kv/v1"
	leasev1 "github.com/vibed-project/mindD/gen/mindd/lease/v1"
	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
)

// DefaultKeepalive returns the keepalive settings a Client uses unless
// WithKeepalive replaces them.
//
// The interval is five minutes because that is the shortest a server with gRPC's
// default enforcement policy, which mindd uses, accepts. A client that pings
// more often is disconnected, which would end long-lived streams such as Tail.
func DefaultKeepalive() keepalive.ClientParameters {
	return keepalive.ClientParameters{Time: 5 * time.Minute, Timeout: 20 * time.Second}
}

// Client is a connection to a mindd server. It is safe for concurrent use.
type Client struct {
	conn *grpc.ClientConn
}

type transportKind int

const (
	transportUnset transportKind = iota
	transportTLS
	transportInsecure
	transportUDS
)

type options struct {
	transport      transportKind
	transportSet   int
	tlsConfig      *tls.Config
	udsPath        string
	source         TokenSource
	defaultTimeout time.Duration
	keepalive      keepalive.ClientParameters
	dialOptions    []grpc.DialOption
}

func (o *options) setTransport(k transportKind) {
	o.transport = k
	o.transportSet++
}

// Option configures Dial.
type Option func(*options)

// WithTLS dials over TLS. A nil config verifies the server against the system
// roots and requires TLS 1.2 or newer. For mTLS, set Certificates.
func WithTLS(cfg *tls.Config) Option {
	return func(o *options) {
		o.setTransport(transportTLS)
		o.tlsConfig = cfg
	}
}

// WithInsecure dials in plaintext. The capability token is then readable by
// anyone on the network path, so use it only over loopback or inside a boundary
// that already protects the connection.
func WithInsecure() Option {
	return func(o *options) { o.setTransport(transportInsecure) }
}

// WithUDS dials the Unix domain socket at path. Pass an empty target to Dial.
func WithUDS(path string) Option {
	return func(o *options) {
		o.setTransport(transportUDS)
		o.udsPath = path
	}
}

// WithTokenSource sets where the client gets the capability token for each call.
// A token set on a call's context with WithCallToken takes precedence.
//
// A client without a source sends only per-call tokens. A service that acts on
// behalf of its callers should use such a client, so that a call it forgot to
// give a token cannot run with the service's own.
func WithTokenSource(src TokenSource) Option {
	return func(o *options) { o.source = src }
}

// WithToken uses one fixed token for every call.
func WithToken(token string) Option {
	return WithTokenSource(StaticToken(token))
}

// WithDefaultTimeout bounds every unary call whose context has no deadline.
// Streams are not affected: a Tail is meant to stay open. By default there is no
// timeout.
func WithDefaultTimeout(d time.Duration) Option {
	return func(o *options) { o.defaultTimeout = d }
}

// WithKeepalive replaces DefaultKeepalive. Shortening the interval below five
// minutes only works against a server configured to allow it.
func WithKeepalive(p keepalive.ClientParameters) Option {
	return func(o *options) { o.keepalive = p }
}

// WithDialOptions appends raw gRPC dial options, for instrumentation, message
// size limits and the like.
func WithDialOptions(opts ...grpc.DialOption) Option {
	return func(o *options) { o.dialOptions = append(o.dialOptions, opts...) }
}

// Dial creates a Client for target, a gRPC target such as "127.0.0.1:7777" or
// "dns:///mindd:7777". Exactly one of WithTLS, WithInsecure and WithUDS is
// required.
//
// Dial does not connect: the connection is opened by the first call, which is
// also where an unreachable server or a bad certificate is reported.
//
// Calls to read-only RPCs that fail with Unavailable are retried with backoff.
// The client never retries a write, because writes are not all idempotent: an
// Append without a dedup_key would be applied twice.
func Dial(ctx context.Context, target string, opts ...Option) (*Client, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	o := options{keepalive: DefaultKeepalive()}
	for _, opt := range opts {
		opt(&o)
	}
	if o.transportSet != 1 {
		return nil, errors.New("client: choose exactly one of WithTLS, WithInsecure and WithUDS")
	}

	var dial []grpc.DialOption
	switch o.transport {
	case transportTLS:
		cfg := o.tlsConfig
		if cfg == nil {
			cfg = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		dial = append(dial, grpc.WithTransportCredentials(credentials.NewTLS(cfg)))
	case transportInsecure:
		dial = append(dial, grpc.WithTransportCredentials(insecure.NewCredentials()))
	case transportUDS:
		if target != "" {
			return nil, errors.New("client: WithUDS takes the socket path, so the target must be empty")
		}
		if o.udsPath == "" {
			return nil, errors.New("client: WithUDS needs a socket path")
		}
		path := o.udsPath
		// A dialer rather than a "unix:" target, so that no character in the
		// path is read as URL syntax.
		target = "passthrough:///localhost"
		dial = append(dial,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", path)
			}))
	}
	if target == "" {
		return nil, errors.New("client: target required")
	}

	serviceConfig, err := retryServiceConfig()
	if err != nil {
		return nil, fmt.Errorf("client: service config: %w", err)
	}
	unary := []grpc.UnaryClientInterceptor{authUnary(o.source)}
	if o.defaultTimeout > 0 {
		unary = append(unary, timeoutUnary(o.defaultTimeout))
	}
	dial = append(dial,
		grpc.WithDefaultServiceConfig(serviceConfig),
		grpc.WithKeepaliveParams(o.keepalive),
		grpc.WithChainUnaryInterceptor(unary...),
		grpc.WithChainStreamInterceptor(authStream(o.source)),
	)

	conn, err := grpc.NewClient(target, append(dial, o.dialOptions...)...)
	if err != nil {
		return nil, fmt.Errorf("client: %w", err)
	}
	return &Client{conn: conn}, nil
}

// Close closes the connection.
func (c *Client) Close() error { return c.conn.Close() }

// KV returns the key-value block's client.
func (c *Client) KV() kvv1.KVClient { return kvv1.NewKVClient(c.conn) }

// Episodic returns the episodic block's client.
func (c *Client) Episodic() episodicv1.EpisodicClient { return episodicv1.NewEpisodicClient(c.conn) }

// Semantic returns the semantic block's client.
func (c *Client) Semantic() semanticv1.SemanticClient { return semanticv1.NewSemanticClient(c.conn) }

// Artifact returns the artifact block's client. See also PutArtifact,
// OpenArtifact and ListArtifacts.
func (c *Client) Artifact() artifactv1.ArtifactClient { return artifactv1.NewArtifactClient(c.conn) }

// Lease returns the lease block's client.
func (c *Client) Lease() leasev1.LeaseClient { return leasev1.NewLeaseClient(c.conn) }

// Graph returns the graph block's client.
func (c *Client) Graph() graphv1.GraphClient { return graphv1.NewGraphClient(c.conn) }

// Admin returns the admin service's client.
func (c *Client) Admin() adminv1.AdminClient { return adminv1.NewAdminClient(c.conn) }
