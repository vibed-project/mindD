// Package edge checks a caller's token with mindd before the context plane
// does any work for it, so that a bad token is refused at once and in one
// place, not as a failure of every read.
//
// mindd still authorizes every read: the check decides only whether a call
// starts. It asks Admin/WhoAmI and keeps the answer, keyed by a hash of the
// token, for at most TTL and never past the token's expiry.
package edge

import (
	"context"
	"crypto/sha256"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	adminv1 "github.com/vibed-project/mindD/gen/mindd/admin/v1"
	"github.com/vibed-project/mindD/pkg/client"
)

// TTL is the longest an accepted token is trusted without asking mindd again.
// It bounds how long a token stays usable here after mindd stops accepting it.
const TTL = time.Minute

// MaxEntries bounds the cache. When it is full of live entries, one is dropped.
const MaxEntries = 10000

// callTimeout bounds one WhoAmI call.
const callTimeout = 5 * time.Second

// Results counted by Recorder.
const (
	ResultCached      = "cached"
	ResultVerified    = "verified"
	ResultRejected    = "rejected"
	ResultError       = "error"
	ResultUnsupported = "unsupported"
)

// WhoAmIFunc asks mindd who a token belongs to.
type WhoAmIFunc func(ctx context.Context, token string) (*adminv1.WhoAmIResponse, error)

// ClientWhoAmI asks through c, sending token on that call only.
func ClientWhoAmI(c *client.Client) WhoAmIFunc {
	return func(ctx context.Context, token string) (*adminv1.WhoAmIResponse, error) {
		return c.Admin().WhoAmI(client.WithCallToken(ctx, token), &adminv1.WhoAmIRequest{})
	}
}

// Checker checks tokens with mindd. It is safe for concurrent use.
type Checker struct {
	WhoAmI WhoAmIFunc
	// Recorder, if set, is told the result of every check.
	Recorder func(result string)
	Logger   *slog.Logger

	now   func() time.Time
	mu    sync.Mutex
	cache map[[sha256.Size]byte]entry
	// warned is set once the server has been found to lack WhoAmI.
	warned atomic.Bool
}

type entry struct {
	caller *adminv1.WhoAmIResponse // nil when the server has no WhoAmI
	until  time.Time
}

// Check returns the caller a token belongs to. A token mindd refuses is
// Unauthenticated; when mindd cannot be asked, the error says so with its own
// code. Against a server that predates WhoAmI every token passes with a nil
// caller, and mindd's check on each read is the only one.
func (c *Checker) Check(ctx context.Context, token string) (*adminv1.WhoAmIResponse, error) {
	if token == "" {
		return nil, status.Error(codes.Unauthenticated, "a mindD capability token is required")
	}
	now := c.clock()
	key := sha256.Sum256([]byte(token))
	c.mu.Lock()
	if e, ok := c.cache[key]; ok && now.Before(e.until) {
		c.mu.Unlock()
		c.record(ResultCached)
		return e.caller, nil
	}
	c.mu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	me, err := c.WhoAmI(ctx, token)
	switch status.Code(err) {
	case codes.OK:
	case codes.Unimplemented:
		if !c.warned.Swap(true) && c.Logger != nil {
			c.Logger.Warn("mindd has no Admin/WhoAmI (older than this mindd-context): tokens are checked by mindd on each read only")
		}
		c.record(ResultUnsupported)
		c.store(key, entry{until: now.Add(TTL)}, now)
		return nil, nil
	case codes.Unauthenticated:
		c.record(ResultRejected)
		return nil, status.Error(codes.Unauthenticated, status.Convert(err).Message())
	default:
		c.record(ResultError)
		return nil, status.Errorf(status.Code(err), "checking the token with mindd: %s", status.Convert(err).Message())
	}
	c.record(ResultVerified)
	until := now.Add(TTL)
	if exp := me.GetExpiresAt(); exp != nil && exp.AsTime().Before(until) {
		until = exp.AsTime()
	}
	if until.After(now) {
		c.store(key, entry{caller: me, until: until}, now)
	}
	return me, nil
}

func (c *Checker) store(key [sha256.Size]byte, e entry, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cache == nil {
		c.cache = map[[sha256.Size]byte]entry{}
	}
	if len(c.cache) >= MaxEntries {
		for k, old := range c.cache {
			if !now.Before(old.until) {
				delete(c.cache, k)
			}
		}
		for k := range c.cache {
			if len(c.cache) < MaxEntries {
				break
			}
			delete(c.cache, k)
		}
	}
	c.cache[key] = e
}

func (c *Checker) clock() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

func (c *Checker) record(result string) {
	if c.Recorder != nil {
		c.Recorder(result)
	}
}

type callerKey struct{}

// WithCaller attaches a checked caller to ctx.
func WithCaller(ctx context.Context, me *adminv1.WhoAmIResponse) context.Context {
	return context.WithValue(ctx, callerKey{}, me)
}

// CallerFrom returns the caller WithCaller attached, or nil.
func CallerFrom(ctx context.Context) *adminv1.WhoAmIResponse {
	me, _ := ctx.Value(callerKey{}).(*adminv1.WhoAmIResponse)
	return me
}
