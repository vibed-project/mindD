// Package push is the ingest connector for a system that sends its documents
// itself, over HTTP, instead of being read.
//
// A push is processed while the sender waits: a 200 answer means the content
// is stored and indexed (or was already). A 503 asks the sender to push again
// later; mindd-ingest keeps no queue of its own, so retrying is the sender's
// job, as with any webhook. The source is never synced.
//
//	connector: push
//	options:
//	  token_env: HANDBOOK_PUSH_TOKEN   # required: the sender's bearer secret, from the environment
//	  uri_base: https://wiki.example.com/pages/   # default: push://<source>/<id>
//
// The routes, on mindd-ingest's listen.http address:
//
//	PUT    /v1/sources/{source}/items/{id...}   body: the content; Content-Type names it
//	DELETE /v1/sources/{source}/items/{id...}
//
// The id is the rest of the path, slashes included. Optional request headers:
// X-Mindd-Revision (default: the content's SHA-256, so pushing the same bytes
// again changes nothing) and X-Mindd-Uri (the item's link).
package push

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"os"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/vibed-project/mindD/internal/ingest"
)

// Name is the connector's name in ingest.yaml.
const Name = "push"

// minTokenLen keeps out secrets short enough to guess.
const minTokenLen = 16

// maxIDLen bounds an item id, in bytes.
const maxIDLen = 1024

func init() {
	ingest.RegisterConnector(Name, func(_ context.Context, options map[string]any) (ingest.Connector, error) {
		var o Options
		if err := ingest.DecodeOptions(options, &o); err != nil {
			return nil, err
		}
		return New(o)
	})
}

// Options configure the connector.
type Options struct {
	TokenEnv string `json:"token_env"`
	URIBase  string `json:"uri_base"`
}

// Connector holds a push source's secret. Its items arrive through Handler.
type Connector struct {
	opts  Options
	token []byte
}

// New reads the sender's secret from the environment.
func New(o Options) (*Connector, error) {
	if o.TokenEnv == "" {
		return nil, errors.New("token_env is required: a push source always authenticates its sender")
	}
	tok := strings.TrimSpace(os.Getenv(o.TokenEnv))
	if tok == "" {
		return nil, fmt.Errorf("token_env: environment variable %s is empty or unset", o.TokenEnv)
	}
	if len(tok) < minTokenLen {
		return nil, fmt.Errorf("token_env: the secret in %s is shorter than %d characters", o.TokenEnv, minTokenLen)
	}
	return &Connector{opts: o, token: []byte(tok)}, nil
}

// ReceivesPushes marks the connector as an ingest.Pusher.
func (c *Connector) ReceivesPushes() {}

// Discover finds nothing: a push source's items arrive on their own.
func (c *Connector) Discover(_ context.Context, cursor string, _ func(ingest.Item) error) (string, error) {
	return cursor, nil
}

type bodyKey struct{}

// Fetch returns the content of the push being processed. Pushed content is not
// kept beyond its request, so outside one there is nothing to read.
func (c *Connector) Fetch(ctx context.Context, it ingest.Item) (io.ReadCloser, error) {
	if b, ok := ctx.Value(bodyKey{}).(pushed); ok && b.id == it.ID && b.rev == it.Rev {
		return io.NopCloser(bytes.NewReader(b.data)), nil
	}
	return nil, ingest.Permanent(fmt.Errorf("%s was pushed and is not kept; push it again", it.ID))
}

type pushed struct {
	id, rev string
	data    []byte
}

func (c *Connector) uri(source, id string) string {
	parts := strings.Split(id, "/")
	for i, s := range parts {
		parts[i] = url.PathEscape(s)
	}
	if c.opts.URIBase != "" {
		return strings.TrimRight(c.opts.URIBase, "/") + "/" + strings.Join(parts, "/")
	}
	return "push://" + source + "/" + strings.Join(parts, "/")
}

func (c *Connector) authorized(r *http.Request) bool {
	scheme, tok, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(strings.TrimSpace(tok)), c.token) == 1
}

// source is one push source as the handler serves it.
type source struct {
	eng  *ingest.Engine
	conn *Connector
	sem  chan struct{} // at most Config.Workers pushes processed at once
}

// Handler serves the push routes for the given engines; engines whose
// connector is not this package's are refused.
func Handler(engines []*ingest.Engine, log *slog.Logger) (http.Handler, error) {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	sources := map[string]*source{}
	for _, e := range engines {
		c, ok := e.Connector.(*Connector)
		if !ok {
			return nil, fmt.Errorf("source %q: connector is not %s", e.Config.Source, Name)
		}
		sources[e.Config.Source] = &source{eng: e, conn: c, sem: make(chan struct{}, max(1, e.Config.Workers))}
	}
	h := &handler{sources: sources, log: log}
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /v1/sources/{source}/items/{id...}", h.serve)
	mux.HandleFunc("DELETE /v1/sources/{source}/items/{id...}", h.serve)
	return mux, nil
}

type handler struct {
	sources map[string]*source
	log     *slog.Logger
}

// Response is the JSON body of every answer.
type Response struct {
	Source   string `json:"source,omitempty"`
	ID       string `json:"id,omitempty"`
	Revision string `json:"revision,omitempty"`
	// Outcome is indexed, unchanged, deleted, failed or retry.
	Outcome string `json:"outcome,omitempty"`
	Error   string `json:"error,omitempty"`
}

func reply(w http.ResponseWriter, code int, r Response) {
	w.Header().Set("Content-Type", "application/json")
	if code == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", "5")
	}
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(r)
}

func (h *handler) serve(w http.ResponseWriter, r *http.Request) {
	name, id := r.PathValue("source"), r.PathValue("id")
	src, ok := h.sources[name]
	if !ok {
		reply(w, http.StatusNotFound, Response{Source: name, Error: "no push source by that name"})
		return
	}
	if !src.conn.authorized(r) {
		w.Header().Set("WWW-Authenticate", `Bearer realm="mindd-ingest"`)
		reply(w, http.StatusUnauthorized, Response{Source: name, Error: "a valid bearer secret for this source is required"})
		return
	}
	if err := validID(id); err != nil {
		reply(w, http.StatusBadRequest, Response{Source: name, Error: err.Error()})
		return
	}
	res := Response{Source: name, ID: id}

	// The slot is taken before the body is read, so that at most Workers
	// bodies per source are held in memory at once.
	ctx := r.Context()
	select {
	case src.sem <- struct{}{}:
		defer func() { <-src.sem }()
	case <-ctx.Done():
		return // the sender is gone
	}

	it := ingest.Item{ID: id, Deleted: r.Method == http.MethodDelete}
	if !it.Deleted {
		limit := src.eng.Config.MaxItemBytes
		data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
		var tooBig *http.MaxBytesError
		switch {
		case errors.As(err, &tooBig):
			res.Error = fmt.Sprintf("content is over max_item_bytes %d", limit)
			reply(w, http.StatusRequestEntityTooLarge, res)
			return
		case err != nil:
			res.Error = "reading the content: " + err.Error()
			reply(w, http.StatusBadRequest, res)
			return
		}
		it.Rev = strings.TrimSpace(r.Header.Get("X-Mindd-Revision"))
		if it.Rev == "" {
			sum := sha256.Sum256(data)
			it.Rev = "sha256:" + hex.EncodeToString(sum[:])
		}
		it.ContentType = contentType(r.Header.Get("Content-Type"), id)
		it.Size = int64(len(data))
		it.URI = strings.TrimSpace(r.Header.Get("X-Mindd-Uri"))
		if it.URI == "" {
			it.URI = src.conn.uri(name, id)
		}
		ctx = context.WithValue(ctx, bodyKey{}, pushed{id: id, rev: it.Rev, data: data})
	}
	res.Revision = it.Rev

	// force: a push is a request to process the content, even if an earlier
	// push of the same revision failed.
	out, err := src.eng.Process(ctx, it, true)
	res.Outcome = string(out)
	switch {
	case err == nil:
		reply(w, http.StatusOK, res)
	case out == ingest.OutcomeFailed:
		res.Error = err.Error()
		reply(w, http.StatusUnprocessableEntity, res)
	default:
		if ctx.Err() != nil {
			return // the sender is gone; the item's state holds the attempt
		}
		h.log.Warn("push not processed; the sender is asked to retry", "source", name, "item", id, "error", err.Error())
		res.Outcome = string(ingest.OutcomeRetry)
		res.Error = err.Error()
		reply(w, http.StatusServiceUnavailable, res)
	}
}

func validID(id string) error {
	switch {
	case id == "":
		return errors.New("the item id is empty")
	case len(id) > maxIDLen:
		return fmt.Errorf("the item id is over %d bytes", maxIDLen)
	case !utf8.ValidString(id):
		return errors.New("the item id is not valid UTF-8")
	case strings.IndexFunc(id, unicode.IsControl) >= 0:
		return errors.New("the item id contains a control character")
	}
	return nil
}

// contentType takes the request's Content-Type without parameters, or names
// one from the id's extension when the request gives none or only
// application/octet-stream.
func contentType(header, id string) string {
	if mt, _, err := mime.ParseMediaType(header); err == nil && mt != "application/octet-stream" {
		return mt
	}
	return ingest.ContentTypeOf(id)
}
