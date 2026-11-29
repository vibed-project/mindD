package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"

	artifactv1 "github.com/vibed-project/mindD/gen/mindd/artifact/v1"
	episodicv1 "github.com/vibed-project/mindD/gen/mindd/episodic/v1"
	kvv1 "github.com/vibed-project/mindD/gen/mindd/kv/v1"
	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
)

// The iterators below start the RPC when ranged over, and again each time they
// are ranged over. A failure is yielded once, with a nil item, and ends the
// sequence. Leaving the loop early cancels the stream.

// ScanKV iterates over a KV Scan.
func (c *Client) ScanKV(ctx context.Context, req *kvv1.ScanRequest) iter.Seq2[*kvv1.KVItem, error] {
	return stream(ctx, func(ctx context.Context) (func() (*kvv1.KVItem, error), error) {
		s, err := c.KV().Scan(ctx, req)
		if err != nil {
			return nil, err
		}
		return s.Recv, nil
	})
}

// RangeEvents iterates over an Episodic Range.
func (c *Client) RangeEvents(ctx context.Context, req *episodicv1.RangeRequest) iter.Seq2[*episodicv1.Event, error] {
	return stream(ctx, func(ctx context.Context) (func() (*episodicv1.Event, error), error) {
		s, err := c.Episodic().Range(ctx, req)
		if err != nil {
			return nil, err
		}
		return s.Recv, nil
	})
}

// TailEvents iterates over an Episodic Tail. It follows the log until the loop
// is left or ctx is done; the latter is yielded as an error.
func (c *Client) TailEvents(ctx context.Context, req *episodicv1.TailRequest) iter.Seq2[*episodicv1.Event, error] {
	return stream(ctx, func(ctx context.Context) (func() (*episodicv1.Event, error), error) {
		s, err := c.Episodic().Tail(ctx, req)
		if err != nil {
			return nil, err
		}
		return s.Recv, nil
	})
}

// ScanRecords iterates over a Semantic Scan.
func (c *Client) ScanRecords(ctx context.Context, req *semanticv1.ScanRequest) iter.Seq2[*semanticv1.Record, error] {
	return stream(ctx, func(ctx context.Context) (func() (*semanticv1.Record, error), error) {
		s, err := c.Semantic().Scan(ctx, req)
		if err != nil {
			return nil, err
		}
		return s.Recv, nil
	})
}

// ListArtifacts iterates over an Artifact List.
func (c *Client) ListArtifacts(ctx context.Context, req *artifactv1.ListRequest) iter.Seq2[*artifactv1.ArtifactMeta, error] {
	return stream(ctx, func(ctx context.Context) (func() (*artifactv1.ArtifactMeta, error), error) {
		s, err := c.Artifact().List(ctx, req)
		if err != nil {
			return nil, err
		}
		return s.Recv, nil
	})
}

func stream[T any](ctx context.Context, open func(context.Context) (func() (*T, error), error)) iter.Seq2[*T, error] {
	return func(yield func(*T, error) bool) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		recv, err := open(ctx)
		if err != nil {
			yield(nil, err)
			return
		}
		for {
			item, err := recv()
			if errors.Is(err, io.EOF) {
				return
			}
			if err != nil {
				yield(nil, err)
				return
			}
			if !yield(item, nil) {
				return
			}
		}
	}
}

// artifactChunkSize keeps each message well under gRPC's 4 MiB default limit.
const artifactChunkSize = 256 << 10

// PutArtifact uploads everything r yields as one artifact. If reading r fails,
// the upload is cancelled and nothing is stored.
func (c *Client) PutArtifact(ctx context.Context, init *artifactv1.PutInit, r io.Reader) (*artifactv1.ArtifactRef, error) {
	// Cancelling is what aborts a failed upload. Closing the stream instead
	// would tell the server that the truncated data is complete.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	up, err := c.Artifact().Put(ctx)
	if err != nil {
		return nil, err
	}
	// send reports false once the server has ended the stream. The reason is
	// then in the response.
	send := func(req *artifactv1.PutRequest) (bool, error) {
		err := up.Send(req)
		if errors.Is(err, io.EOF) {
			return false, nil
		}
		return err == nil, err
	}

	open, err := send(&artifactv1.PutRequest{Body: &artifactv1.PutRequest_Init{Init: init}})
	if err != nil {
		return nil, err
	}
	for open {
		// A new buffer each time: gRPC may still hold a sent message.
		buf := make([]byte, artifactChunkSize)
		n, readErr := r.Read(buf)
		if n > 0 {
			open, err = send(&artifactv1.PutRequest{
				Body: &artifactv1.PutRequest_Chunk{Chunk: &artifactv1.PutChunk{Data: buf[:n]}},
			})
			if err != nil {
				return nil, err
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return nil, fmt.Errorf("client: read artifact data: %w", readErr)
		}
	}
	resp, err := up.CloseAndRecv()
	if err != nil {
		return nil, err
	}
	return resp.GetRef(), nil
}

// OpenArtifact returns an artifact's metadata and a reader over its content.
// The caller must close the reader. ctx bounds the whole download, not just
// the opening of it.
func (c *Client) OpenArtifact(ctx context.Context, namespace, id string) (*artifactv1.ArtifactMeta, io.ReadCloser, error) {
	ctx, cancel := context.WithCancel(ctx)
	down, err := c.Artifact().Get(ctx, &artifactv1.GetRequest{Namespace: namespace, Id: id})
	if err != nil {
		cancel()
		return nil, nil, err
	}
	first, err := down.Recv()
	if err != nil {
		cancel()
		if errors.Is(err, io.EOF) {
			err = errors.New("client: artifact stream ended before its header")
		}
		return nil, nil, err
	}
	header := first.GetHeader()
	if header == nil {
		cancel()
		return nil, nil, errors.New("client: artifact stream did not start with a header")
	}
	return header.GetMeta(), &artifactReader{recv: down.Recv, cancel: cancel}, nil
}

var errReaderClosed = errors.New("client: artifact reader is closed")

type artifactReader struct {
	recv   func() (*artifactv1.GetResponse, error)
	cancel context.CancelFunc
	rest   []byte
	err    error // sticky
}

func (r *artifactReader) Read(p []byte) (int, error) {
	for len(r.rest) == 0 {
		if r.err != nil {
			return 0, r.err
		}
		msg, err := r.recv()
		switch {
		case err != nil:
			r.err = err // io.EOF when the download is complete
		case msg.GetChunk() == nil:
			r.err = errors.New("client: artifact stream sent a second header")
		default:
			r.rest = msg.GetChunk().GetData()
		}
	}
	n := copy(p, r.rest)
	r.rest = r.rest[n:]
	return n, nil
}

func (r *artifactReader) Close() error {
	r.cancel()
	r.rest, r.err = nil, errReaderClosed
	return nil
}
