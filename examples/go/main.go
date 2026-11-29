// Command tour writes to and reads from each of mindd's six building blocks
// with the Go client. It uses the namespaces of configs/example.yaml.
//
//	make run-dev mindctl   # run-dev stays in the foreground; use two terminals
//	# the development signing key, from the comment in configs/example.yaml
//	export MINDD_PASETO_SECRET_HEX=...
//	export MINDD_TOKEN=$(./bin/mindctl token issue --tenant acme \
//	  --ns 'kv/*,episodic/*,semantic/*,artifact/*,lease/*,graph/*' --ops '*')
//	go run ./examples/go
package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	artifactv1 "github.com/vibed-project/mindD/gen/mindd/artifact/v1"
	episodicv1 "github.com/vibed-project/mindD/gen/mindd/episodic/v1"
	graphv1 "github.com/vibed-project/mindD/gen/mindd/graph/v1"
	kvv1 "github.com/vibed-project/mindD/gen/mindd/kv/v1"
	leasev1 "github.com/vibed-project/mindD/gen/mindd/lease/v1"
	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
	"github.com/vibed-project/mindD/pkg/client"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	addr := os.Getenv("MINDD_ADDR")
	if addr == "" {
		addr = "127.0.0.1:7777"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Plaintext suits a local server. Use client.WithTLS for anything remote.
	c, err := client.Dial(ctx, addr,
		client.WithInsecure(),
		client.WithTokenSource(client.EnvToken("MINDD_TOKEN")))
	if err != nil {
		return err
	}
	defer func() { _ = c.Close() }()

	for _, step := range []struct {
		block string
		run   func(context.Context, *client.Client) (string, error)
	}{
		{"kv", kvStep},
		{"episodic", episodicStep},
		{"semantic", semanticStep},
		{"artifact", artifactStep},
		{"lease", leaseStep},
		{"graph", graphStep},
	} {
		out, err := step.run(ctx, c)
		if err != nil {
			return fmt.Errorf("%s: %w", step.block, err)
		}
		fmt.Printf("%-9s %s\n", step.block, out)
	}
	return nil
}

func kvStep(ctx context.Context, c *client.Client) (string, error) {
	if _, err := c.KV().Put(ctx, &kvv1.PutRequest{
		Namespace: "scratchpad", Key: "tour/greeting", Value: []byte("hello"),
	}); err != nil {
		return "", err
	}
	var items []string
	for item, err := range c.ScanKV(ctx, &kvv1.ScanRequest{
		Namespace: "scratchpad", KeyPrefix: "tour/", IncludeValues: true,
	}) {
		if err != nil {
			return "", err
		}
		items = append(items, fmt.Sprintf("%s=%s", item.GetKey(), item.GetValue()))
	}
	return strings.Join(items, " "), nil
}

func episodicStep(ctx context.Context, c *client.Client) (string, error) {
	appended, err := c.Episodic().Append(ctx, &episodicv1.AppendRequest{
		Namespace: "events", Type: "message", Role: "user", Payload: []byte("hi"),
		// The dedup key makes this append safe to repeat.
		DedupKey: "tour-1",
	})
	if err != nil {
		return "", err
	}
	cursor := appended.GetEvent().GetCursor()
	for ev, err := range c.RangeEvents(ctx, &episodicv1.RangeRequest{
		Namespace: "events", AfterCursor: cursor - 1, Limit: 1,
	}) {
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s: %s", ev.GetRole(), ev.GetPayload()), nil
	}
	return "", fmt.Errorf("event %d not found", cursor)
}

func semanticStep(ctx context.Context, c *client.Client) (string, error) {
	if _, err := c.Semantic().Upsert(ctx, &semanticv1.UpsertRequest{
		Namespace: "notes",
		Records:   []*semanticv1.Record{{Id: "tour-note", Content: "mindd stores agent memory"}},
	}); err != nil {
		return "", err
	}
	found, err := c.Semantic().Search(ctx, &semanticv1.SearchRequest{
		Namespace: "notes", QueryText: "mindd stores agent memory", TopK: 1,
	})
	if err != nil {
		return "", err
	}
	if len(found.GetHits()) == 0 {
		return "", fmt.Errorf("no hits")
	}
	return found.GetHits()[0].GetRecord().GetContent(), nil
}

func artifactStep(ctx context.Context, c *client.Client) (string, error) {
	ref, err := c.PutArtifact(ctx,
		&artifactv1.PutInit{Namespace: "blobs", Id: "tour.txt", ContentType: "text/plain"},
		strings.NewReader("a small blob"))
	if err != nil {
		return "", err
	}
	_, r, err := c.OpenArtifact(ctx, "blobs", ref.GetId())
	if err != nil {
		return "", err
	}
	defer func() { _ = r.Close() }()
	data, err := io.ReadAll(r)
	return string(data), err
}

func leaseStep(ctx context.Context, c *client.Client) (string, error) {
	acquired, err := c.Lease().Acquire(ctx, &leasev1.AcquireRequest{
		Namespace: "locks", Key: "tour", Ttl: durationpb.New(30 * time.Second),
	})
	if err != nil {
		return "", err
	}
	if _, err := c.Lease().Release(ctx, &leasev1.ReleaseRequest{
		Namespace: "locks", Key: "tour", HolderId: acquired.GetHandle().GetHolderId(),
	}); err != nil {
		return "", err
	}
	return "acquired and released", nil
}

func graphStep(ctx context.Context, c *client.Client) (string, error) {
	if _, err := c.Graph().UpsertNodes(ctx, &graphv1.UpsertNodesRequest{
		Namespace: "knowledge",
		Nodes:     []*graphv1.Node{{Id: "tour-node", Labels: []string{"Example"}}},
	}); err != nil {
		return "", err
	}
	node, err := c.Graph().GetNode(ctx, &graphv1.GetNodeRequest{Namespace: "knowledge", Id: "tour-node"})
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s %v", node.GetId(), node.GetLabels()), nil
}
