package mcptools_test

import (
	"context"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	contextv1 "github.com/vibed-project/mindD/gen/mindd/context/v1"
	"github.com/vibed-project/mindD/internal/mcptools"
	"github.com/vibed-project/mindD/pkg/client"
)

var update = flag.Bool("update", false, "rewrite testdata/tools.golden.json")

type noRecall struct{}

func (noRecall) RecallAs(context.Context, string, *contextv1.RecallRequest) (*contextv1.RecallResponse, error) {
	return &contextv1.RecallResponse{}, nil
}

// TestToolSchemas pins every tool's name, description, annotations and
// schemas. Hosts and models depend on them, so a change must be deliberate:
// run `go test ./internal/mcptools -run TestToolSchemas -update` and review
// the diff.
func TestToolSchemas(t *testing.T) {
	c, err := client.Dial(context.Background(), "127.0.0.1:1", client.WithInsecure()) // never called
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	cs := session(t, c, mcptools.Options{}, func(s *mcp.Server) {
		mcptools.RegisterContext(s, c, noRecall{}, mcptools.ContextOptions{MemoryNamespace: "memory"})
	})
	res, err := cs.ListTools(context.Background(), nil)
	require.NoError(t, err)
	got, err := json.MarshalIndent(res.Tools, "", "  ")
	require.NoError(t, err)
	got = append(got, '\n')

	path := filepath.Join("testdata", "tools.golden.json")
	if *update {
		require.NoError(t, os.MkdirAll("testdata", 0o750))
		require.NoError(t, os.WriteFile(path, got, 0o600))
	}
	want, err := os.ReadFile(path) //nolint:gosec // a test fixture
	require.NoError(t, err, "run with -update to create it")
	assert.JSONEq(t, string(want), string(got), "tool schemas changed: review, then run with -update")
}
