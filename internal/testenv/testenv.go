// Package testenv starts a real mindd in process for tests of its clients.
//
// It is for tests only. It sits outside the context plane's import boundary
// (it imports the server), so plane packages may use it from _test.go files
// but never from their own code.
package testenv

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/admin"
	"github.com/vibed-project/mindD/internal/artifact"
	artifactmem "github.com/vibed-project/mindD/internal/artifact/drivers/memory"
	"github.com/vibed-project/mindD/internal/auth"
	"github.com/vibed-project/mindD/internal/config"
	"github.com/vibed-project/mindD/internal/episodic"
	episodicmem "github.com/vibed-project/mindD/internal/episodic/drivers/memory"
	"github.com/vibed-project/mindD/internal/graph"
	graphmem "github.com/vibed-project/mindD/internal/graph/drivers/memory"
	"github.com/vibed-project/mindD/internal/kv"
	kvmem "github.com/vibed-project/mindD/internal/kv/drivers/memory"
	"github.com/vibed-project/mindD/internal/lease"
	leasemem "github.com/vibed-project/mindD/internal/lease/drivers/memory"
	"github.com/vibed-project/mindD/internal/obs"
	"github.com/vibed-project/mindD/internal/semantic"
	semanticmem "github.com/vibed-project/mindD/internal/semantic/drivers/memory"
	"github.com/vibed-project/mindD/internal/semantic/embedder"
	"github.com/vibed-project/mindD/internal/server"
	"github.com/vibed-project/mindD/pkg/client"
)

// Namespaces the server binds, one per block the pipeline uses.
const (
	Artifact = "raw"
	Semantic = "docs"
	Graph    = "knowledge"
	State    = "state"
	Lease    = "locks"
	Audit    = "audit"
	// Namespaces an agent writes to, beside the pipeline's: remembered facts,
	// conversation events and a profile.
	Memory   = "memory"
	Sessions = "sessions"
	Profile  = "profile"
)

// Env is a running server on a loopback TCP port.
type Env struct {
	// Addr is the gRPC address, plaintext.
	Addr string
	sec  string
	t    *testing.T
}

// New starts a server with memory drivers and stops it when the test ends.
func New(t *testing.T) *Env {
	t.Helper()
	sec, pub, err := auth.GeneratePASETOKeyPair()
	require.NoError(t, err)
	verifier, err := auth.NewPASETOVerifier(config.PASETOConfig{PublicKeyHex: pub})
	require.NoError(t, err)
	logs, err := obs.NewLogger(config.LoggingConfig{Level: "error", Format: "json"})
	require.NoError(t, err)

	kvReg := kv.NewRegistry()
	require.NoError(t, kvReg.Bind(State, kvmem.New(kvmem.Options{SweeperInterval: -1})))
	require.NoError(t, kvReg.Bind(Profile, kvmem.New(kvmem.Options{SweeperInterval: -1})))
	epReg := episodic.NewRegistry()
	require.NoError(t, epReg.Bind(Audit, episodicmem.New(episodicmem.Options{})))
	require.NoError(t, epReg.Bind(Sessions, episodicmem.New(episodicmem.Options{})))
	emb, err := embedder.NewFake(embedder.FakeOptions{Dimensions: 16})
	require.NoError(t, err)
	sem, err := semanticmem.New(semanticmem.Options{Dimensions: 16})
	require.NoError(t, err)
	semReg := semantic.NewRegistry()
	require.NoError(t, semReg.Bind(Semantic, semantic.BoundNamespace{Driver: sem, Embedder: emb}))
	mem, err := semanticmem.New(semanticmem.Options{Dimensions: 16})
	require.NoError(t, err)
	require.NoError(t, semReg.Bind(Memory, semantic.BoundNamespace{Driver: mem, Embedder: emb}))
	artReg := artifact.NewRegistry()
	require.NoError(t, artReg.Bind(Artifact, artifactmem.New(artifactmem.Options{})))
	leaseReg := lease.NewRegistry()
	require.NoError(t, leaseReg.Bind(Lease, leasemem.New(leasemem.Options{PollInterval: 10 * time.Millisecond})))
	graphReg := graph.NewRegistry()
	require.NoError(t, graphReg.Bind(Graph, graphmem.New(graphmem.Options{})))

	srv, err := server.New(config.ServerConfig{ShutdownTimeout: 2 * time.Second}, server.Deps{
		Logger: logs.Logger, Verifier: verifier,
		KV: kvReg, Episodic: epReg, Semantic: semReg, Artifact: artReg, Lease: leaseReg, Graph: graphReg,
		Admin: admin.NewService(&config.Config{}, verifier, nil, "test", "none"),
	})
	require.NoError(t, err)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	errs := srv.ServeListener(lis)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		if err := <-errs; err != nil {
			t.Logf("testenv: server stopped with %v", err)
		}
		_ = kvReg.Close()
		_ = epReg.Close()
		_ = semReg.Close()
		_ = artReg.Close()
		_ = leaseReg.Close()
		_ = graphReg.Close()
	})
	return &Env{Addr: lis.Addr().String(), sec: sec, t: t}
}

// Token mints a token for scope.
func (e *Env) Token(scope auth.Scope) string {
	e.t.Helper()
	tok, err := auth.IssuePASETO(e.sec, scope, time.Hour, "tid")
	require.NoError(e.t, err)
	return tok
}

// Client dials the server with a token for scope.
func (e *Env) Client(scope auth.Scope) *client.Client {
	e.t.Helper()
	c, err := client.Dial(context.Background(), e.Addr, client.WithInsecure(), client.WithToken(e.Token(scope)))
	require.NoError(e.t, err)
	e.t.Cleanup(func() { _ = c.Close() })
	return c
}

// IngestScope is what an ingest deployment is given: its namespaces and the ops
// it needs, and nothing administrative.
func IngestScope() auth.Scope {
	return auth.Scope{
		Tenant: "acme", Agent: "ingest",
		NamespacePattern: []string{
			"artifact/" + Artifact, "semantic/" + Semantic, "graph/" + Graph,
			"kv/" + State, "lease/" + Lease, "episodic/" + Audit,
		},
		AllowedOps: []string{"artifact.*", "semantic.*", "graph.*", "kv.*", "lease.*", "episodic.append"},
	}
}

// AdminScope may do anything, for the test to look at what a client wrote.
func AdminScope() auth.Scope {
	return auth.Scope{Tenant: "acme", Agent: "test", NamespacePattern: []string{"*"}, AllowedOps: []string{"*"}}
}
