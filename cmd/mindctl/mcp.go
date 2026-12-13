package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/vibed-project/mindD/internal/mcptools"
	"github.com/vibed-project/mindD/internal/version"
)

// cmdMCP runs an MCP (Model Context Protocol) server over stdio that exposes
// the curated memory-tool set (internal/mcptools) to LLM hosts (Claude
// Desktop, Cursor, …). It's pure protocol translation: every tool proxies to
// the mindd gRPC API under the single capability token the client was dialed
// with, so the capability check + policy engine run server-side unchanged.
func cmdMCP(args []string) int {
	fs := flag.NewFlagSet("mcp", flag.ContinueOnError)
	addr := fs.String("addr", mcpEnvOr("MINDD_ADDR", "127.0.0.1:7777"), "server address host:port")
	token := fs.String("token", os.Getenv("MINDD_TOKEN"), "capability token (defaults to $MINDD_TOKEN)")
	useTLS := fs.Bool("tls", false, "dial the server over TLS")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *token == "" {
		fmt.Fprintln(os.Stderr, "mcp: no token: pass --token or set $MINDD_TOKEN")
		return 2
	}

	c, err := dialServer(*addr, *token, *useTLS)
	if err != nil {
		fmt.Fprintln(os.Stderr, "mcp: dial:", err)
		return 1
	}
	defer func() { _ = c.Close() }()

	server := mcp.NewServer(&mcp.Implementation{
		Name:    "mindd",
		Title:   "mindd memory",
		Version: version.Version,
	}, nil)
	mcptools.Register(server, c, mcptools.Options{})

	// Run over stdio; blocks until the host disconnects (EOF) or the process is
	// signalled. stdout is the JSON-RPC channel, so all diagnostics go to stderr.
	ctx, stop := signalContext()
	defer stop()
	if err := server.Run(ctx, &mcp.StdioTransport{}); err != nil && ctx.Err() == nil {
		fmt.Fprintln(os.Stderr, "mcp: server:", err)
		return 1
	}
	return 0
}

func mcpEnvOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// signalContext cancels on Ctrl-C / SIGTERM so the stdio server shuts down
// cleanly when the host goes away.
func signalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}
