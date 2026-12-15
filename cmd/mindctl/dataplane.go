package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/vibed-project/mindD/pkg/client"

	adminv1 "github.com/vibed-project/mindD/gen/mindd/admin/v1"
	episodicv1 "github.com/vibed-project/mindD/gen/mindd/episodic/v1"
	graphv1 "github.com/vibed-project/mindD/gen/mindd/graph/v1"
	kvv1 "github.com/vibed-project/mindD/gen/mindd/kv/v1"
	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
)

// connFlags adds the connection flags every data-plane verb shares and returns
// accessors evaluated after fs.Parse. Defaults come from the environment so the
// common case (`mindctl kv get ns key`) needs no flags.
func connFlags(fs *flag.FlagSet) func() (*client.Client, error) {
	addr := fs.String("addr", envOr("MINDD_ADDR", "127.0.0.1:7777"), "server address host:port")
	token := fs.String("token", os.Getenv("MINDD_TOKEN"), "capability token (defaults to $MINDD_TOKEN)")
	useTLS := fs.Bool("tls", false, "dial over TLS")
	return func() (*client.Client, error) {
		if *token == "" {
			return nil, fmt.Errorf("no token: pass --token or set $MINDD_TOKEN")
		}
		return dialServer(*addr, *token, *useTLS)
	}
}

// dialServer is the one way mindctl dials, for its verbs and the MCP server.
func dialServer(addr, token string, useTLS bool) (*client.Client, error) {
	transport := client.WithInsecure()
	if useTLS {
		transport = client.WithTLS(nil)
	}
	return client.Dial(context.Background(), addr, transport, client.WithToken(token))
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// dispatchData routes the data-plane verbs. Returns (handled, exitcode).
func dispatchData(block string, args []string) (bool, int) {
	switch block {
	case "kv":
		return true, cmdKV(args)
	case "semantic":
		return true, cmdSemantic(args)
	case "episodic":
		return true, cmdEpisodic(args)
	case "graph":
		return true, cmdGraph(args)
	case "ns":
		return true, cmdNS(args)
	case "whoami":
		return true, cmdWhoAmI(args)
	}
	return false, 0
}

func cmdKV(args []string) int {
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "usage: mindctl kv (get|put) ...")
		return 2
	}
	sub, rest := args[0], args[1:]
	switch sub {
	case "get":
		fs := flag.NewFlagSet("kv get", flag.ContinueOnError)
		dial := connFlags(fs)
		if err := parseArgs(fs, rest); err != nil {
			return 2
		}
		if fs.NArg() != 2 {
			fmt.Fprintln(os.Stderr, "usage: mindctl kv get <namespace> <key>")
			return 2
		}
		c, err := dial()
		if err != nil {
			return fail(err)
		}
		defer func() { _ = c.Close() }()
		ctx, cancel := ctxWithTimeout()
		defer cancel()
		resp, err := c.KV().Get(ctx, &kvv1.GetRequest{Namespace: fs.Arg(0), Key: fs.Arg(1)})
		if err != nil {
			return fail(err)
		}
		if !resp.GetFound() {
			fmt.Fprintln(os.Stderr, "not found")
			return 1
		}
		_, _ = os.Stdout.Write(resp.GetValue())
		fmt.Println()
		return 0
	case "put":
		fs := flag.NewFlagSet("kv put", flag.ContinueOnError)
		dial := connFlags(fs)
		ttl := fs.Duration("ttl", 0, "time-to-live (0 = no expiry)")
		if err := parseArgs(fs, rest); err != nil {
			return 2
		}
		if fs.NArg() != 3 {
			fmt.Fprintln(os.Stderr, "usage: mindctl kv put <namespace> <key> <value> [--ttl 5m]")
			return 2
		}
		c, err := dial()
		if err != nil {
			return fail(err)
		}
		defer func() { _ = c.Close() }()
		ctx, cancel := ctxWithTimeout()
		defer cancel()
		req := &kvv1.PutRequest{Namespace: fs.Arg(0), Key: fs.Arg(1), Value: []byte(fs.Arg(2))}
		if *ttl > 0 {
			req.Ttl = durationpb.New(*ttl)
		}
		resp, err := c.KV().Put(ctx, req)
		if err != nil {
			return fail(err)
		}
		fmt.Printf("ok version=%d\n", resp.GetVersion())
		return 0
	default:
		fmt.Fprintln(os.Stderr, "usage: mindctl kv (get|put) ...")
		return 2
	}
}

func cmdSemantic(args []string) int {
	if len(args) < 1 || args[0] != "search" {
		fmt.Fprintln(os.Stderr, "usage: mindctl semantic search <namespace> <query> [--top-k 10] [--filter k=v,...]")
		return 2
	}
	fs := flag.NewFlagSet("semantic search", flag.ContinueOnError)
	dial := connFlags(fs)
	topK := fs.Uint("top-k", 10, "number of hits")
	filter := fs.String("filter", "", "exact-match metadata filter, e.g. topic=food,lang=en")
	if err := parseArgs(fs, args[1:]); err != nil {
		return 2
	}
	if fs.NArg() != 2 {
		fmt.Fprintln(os.Stderr, "usage: mindctl semantic search <namespace> <query> [--top-k 10] [--filter k=v,...]")
		return 2
	}
	c, err := dial()
	if err != nil {
		return fail(err)
	}
	defer func() { _ = c.Close() }()
	ctx, cancel := ctxWithTimeout()
	defer cancel()
	resp, err := c.Semantic().Search(ctx, &semanticv1.SearchRequest{
		Namespace: fs.Arg(0), QueryText: fs.Arg(1), TopK: uint32(*topK), Filter: parseKV(*filter),
	})
	if err != nil {
		return fail(err)
	}
	for _, hit := range resp.GetHits() {
		fmt.Printf("%s\t%.4f\n", hit.GetRecord().GetId(), hit.GetScore())
	}
	return 0
}

func cmdEpisodic(args []string) int {
	if len(args) < 1 || args[0] != "tail" {
		fmt.Fprintln(os.Stderr, "usage: mindctl episodic tail <namespace> [--historical] [--after-cursor N]")
		return 2
	}
	fs := flag.NewFlagSet("episodic tail", flag.ContinueOnError)
	dial := connFlags(fs)
	historical := fs.Bool("historical", false, "replay history before going live")
	after := fs.Uint64("after-cursor", 0, "start after this cursor")
	if err := parseArgs(fs, args[1:]); err != nil {
		return 2
	}
	if fs.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "usage: mindctl episodic tail <namespace> [--historical] [--after-cursor N]")
		return 2
	}
	c, err := dial()
	if err != nil {
		return fail(err)
	}
	defer func() { _ = c.Close() }()
	// Tail is a live stream; run until interrupted.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	stream, err := c.Episodic().Tail(ctx, &episodicv1.TailRequest{
		Namespace: fs.Arg(0), IncludeHistorical: *historical, AfterCursor: *after,
	})
	if err != nil {
		return fail(err)
	}
	for {
		ev, err := stream.Recv()
		if err != nil {
			if ctx.Err() != nil {
				return 0 // clean interrupt
			}
			return fail(err)
		}
		fmt.Printf("%d\t%s\t%s\t%s\t%s\n",
			ev.GetCursor(), ev.GetTimestamp().AsTime().Format(time.RFC3339),
			ev.GetType(), ev.GetRole(), string(ev.GetPayload()))
	}
}

func cmdGraph(args []string) int {
	if len(args) < 1 || args[0] != "neighbors" {
		fmt.Fprintln(os.Stderr, "usage: mindctl graph neighbors <namespace> <node-id> [--limit N] [--edge-types a,b]")
		return 2
	}
	fs := flag.NewFlagSet("graph neighbors", flag.ContinueOnError)
	dial := connFlags(fs)
	limit := fs.Uint("limit", 0, "max neighbors (0 = server default)")
	edgeTypes := fs.String("edge-types", "", "comma-separated edge types to follow")
	if err := parseArgs(fs, args[1:]); err != nil {
		return 2
	}
	if fs.NArg() != 2 {
		fmt.Fprintln(os.Stderr, "usage: mindctl graph neighbors <namespace> <node-id> [--limit N] [--edge-types a,b]")
		return 2
	}
	c, err := dial()
	if err != nil {
		return fail(err)
	}
	defer func() { _ = c.Close() }()
	ctx, cancel := ctxWithTimeout()
	defer cancel()
	resp, err := c.Graph().Neighbors(ctx, &graphv1.NeighborsRequest{
		Namespace: fs.Arg(0), NodeId: fs.Arg(1), Limit: uint32(*limit), EdgeTypes: splitCSV(*edgeTypes),
	})
	if err != nil {
		return fail(err)
	}
	for _, e := range resp.GetEdges() {
		fmt.Printf("edge\t%s\t%s\t%s->%s\n", e.GetId(), e.GetType(), e.GetFrom(), e.GetTo())
	}
	for _, n := range resp.GetNodes() {
		fmt.Printf("node\t%s\t%s\n", n.GetId(), strings.Join(n.GetLabels(), ","))
	}
	return 0
}

func cmdNS(args []string) int {
	if len(args) < 1 || args[0] != "ls" {
		fmt.Fprintln(os.Stderr, "usage: mindctl ns ls")
		return 2
	}
	fs := flag.NewFlagSet("ns ls", flag.ContinueOnError)
	dial := connFlags(fs)
	if err := parseArgs(fs, args[1:]); err != nil {
		return 2
	}
	c, err := dial()
	if err != nil {
		return fail(err)
	}
	defer func() { _ = c.Close() }()
	ctx, cancel := ctxWithTimeout()
	defer cancel()
	resp, err := c.Admin().ListNamespaces(ctx, &adminv1.ListNamespacesRequest{})
	if err != nil {
		return fail(err)
	}
	fmt.Printf("# mindd %s (%s)\n", resp.GetServer().GetVersion(), resp.GetServer().GetCommit())
	fmt.Printf("%-10s %-16s %-14s %-9s %s\n", "BLOCK", "NAME", "BACKEND", "DRIVER", "ITEMS")
	for _, ns := range resp.GetNamespaces() {
		items := "-"
		if ns.GetHasCount() {
			items = fmt.Sprintf("%d", ns.GetItemCount())
		}
		fmt.Printf("%-10s %-16s %-14s %-9s %s\n",
			ns.GetBlock(), ns.GetName(), ns.GetBackend(), ns.GetDriver(), items)
	}
	return 0
}

func ctxWithTimeout() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 15*time.Second)
}

func fail(err error) int {
	fmt.Fprintln(os.Stderr, "error:", err)
	return 1
}

// parseArgs parses a flag set while tolerating flags placed after the
// positional args (the stdlib flag package stops at the first positional). It
// moves the flag section — everything from the first "-"-prefixed token — ahead
// of the positionals, so both `kv put ns k v --ttl 5m` and `kv put --ttl 5m ns k
// v` work. fs.Args() afterwards holds just the positionals.
func parseArgs(fs *flag.FlagSet, args []string) error {
	var pos, flags []string
	seen := false
	for _, a := range args {
		if !seen && strings.HasPrefix(a, "-") {
			seen = true
		}
		if seen {
			flags = append(flags, a)
		} else {
			pos = append(pos, a)
		}
	}
	return fs.Parse(append(flags, pos...))
}

// parseKV parses "k=v,k2=v2" into a map. Empty input yields nil.
func parseKV(s string) map[string]string {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	out := map[string]string{}
	for _, pair := range strings.Split(s, ",") {
		if k, v, ok := strings.Cut(strings.TrimSpace(pair), "="); ok {
			out[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	return out
}

// cmdWhoAmI prints what the server says the token allows.
func cmdWhoAmI(args []string) int {
	fs := flag.NewFlagSet("whoami", flag.ContinueOnError)
	dial := connFlags(fs)
	if err := parseArgs(fs, args); err != nil {
		return 2
	}
	c, err := dial()
	if err != nil {
		return fail(err)
	}
	defer func() { _ = c.Close() }()
	ctx, cancel := ctxWithTimeout()
	defer cancel()
	me, err := c.Admin().WhoAmI(ctx, &adminv1.WhoAmIRequest{})
	if err != nil {
		return fail(err)
	}
	row := func(name, value string) {
		if value != "" {
			fmt.Printf("%-18s %s\n", name, value)
		}
	}
	row("tenant", me.GetTenant())
	row("agent", me.GetAgent())
	row("subject", me.GetSubject())
	row("issuer", me.GetIssuer())
	row("token id", me.GetTokenId())
	if me.GetExpiresAt() != nil {
		row("expires", me.GetExpiresAt().AsTime().Format(time.RFC3339))
	}
	row("namespaces", strings.Join(me.GetNamespaces(), ", "))
	row("ops", strings.Join(me.GetOps(), ", "))
	for _, r := range me.GetKeyPrefixes() {
		row("key prefixes", r.GetNamespacePattern()+" = "+strings.Join(r.GetPrefixes(), ", "))
	}
	row("tenant isolation", fmt.Sprint(me.GetTenantIsolation()))
	row("server enforces", strings.Join(me.GetFeatures(), ", "))
	return 0
}
