package main

import (
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/vibed-project/mindD/internal/auth"
	"github.com/vibed-project/mindD/internal/version"
)

func main() {
	if len(os.Args) < 2 {
		usage(os.Stderr)
		os.Exit(2)
	}
	switch os.Args[1] {
	case "token":
		if len(os.Args) < 3 {
			usage(os.Stderr)
			os.Exit(2)
		}
		switch os.Args[2] {
		case "issue":
			os.Exit(cmdTokenIssue(os.Args[3:]))
		case "gen-keypair":
			os.Exit(cmdGenKeypair(os.Args[3:]))
		default:
			usage(os.Stderr)
			os.Exit(2)
		}
	case "mcp":
		os.Exit(cmdMCP(os.Args[2:]))
	case "version", "-v", "--version":
		fmt.Println("mindctl", version.String())
	case "-h", "--help", "help":
		usage(os.Stdout)
	default:
		// Data-plane verbs (kv / semantic / episodic / graph / ns) talk to a
		// running server using the capability token mindctl issues.
		if handled, code := dispatchData(os.Args[1], os.Args[2:]); handled {
			os.Exit(code)
		}
		usage(os.Stderr)
		os.Exit(2)
	}
}

func usage(w *os.File) {
	_, _ = fmt.Fprintf(w, `mindctl — mindd CLI

Control plane:
  mindctl token gen-keypair                Mint a PASETO v4.public keypair (hex)
  mindctl token issue [flags]              Mint a dev capability token
  mindctl mcp [flags]                      Run an MCP (stdio) server for LLM hosts
  mindctl version                          Print version

Data plane (needs a running server + a token):
  mindctl kv put <ns> <key> <value> [--ttl 5m]
  mindctl kv get <ns> <key>
  mindctl semantic search <ns> <query> [--top-k 10] [--filter k=v,...]
  mindctl episodic tail <ns> [--historical] [--after-cursor N]
  mindctl graph neighbors <ns> <node-id> [--limit N] [--edge-types a,b]
  mindctl ns ls
  mindctl whoami                           Show what the token allows

Data-plane verbs share --addr (default $MINDD_ADDR or 127.0.0.1:7777),
--token (default $MINDD_TOKEN), and --tls.

Examples:
  mindctl token gen-keypair
  mindctl token issue \
      --secret-key-hex $MINDD_PASETO_SECRET_HEX \
      --tenant acme --agent agent-1 \
      --ns 'kv/scratchpad' --ops kv.get,kv.put,kv.delete,kv.scan --ttl 1h

  export MINDD_TOKEN=$(mindctl token issue --tenant acme --ns 'kv/*' --ops '*')
  mindctl kv put scratchpad hello world
  mindctl kv get scratchpad hello
  mindctl ns ls
`)
}

func cmdGenKeypair(args []string) int {
	fs := flag.NewFlagSet("gen-keypair", flag.ContinueOnError)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	sec, pub, err := auth.GeneratePASETOKeyPair()
	if err != nil {
		fmt.Fprintln(os.Stderr, "gen-keypair:", err)
		return 1
	}
	fmt.Printf("paseto:\n  secret_key_hex: %s\n  public_key_hex: %s\n", sec, pub)
	return 0
}

func cmdTokenIssue(args []string) int {
	fs := flag.NewFlagSet("issue", flag.ContinueOnError)
	var (
		format       = fs.String("format", "paseto", "paseto|jwt")
		secretHex    = fs.String("secret-key-hex", os.Getenv("MINDD_PASETO_SECRET_HEX"), "PASETO v4 secret (hex). Defaults to $MINDD_PASETO_SECRET_HEX")
		jwtSecret    = fs.String("jwt-secret", os.Getenv("MINDD_JWT_SECRET"), "HS256 secret. Defaults to $MINDD_JWT_SECRET")
		tenant       = fs.String("tenant", "", "tenant id (required)")
		agent        = fs.String("agent", "", "agent id: the workload that calls")
		subject      = fs.String("subject", "", "principal the agent acts for, e.g. user:alice or run:42 (default: the agent)")
		nsList       = fs.String("ns", "", "comma-separated namespace patterns, e.g. 'kv/scratchpad,kv/tool-*' (required)")
		opsList      = fs.String("ops", "kv.get,kv.put,kv.delete,kv.scan", "comma-separated allowed ops: <block>.<verb>, <block>.* or *")
		issuer       = fs.String("issuer", "", "issuer name, when signing with the key of one configured in auth.issuers (default: the built-in issuer)")
		audience     = fs.String("audience", "", "aud claim: the service the token is for, checked where auth.audience or the issuer's audience is set (default: none)")
		ttl          = fs.Duration("ttl", time.Hour, "lifetime")
		tokenID      = fs.String("jti", "", "optional token id")
		keyPrefix    repeated
		keyPrefixFor repeated
	)
	fs.Var(&keyPrefix, "key-prefix", "confine the token to keys under this prefix in every namespace (repeatable)")
	fs.Var(&keyPrefixFor, "key-prefix-for", "'<ns-pattern>=<prefix>': confine the token to keys under prefix in the namespaces matching the pattern (repeatable)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *tenant == "" || *nsList == "" {
		fmt.Fprintln(os.Stderr, "--tenant and --ns are required")
		return 2
	}
	scope := auth.Scope{
		Tenant:           *tenant,
		Agent:            *agent,
		NamespacePattern: splitCSV(*nsList),
		AllowedOps:       splitCSV(*opsList),
	}
	kp, err := keyPrefixes(keyPrefix, keyPrefixFor)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	scope.KeyPrefixes = kp
	if bare := auth.BareOps(scope.AllowedOps); len(bare) > 0 {
		fmt.Fprintf(os.Stderr, "warning: bare ops %s grant that verb in every block, including blocks added later; "+
			"prefer <block>.<verb> (kv.get) or <block>.* (kv.*). A server with auth.strict_ops rejects this token.\n",
			strings.Join(bare, ", "))
	}
	opts := []auth.IssueOption{auth.WithSubject(*subject), auth.WithIssuer(*issuer), auth.WithAudience(*audience)}
	var tok string
	switch *format {
	case "paseto":
		if *secretHex == "" {
			fmt.Fprintln(os.Stderr, "--secret-key-hex required (or set $MINDD_PASETO_SECRET_HEX)")
			return 2
		}
		tok, err = auth.IssuePASETO(*secretHex, scope, *ttl, *tokenID, opts...)
	case "jwt":
		if *jwtSecret == "" {
			fmt.Fprintln(os.Stderr, "--jwt-secret required (or set $MINDD_JWT_SECRET)")
			return 2
		}
		tok, err = auth.IssueJWT([]byte(*jwtSecret), scope, *ttl, *tokenID, opts...)
	default:
		fmt.Fprintln(os.Stderr, "unknown --format", *format)
		return 2
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "issue:", err)
		return 1
	}
	fmt.Println(tok)
	return 0
}

// repeated is a flag that may be given several times.
type repeated []string

func (r *repeated) String() string     { return strings.Join(*r, ",") }
func (r *repeated) Set(v string) error { *r = append(*r, v); return nil }

// keyPrefixes builds the key_prefixes claim from --key-prefix (every
// namespace) and --key-prefix-for (one pattern each).
func keyPrefixes(all, perPattern []string) (auth.KeyPrefixes, error) {
	if len(all) == 0 && len(perPattern) == 0 {
		return nil, nil
	}
	kp := auth.KeyPrefixes{}
	if len(all) > 0 {
		kp[auth.AllNamespaces] = all
	}
	for _, v := range perPattern {
		pattern, prefix, ok := strings.Cut(v, "=")
		if !ok || pattern == "" || prefix == "" {
			return nil, fmt.Errorf("--key-prefix-for %q: want <ns-pattern>=<prefix>, e.g. 'kv/run-state=run/42/'", v)
		}
		kp[pattern] = append(kp[pattern], prefix)
	}
	if err := kp.Validate(); err != nil {
		return nil, err
	}
	return kp, nil
}

func splitCSV(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
