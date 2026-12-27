package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"github.com/spiffe/go-spiffe/v2/workloadapi"
	"google.golang.org/grpc"

	"github.com/vibed-project/mindD/internal/admin"
	"github.com/vibed-project/mindD/internal/artifact"
	artfsdrv "github.com/vibed-project/mindD/internal/artifact/drivers/fs"
	artmemdrv "github.com/vibed-project/mindD/internal/artifact/drivers/memory"
	arts3drv "github.com/vibed-project/mindD/internal/artifact/drivers/s3"
	"github.com/vibed-project/mindD/internal/auth"
	"github.com/vibed-project/mindD/internal/config"
	"github.com/vibed-project/mindD/internal/encryption"
	"github.com/vibed-project/mindD/internal/episodic"
	epmemdrv "github.com/vibed-project/mindD/internal/episodic/drivers/memory"
	eppgdrv "github.com/vibed-project/mindD/internal/episodic/drivers/postgres"
	"github.com/vibed-project/mindD/internal/graph"
	graphmemdrv "github.com/vibed-project/mindD/internal/graph/drivers/memory"
	graphpgdrv "github.com/vibed-project/mindD/internal/graph/drivers/postgres"
	"github.com/vibed-project/mindD/internal/kv"
	memdrv "github.com/vibed-project/mindD/internal/kv/drivers/memory"
	pgdrv "github.com/vibed-project/mindD/internal/kv/drivers/postgres"
	"github.com/vibed-project/mindD/internal/lease"
	leasememdrv "github.com/vibed-project/mindD/internal/lease/drivers/memory"
	leasepgdrv "github.com/vibed-project/mindD/internal/lease/drivers/postgres"
	"github.com/vibed-project/mindD/internal/obs"
	"github.com/vibed-project/mindD/internal/policy"
	"github.com/vibed-project/mindD/internal/semantic"
	semmemdrv "github.com/vibed-project/mindD/internal/semantic/drivers/memory"
	sempgdrv "github.com/vibed-project/mindD/internal/semantic/drivers/postgres"
	"github.com/vibed-project/mindD/internal/semantic/embedder"
	embollama "github.com/vibed-project/mindD/internal/semantic/embedder/ollama"
	embopenai "github.com/vibed-project/mindD/internal/semantic/embedder/openai"
	"github.com/vibed-project/mindD/internal/server"
	"github.com/vibed-project/mindD/internal/version"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "mindd:", err)
		os.Exit(1)
	}
}

func run() error {
	cfgPath := flag.String("config", "", "path to YAML config file")
	showVersion := flag.Bool("version", false, "print version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Println("mindd", version.String())
		return nil
	}
	if *cfgPath == "" {
		return fmt.Errorf("--config required")
	}

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return err
	}

	logSetup, err := obs.NewLogger(cfg.Observability.Logging)
	if err != nil {
		return err
	}
	log := logSetup.Logger
	slog.SetDefault(log)

	// A deployment that trusts tokens for several tenants should isolate them.
	warning, err := cfg.CheckTenancy()
	if err != nil {
		return err
	}
	if warning != "" {
		log.Warn("tenant_isolation is off but "+warning+": tenants share one store. "+
			"Set tenant_isolation: true before the first write (see the security page), "+
			"or tenant_isolation_required: true to refuse to start")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracing, err := obs.SetupTracing(ctx, cfg.Observability.Tracing)
	if err != nil {
		return err
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownTracing(shutdownCtx)
	}()

	metrics, err := obs.SetupMetrics(cfg.Observability.Metrics)
	if err != nil {
		return fmt.Errorf("metrics: %w", err)
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = metrics.Shutdown(shutdownCtx)
	}()

	var metricsServer *http.Server
	metricsServerErr := make(chan error, 1)
	if metrics.HTTPHandler != nil {
		mux := http.NewServeMux()
		mux.Handle(metrics.Path, metrics.HTTPHandler)
		metricsServer = &http.Server{
			Addr:              metrics.Addr,
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
		}
		log.Info(
			"listening",
			slog.String("transport", "http"),
			slog.String("purpose", "metrics"),
			slog.String("addr", metrics.Addr),
			slog.String("path", metrics.Path),
		)
		go func() {
			if err := metricsServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				metricsServerErr <- err
			}
		}()
	}

	verifier, err := auth.NewVerifier(cfg.Auth)
	if err != nil {
		return fmt.Errorf("auth: %w", err)
	}
	verifierHolder := auth.NewVerifierHolder(verifier)
	var serverVerifier auth.TokenVerifier = verifierHolder
	if !cfg.TenantIsolation {
		serverVerifier = auth.WatchTenants(verifierHolder, func(first, other string) {
			log.Warn("tokens for a second tenant while tenant_isolation is off: the tenants share one store",
				slog.String("first_tenant", first), slog.String("tenant", other))
		})
	}

	evict := obs.NewEvictionCounter()

	keyring, err := buildKeyring(cfg)
	if err != nil {
		return fmt.Errorf("encryption: %w", err)
	}

	kvReg, err := buildKVRegistry(cfg, evict, keyring)
	if err != nil {
		return fmt.Errorf("kv registry: %w", err)
	}
	defer func() { _ = kvReg.Close() }()

	epReg, err := buildEpisodicRegistry(cfg, keyring)
	if err != nil {
		_ = kvReg.Close()
		return fmt.Errorf("episodic registry: %w", err)
	}
	defer func() { _ = epReg.Close() }()

	semReg, err := buildSemanticRegistry(ctx, cfg)
	if err != nil {
		_ = kvReg.Close()
		_ = epReg.Close()
		return fmt.Errorf("semantic registry: %w", err)
	}
	defer func() { _ = semReg.Close() }()

	artReg, err := buildArtifactRegistry(ctx, cfg)
	if err != nil {
		_ = kvReg.Close()
		_ = epReg.Close()
		_ = semReg.Close()
		return fmt.Errorf("artifact registry: %w", err)
	}
	defer func() { _ = artReg.Close() }()

	leaseReg, err := buildLeaseRegistry(ctx, cfg)
	if err != nil {
		_ = kvReg.Close()
		_ = epReg.Close()
		_ = semReg.Close()
		_ = artReg.Close()
		return fmt.Errorf("lease registry: %w", err)
	}
	defer func() { _ = leaseReg.Close() }()

	graphReg, err := buildGraphRegistry(ctx, cfg)
	if err != nil {
		_ = kvReg.Close()
		_ = epReg.Close()
		_ = semReg.Close()
		_ = artReg.Close()
		_ = leaseReg.Close()
		return fmt.Errorf("graph registry: %w", err)
	}
	defer func() { _ = graphReg.Close() }()

	// Per-block namespace-count sources, shared by the growth gauge and the
	// Admin introspection service.
	nsItemSources := []obs.NamespaceItemSource{
		{Block: "kv", Items: kvReg.NamespaceItems},
		{Block: "episodic", Items: epReg.NamespaceItems},
		{Block: "semantic", Items: semReg.NamespaceItems},
		{Block: "artifact", Items: artReg.NamespaceItems},
		{Block: "lease", Items: leaseReg.NamespaceItems},
		{Block: "graph", Items: graphReg.NamespaceItems},
	}

	// Namespace-growth gauge (mindd.namespace.items) over every block's
	// registry. Best-effort: a registration error must not stop startup.
	if err := obs.RegisterNamespaceItemsGauge(nsItemSources); err != nil {
		log.Warn("register namespace.items gauge", slog.String("error", err.Error()))
	}

	adminSvc := admin.NewService(cfg, verifierHolder, nsItemSources, version.Version, version.Commit)

	polEngine, err := buildPolicyEngine(cfg.Policy)
	if err != nil {
		_ = kvReg.Close()
		_ = epReg.Close()
		_ = semReg.Close()
		return fmt.Errorf("policy: %w", err)
	}
	policyHolder := policy.NewHolder(polEngine)

	sp, closeSPIFFE, err := openSPIFFE(ctx, cfg.Server.SPIFFE, log)
	if err != nil {
		return err
	}
	defer closeSPIFFE()

	srv, err := server.New(cfg.Server, server.Deps{
		Logger:          log,
		Verifier:        serverVerifier,
		Policy:          policyHolder,
		MeterProvider:   metrics.MeterProvider,
		TenantLabel:     cfg.Observability.Metrics.TenantLabel,
		KV:              kvReg,
		Episodic:        epReg,
		Semantic:        semReg,
		Artifact:        artReg,
		Lease:           leaseReg,
		Graph:           graphReg,
		Admin:           adminSvc,
		TenantIsolation: cfg.TenantIsolation,
		SPIFFE:          sp,
	})
	if err != nil {
		return err
	}

	serveErrs, err := srv.Start()
	if err != nil {
		return err
	}

	var (
		gatewayServer    *http.Server
		gatewayServerErr = make(chan error, 2)
	)
	if cfg.Server.HTTP.Addr != "" {
		grpcDial := cfg.Server.GRPC.TCP
		if grpcDial == "" {
			grpcDial = cfg.Server.GRPC.UDS
		}
		var gwOpts []grpc.DialOption
		if server.TLSOn(cfg.Server.GRPC.TLS) || sp != nil || grpcDial == "" {
			// The gateway has no certificate of its own: it reaches the gRPC
			// server in process rather than through the TLS listener.
			grpcDial = "passthrough:///in-process"
			gwOpts = append(gwOpts, grpc.WithContextDialer(srv.InProcess()))
		}
		mux, err := server.NewHTTPGateway(ctx, grpcDial, gwOpts...)
		if err != nil {
			return fmt.Errorf("http gateway: %w", err)
		}
		gatewayServer = &http.Server{
			Addr:              cfg.Server.HTTP.Addr,
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
		}
		security := server.TLSMode(cfg.Server.HTTP.TLS)
		switch {
		case sp != nil:
			gatewayServer.TLSConfig = server.SPIFFEHTTPTLS(sp)
			security = "spiffe-mtls"
		case server.TLSOn(cfg.Server.HTTP.TLS):
			if gatewayServer.TLSConfig, err = server.HTTPTLS(cfg.Server.HTTP.TLS, log); err != nil {
				return fmt.Errorf("http gateway tls: %w", err)
			}
		}
		log.Info(
			"listening",
			slog.String("transport", "http"),
			slog.String("purpose", "gateway"),
			slog.String("addr", cfg.Server.HTTP.Addr),
			slog.String("security", security),
		)
		go func() {
			var err error
			if gatewayServer.TLSConfig != nil {
				err = gatewayServer.ListenAndServeTLS("", "")
			} else {
				err = gatewayServer.ListenAndServe()
			}
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				gatewayServerErr <- err
			}
		}()
	}

	// The token-only gateway, when server.spiffe.token_only.http_addr is
	// set, serves callers without an SVID, such as hiveD Cells.
	tokenGateway, err := srv.TokenOnlyGateway(ctx)
	if err != nil {
		return err
	}
	if tokenGateway != nil {
		go func() {
			if err := tokenGateway.ListenAndServeTLS("", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
				select {
				case gatewayServerErr <- fmt.Errorf("token-only gateway: %w", err):
				default:
				}
			}
		}()
	}

	// SIGHUP triggers a hot reload of the subsystems that can be swapped
	// safely while serving: policy rules, the auth verifier (e.g. PASETO key
	// rotation), and the log level. Backends, namespaces, listeners, and
	// observability exporters require a full restart.
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	defer signal.Stop(hup)
	go func() {
		for range hup {
			if err := reloadConfig(*cfgPath, verifierHolder, policyHolder, logSetup.Level, log); err != nil {
				log.Error("reload failed", slog.String("err", err.Error()))
			}
		}
	}()

	log.Info("mindd ready",
		slog.String("version", version.Version),
		slog.String("commit", version.Commit))

	select {
	case <-ctx.Done():
		log.Info("shutting down")
	case err := <-serveErrs:
		if err != nil {
			log.Error("serve error", slog.String("err", err.Error()))
			stop()
		}
	case err := <-metricsServerErr:
		if err != nil {
			log.Error("metrics serve error", slog.String("err", err.Error()))
			stop()
		}
	case err := <-gatewayServerErr:
		if err != nil {
			log.Error("gateway serve error", slog.String("err", err.Error()))
			stop()
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.Server.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return err
	}
	if metricsServer != nil {
		_ = metricsServer.Shutdown(shutdownCtx)
	}
	if gatewayServer != nil {
		_ = gatewayServer.Shutdown(shutdownCtx)
	}
	if tokenGateway != nil {
		_ = tokenGateway.Shutdown(shutdownCtx)
	}
	log.Info("stopped")
	return nil
}

// neededBackends returns the names of backends referenced by namespaces of
// the given block.
func neededBackends(cfg *config.Config, block string) map[string]bool {
	out := make(map[string]bool)
	for _, ns := range cfg.Namespaces {
		if ns.Block == block {
			out[ns.Backend] = true
		}
	}
	return out
}

func findBackend(cfg *config.Config, name string) (config.BackendConfig, bool) {
	for _, b := range cfg.Backends {
		if b.Name == name {
			return b, true
		}
	}
	return config.BackendConfig{}, false
}

// buildKeyring resolves the configured encryption keys from the environment.
// It returns nil when no keyring is configured, which is the signal that
// encryption is off entirely.
//
// Secrets are read here rather than in config validation because the config
// package deliberately never touches the environment — it validates shape only.
func buildKeyring(cfg *config.Config) (*encryption.Keyring, error) {
	if !cfg.Encryption.Enabled() {
		return nil, nil
	}
	specs := make([]encryption.KeySpec, 0, len(cfg.Encryption.Keys))
	for _, k := range cfg.Encryption.Keys {
		raw := os.Getenv(k.SecretEnv)
		if raw == "" {
			return nil, fmt.Errorf("key %q: env %s is unset or empty", k.ID, k.SecretEnv)
		}
		secret, err := encryption.DecodeSecret(raw)
		if err != nil {
			return nil, fmt.Errorf("key %q (env %s): %w", k.ID, k.SecretEnv, err)
		}
		specs = append(specs, encryption.KeySpec{ID: k.ID, Secret: secret})
	}
	return encryption.NewKeyring(specs)
}

// encryptOptsFor reports whether ns opts into encryption, erroring if it does
// but no keyring was built. Config validation already rejects that combination;
// this is the belt-and-braces check so a wiring mistake can never silently
// store plaintext in a namespace the operator marked encrypted.
func encryptEnabled(ns config.NamespaceConfig, kr *encryption.Keyring) (bool, error) {
	if !ns.Encrypt {
		return false, nil
	}
	if kr == nil {
		return false, fmt.Errorf("namespace %q: encrypt set but no encryption keys are configured", ns.Name)
	}
	return true, nil
}

func buildKVRegistry(cfg *config.Config, evict *obs.EvictionCounter, kr *encryption.Keyring) (*kv.Registry, error) {
	reg := kv.NewRegistry()
	drivers := make(map[string]kv.Driver)
	for name := range neededBackends(cfg, "kv") {
		b, ok := findBackend(cfg, name)
		if !ok {
			return nil, fmt.Errorf("namespace references unknown backend %q", name)
		}
		switch b.Driver {
		case "memory":
			drivers[b.Name] = memdrv.New(memdrv.Options{
				OnEvict:        func(ns, cause string, n int) { evict.Add("kv", ns, cause, int64(n)) },
				AccessPolicies: kvAccessPolicies(cfg, b.Name),
			})
		case "postgres":
			d, err := newKVPostgresDriver(b)
			if err != nil {
				return nil, fmt.Errorf("backend %q: %w", b.Name, err)
			}
			drivers[b.Name] = d
		default:
			return nil, fmt.Errorf("backend %q: unknown driver %q", b.Name, b.Driver)
		}
	}
	used := make(map[string]bool)
	for _, ns := range cfg.Namespaces {
		if ns.Block != "kv" {
			continue
		}
		d := drivers[ns.Backend]
		// Wrap per namespace, not per backend: namespaces sharing one backend
		// can differ on encryption, and the wrapper's Close delegates so the
		// Bind/BindShared ownership below still closes the driver exactly once.
		encrypt, err := encryptEnabled(ns, kr)
		if err != nil {
			return nil, err
		}
		if encrypt {
			d = kv.NewEncryptedDriver(d, kr, kv.EncryptOptions{
				AllowPlaintextReads: cfg.Encryption.AllowPlaintextReads,
			})
		}
		if used[ns.Backend] {
			if err := reg.BindShared(ns.Name, d); err != nil {
				return nil, err
			}
		} else {
			if err := reg.Bind(ns.Name, d); err != nil {
				return nil, err
			}
			used[ns.Backend] = true
		}
	}
	return reg, nil
}

// kvAccessPolicies gathers the opt-in cache-tier policy (U5) for each kv
// namespace bound to backend. Only namespaces with an enabled policy appear;
// the in-memory driver is the only one that honours it.
func kvAccessPolicies(cfg *config.Config, backend string) map[string]kv.AccessPolicy {
	var out map[string]kv.AccessPolicy
	for _, ns := range cfg.Namespaces {
		if ns.Block != "kv" || ns.Backend != backend {
			continue
		}
		ac := ns.Access
		pol := kv.AccessPolicy{
			Track:        ac.Track,
			SlideTTL:     time.Duration(ac.SlideTTLSeconds) * time.Second,
			Capacity:     ac.Capacity,
			HeatHalfLife: time.Duration(ac.HeatHalfLifeSeconds) * time.Second,
		}
		if !pol.Enabled() {
			continue
		}
		if out == nil {
			out = make(map[string]kv.AccessPolicy)
		}
		out[ns.Name] = pol
	}
	return out
}

func buildEpisodicRegistry(cfg *config.Config, kr *encryption.Keyring) (*episodic.Registry, error) {
	reg := episodic.NewRegistry()
	drivers := make(map[string]episodic.Driver)
	for name := range neededBackends(cfg, "episodic") {
		b, ok := findBackend(cfg, name)
		if !ok {
			return nil, fmt.Errorf("namespace references unknown backend %q", name)
		}
		switch b.Driver {
		case "memory":
			drivers[b.Name] = epmemdrv.New(epmemdrv.Options{})
		case "postgres":
			d, err := newEpisodicPostgresDriver(b)
			if err != nil {
				return nil, fmt.Errorf("backend %q: %w", b.Name, err)
			}
			drivers[b.Name] = d
		default:
			return nil, fmt.Errorf("backend %q: unknown driver %q", b.Name, b.Driver)
		}
	}
	used := make(map[string]bool)
	for _, ns := range cfg.Namespaces {
		if ns.Block != "episodic" {
			continue
		}
		d := drivers[ns.Backend]
		// Wrap per namespace — see the note in buildKVRegistry.
		encrypt, err := encryptEnabled(ns, kr)
		if err != nil {
			return nil, err
		}
		if encrypt {
			d = episodic.NewEncryptedDriver(d, kr, episodic.EncryptOptions{
				AllowPlaintextReads: cfg.Encryption.AllowPlaintextReads,
			})
		}
		if used[ns.Backend] {
			if err := reg.BindShared(ns.Name, d); err != nil {
				return nil, err
			}
		} else {
			if err := reg.Bind(ns.Name, d); err != nil {
				return nil, err
			}
			used[ns.Backend] = true
		}
	}
	return reg, nil
}

func resolveDSN(b config.BackendConfig) (string, error) {
	dsn := stringOpt(b.Options, "dsn")
	if dsn == "" {
		if env := stringOpt(b.Options, "dsn_env"); env != "" {
			dsn = os.Getenv(env)
		}
	}
	if dsn == "" {
		return "", fmt.Errorf("postgres: dsn (or dsn_env) required")
	}
	return dsn, nil
}

func newKVPostgresDriver(b config.BackendConfig) (*pgdrv.Driver, error) {
	dsn, err := resolveDSN(b)
	if err != nil {
		return nil, err
	}
	maxConns := int32(intOpt(b.Options, "max_conns", 10))
	sweeper := durationOpt(b.Options, "sweeper_interval", 5*time.Minute)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return pgdrv.New(ctx, pgdrv.Options{
		DSN:             dsn,
		MaxConns:        maxConns,
		SweeperInterval: sweeper,
	})
}

// checkSemanticTables refuses a configuration in which two semantic namespaces
// would use one Postgres table. Each would read, overwrite and expire the
// other's records. Backends are compared by DSN, so two spellings of one
// database are not recognised, and nor is another server using it.
func checkSemanticTables(cfg *config.Config) error {
	type table struct{ dsn, name string }
	owner := map[table]string{}
	for _, ns := range cfg.Namespaces {
		if ns.Block != "semantic" {
			continue
		}
		b, ok := findBackend(cfg, ns.Backend)
		if !ok || b.Driver != "postgres" {
			continue // an unknown backend is reported when the namespace is built
		}
		dsn, err := resolveDSN(b)
		if err != nil {
			return fmt.Errorf("backend %q: %w", b.Name, err)
		}
		key := table{dsn: dsn, name: sempgdrv.TableName(ns.Name)}
		if other, taken := owner[key]; taken {
			return fmt.Errorf("semantic namespaces %q and %q would both use the postgres table %q: "+
				"give them names that differ in more than case or '-' against '_', within the first %d characters, "+
				"or separate databases. If both have been in use, that table holds the records of both",
				other, ns.Name, key.name, 63-len("semantic_"))
		}
		owner[key] = ns.Name
	}
	return nil
}

func buildSemanticRegistry(ctx context.Context, cfg *config.Config) (*semantic.Registry, error) {
	// Before any namespace is opened: opening one already alters its table.
	if err := checkSemanticTables(cfg); err != nil {
		return nil, err
	}
	reg := semantic.NewRegistry()
	for _, ns := range cfg.Namespaces {
		if ns.Block != "semantic" {
			continue
		}
		b, ok := findBackend(cfg, ns.Backend)
		if !ok {
			return nil, fmt.Errorf("namespace %q references unknown backend %q", ns.Name, ns.Backend)
		}
		emb, err := buildEmbedder(ns.Embedder)
		if err != nil {
			return nil, fmt.Errorf("namespace %q: embedder: %w", ns.Name, err)
		}
		emb = semantic.NewCachingEmbedder(emb, semantic.CacheOptions{
			Namespace: ns.Name,
			Model:     ns.Embedder.Model,
			Capacity:  ns.Embedder.CacheSize,
		})
		var drv semantic.Driver
		switch b.Driver {
		case "memory":
			drv, err = semmemdrv.New(semmemdrv.Options{Dimensions: ns.Embedder.Dimensions})
		case "postgres":
			dsn, dsnErr := resolveDSN(b)
			if dsnErr != nil {
				return nil, fmt.Errorf("backend %q: %w", b.Name, dsnErr)
			}
			drv, err = sempgdrv.New(ctx, sempgdrv.Options{
				DSN:        dsn,
				MaxConns:   int32(intOpt(b.Options, "max_conns", 10)),
				Namespace:  ns.Name,
				Dimensions: ns.Embedder.Dimensions,
				TextSearch: ns.TextSearch,
			})
		default:
			return nil, fmt.Errorf("backend %q: unknown driver %q", b.Name, b.Driver)
		}
		if err != nil {
			return nil, fmt.Errorf("namespace %q: %w", ns.Name, err)
		}
		if err := reg.Bind(ns.Name, semantic.BoundNamespace{Driver: drv, Embedder: emb}); err != nil {
			return nil, err
		}
	}
	return reg, nil
}

// reloadConfig re-reads the YAML config from disk and atomically swaps the
// subsystems that can be hot-reloaded: the auth verifier, the policy engine,
// and the log level. Listener bindings, observability exporters, and the
// driver registries are NOT touched — those still require a full restart.
//
// Returns nil on success even if some non-reloadable fields drifted; the
// caller logs the outcome.
func reloadConfig(
	cfgPath string,
	vh *auth.VerifierHolder,
	ph *policy.Holder,
	level *slog.LevelVar,
	log *slog.Logger,
) error {
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return fmt.Errorf("load: %w", err)
	}

	newVerifier, err := auth.NewVerifier(cfg.Auth)
	if err != nil {
		return fmt.Errorf("auth: %w", err)
	}
	newEngine, err := buildPolicyEngine(cfg.Policy)
	if err != nil {
		return fmt.Errorf("policy: %w", err)
	}
	newLevel, err := obs.ParseLevel(cfg.Observability.Logging.Level)
	if err != nil {
		return fmt.Errorf("logging: %w", err)
	}

	vh.Swap(newVerifier)
	ph.Swap(newEngine)
	level.Set(newLevel)

	log.Info(
		"reloaded",
		slog.String("policy_default", string(cfg.Policy.Default)),
		slog.Int("policy_rules", len(cfg.Policy.Rules)),
		slog.String("verifier", cfg.Auth.Verifier),
		slog.String("log_level", cfg.Observability.Logging.Level),
	)
	return nil
}

func buildLeaseRegistry(ctx context.Context, cfg *config.Config) (*lease.Registry, error) {
	reg := lease.NewRegistry()
	drivers := make(map[string]lease.Driver)
	for name := range neededBackends(cfg, "lease") {
		b, ok := findBackend(cfg, name)
		if !ok {
			return nil, fmt.Errorf("namespace references unknown backend %q", name)
		}
		switch b.Driver {
		case "memory":
			drivers[b.Name] = leasememdrv.New(leasememdrv.Options{})
		case "postgres":
			dsn, err := resolveDSN(b)
			if err != nil {
				return nil, fmt.Errorf("backend %q: %w", b.Name, err)
			}
			d, err := leasepgdrv.New(ctx, leasepgdrv.Options{
				DSN:          dsn,
				MaxConns:     int32(intOpt(b.Options, "max_conns", 10)),
				PollInterval: durationOpt(b.Options, "poll_interval", 100*time.Millisecond),
			})
			if err != nil {
				return nil, fmt.Errorf("backend %q: %w", b.Name, err)
			}
			drivers[b.Name] = d
		default:
			return nil, fmt.Errorf("backend %q: driver %q not supported for lease block", b.Name, b.Driver)
		}
	}
	used := make(map[string]bool)
	for _, ns := range cfg.Namespaces {
		if ns.Block != "lease" {
			continue
		}
		d := drivers[ns.Backend]
		if used[ns.Backend] {
			if err := reg.BindShared(ns.Name, d); err != nil {
				return nil, err
			}
		} else {
			if err := reg.Bind(ns.Name, d); err != nil {
				return nil, err
			}
			used[ns.Backend] = true
		}
	}
	return reg, nil
}

func buildGraphRegistry(ctx context.Context, cfg *config.Config) (*graph.Registry, error) {
	reg := graph.NewRegistry()
	drivers := make(map[string]graph.Driver)
	for name := range neededBackends(cfg, "graph") {
		b, ok := findBackend(cfg, name)
		if !ok {
			return nil, fmt.Errorf("namespace references unknown backend %q", name)
		}
		switch b.Driver {
		case "memory":
			drivers[b.Name] = graphmemdrv.New(graphmemdrv.Options{})
		case "postgres":
			dsn, dsnErr := resolveDSN(b)
			if dsnErr != nil {
				return nil, fmt.Errorf("backend %q: %w", b.Name, dsnErr)
			}
			d, err := graphpgdrv.New(ctx, graphpgdrv.Options{
				DSN:      dsn,
				MaxConns: int32(intOpt(b.Options, "max_conns", 10)),
			})
			if err != nil {
				return nil, fmt.Errorf("backend %q: %w", b.Name, err)
			}
			drivers[b.Name] = d
		default:
			return nil, fmt.Errorf("backend %q: unknown driver %q for graph block", b.Name, b.Driver)
		}
	}
	used := make(map[string]bool)
	for _, ns := range cfg.Namespaces {
		if ns.Block != "graph" {
			continue
		}
		d := drivers[ns.Backend]
		if used[ns.Backend] {
			if err := reg.BindShared(ns.Name, d); err != nil {
				return nil, err
			}
		} else {
			if err := reg.Bind(ns.Name, d); err != nil {
				return nil, err
			}
			used[ns.Backend] = true
		}
	}
	return reg, nil
}

func buildArtifactRegistry(ctx context.Context, cfg *config.Config) (*artifact.Registry, error) {
	reg := artifact.NewRegistry()
	drivers := make(map[string]artifact.Driver)
	for name := range neededBackends(cfg, "artifact") {
		b, ok := findBackend(cfg, name)
		if !ok {
			return nil, fmt.Errorf("namespace references unknown backend %q", name)
		}
		switch b.Driver {
		case "memory":
			drivers[b.Name] = artmemdrv.New(artmemdrv.Options{})
		case "fs":
			d, err := artfsdrv.New(artfsdrv.Options{BaseDir: stringOpt(b.Options, "base_dir")})
			if err != nil {
				return nil, fmt.Errorf("backend %q: %w", b.Name, err)
			}
			drivers[b.Name] = d
		case "s3":
			d, err := newArtifactS3Driver(ctx, b)
			if err != nil {
				return nil, fmt.Errorf("backend %q: %w", b.Name, err)
			}
			drivers[b.Name] = d
		default:
			return nil, fmt.Errorf("backend %q: driver %q not supported for artifact block", b.Name, b.Driver)
		}
	}
	used := make(map[string]bool)
	for _, ns := range cfg.Namespaces {
		if ns.Block != "artifact" {
			continue
		}
		d := drivers[ns.Backend]
		if used[ns.Backend] {
			if err := reg.BindShared(ns.Name, d); err != nil {
				return nil, err
			}
		} else {
			if err := reg.Bind(ns.Name, d); err != nil {
				return nil, err
			}
			used[ns.Backend] = true
		}
	}
	return reg, nil
}

func newArtifactS3Driver(ctx context.Context, b config.BackendConfig) (*arts3drv.Driver, error) {
	// A literal key wins over its _env form. With neither key configured the
	// driver uses the AWS default credential chain, so an _env name that
	// resolves to nothing is an error rather than a silent fallback to it.
	key := func(name string) (string, error) {
		if v := stringOpt(b.Options, name); v != "" {
			return v, nil
		}
		env := stringOpt(b.Options, name+"_env")
		if env == "" {
			return "", nil
		}
		if v := os.Getenv(env); v != "" {
			return v, nil
		}
		return "", fmt.Errorf("artifact/s3: %s_env: environment variable %s is empty or not set", name, env)
	}
	access, err := key("access_key")
	if err != nil {
		return nil, err
	}
	secret, err := key("secret_key")
	if err != nil {
		return nil, err
	}
	return arts3drv.New(ctx, arts3drv.Options{
		Endpoint:  stringOpt(b.Options, "endpoint"),
		UseSSL:    boolOpt(b.Options, "use_ssl", false),
		Region:    stringOpt(b.Options, "region"),
		Bucket:    stringOpt(b.Options, "bucket"),
		Prefix:    stringOpt(b.Options, "prefix"),
		AccessKey: access,
		SecretKey: secret,
	})
}

func boolOpt(opts map[string]interface{}, key string, def bool) bool {
	if v, ok := opts[key].(bool); ok {
		return v
	}
	return def
}

func buildPolicyEngine(cfg config.PolicyConfig) (policy.Engine, error) {
	// Empty policy section → NoopEngine (back-compat with configs predating
	// the policy slice).
	if cfg.Default == "" && len(cfg.Rules) == 0 {
		return policy.NoopEngine{}, nil
	}

	spec := policy.Spec{Default: policy.Default(cfg.Default)}
	for _, r := range cfg.Rules {
		spec.Rules = append(spec.Rules, policy.Rule{
			Name:   r.Name,
			Effect: policy.Effect(r.Effect),
			Reason: r.Reason,
			Match: policy.Match{
				Tenants:    r.Match.Tenant,
				Agents:     r.Match.Agent,
				Blocks:     r.Match.Block,
				Namespaces: r.Match.Namespace,
				Ops:        r.Match.Op,
			},
			Bucket: policy.Bucket{
				PerTenant:     r.Bucket.PerTenant,
				PerAgent:      r.Bucket.PerAgent,
				PerNamespace:  r.Bucket.PerNamespace,
				PerOp:         r.Bucket.PerOp,
				RatePerSecond: r.Bucket.RatePerSecond,
				Burst:         r.Bucket.Burst,
			},
			Max: policy.Cap{
				TopK:             r.Max.TopK,
				Limit:            r.Max.Limit,
				Depth:            r.Max.Depth,
				FanOut:           r.Max.FanOut,
				RerankCandidateK: r.Max.RerankCandidateK,
			},
		})
	}
	return policy.NewRuleEngine(spec)
}

func buildEmbedder(cfg config.EmbedderConfig) (embedder.Embedder, error) {
	switch cfg.Provider {
	case "fake":
		return embedder.NewFake(embedder.FakeOptions{Dimensions: cfg.Dimensions})
	case "ollama":
		return embollama.New(embollama.Options{
			BaseURL:    stringOpt(cfg.Options, "base_url"),
			Model:      cfg.Model,
			Dimensions: cfg.Dimensions,
			Timeout:    durationOpt(cfg.Options, "timeout", 30*time.Second),
		})
	case "openai":
		key := os.Getenv(stringOpt(cfg.Options, "api_key_env"))
		if key == "" {
			return nil, fmt.Errorf("openai: env var %q is empty (set api_key_env)", stringOpt(cfg.Options, "api_key_env"))
		}
		return embopenai.New(embopenai.Options{
			BaseURL:    stringOpt(cfg.Options, "base_url"),
			Model:      cfg.Model,
			APIKey:     key,
			Dimensions: cfg.Dimensions,
			Timeout:    durationOpt(cfg.Options, "timeout", 30*time.Second),
		})
	default:
		return nil, fmt.Errorf("unsupported embedder provider %q", cfg.Provider)
	}
}

func newEpisodicPostgresDriver(b config.BackendConfig) (*eppgdrv.Driver, error) {
	dsn, err := resolveDSN(b)
	if err != nil {
		return nil, err
	}
	maxConns := int32(intOpt(b.Options, "max_conns", 10))
	tail := durationOpt(b.Options, "tail_interval", 250*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return eppgdrv.New(ctx, eppgdrv.Options{
		DSN:          dsn,
		MaxConns:     maxConns,
		TailInterval: tail,
	})
}

func stringOpt(opts map[string]interface{}, key string) string {
	if v, ok := opts[key].(string); ok {
		return v
	}
	return ""
}

func intOpt(opts map[string]interface{}, key string, def int) int {
	switch v := opts[key].(type) {
	case int:
		return v
	case int64:
		return int(v)
	case float64:
		return int(v)
	default:
		return def
	}
}

func durationOpt(opts map[string]interface{}, key string, def time.Duration) time.Duration {
	s, ok := opts[key].(string)
	if !ok || s == "" {
		return def
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return def
	}
	return d
}

// openSPIFFE connects to the SPIFFE Workload API when server.spiffe is set,
// and waits for the first SVID. Without it, it returns nil and changes
// nothing.
func openSPIFFE(ctx context.Context, c *config.SPIFFEConfig, log *slog.Logger) (*server.SPIFFE, func(), error) {
	if c == nil {
		return nil, func() {}, nil
	}
	td, err := spiffeid.TrustDomainFromString(c.TrustDomain)
	if err != nil {
		return nil, nil, fmt.Errorf("server.spiffe.trust_domain: %w", err)
	}
	var opts []workloadapi.ClientOption
	if c.Socket != "" {
		opts = append(opts, workloadapi.WithAddr(c.Socket))
	}
	wctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	src, err := workloadapi.NewX509Source(wctx, workloadapi.WithClientOptions(opts...))
	if err != nil {
		return nil, nil, fmt.Errorf("server.spiffe: no SVID from the Workload API: %w", err)
	}
	if svid, err := src.GetX509SVID(); err == nil {
		log.Info("spiffe workload identity", slog.String("spiffe_id", svid.ID.String()),
			slog.Time("expires", svid.Certificates[0].NotAfter))
	}
	return &server.SPIFFE{
		SVID: src, Bundle: src, TrustDomain: td, AllowedPeers: c.AllowedPeers, Admins: c.Admins,
		TokenOnly: c.TokenOnly,
	}, func() { _ = src.Close() }, nil
}
