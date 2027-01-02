package server

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/ruipengliu/yanshi/internal/extensions/httpadapter"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/cliflags"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/spi"
	spiauth "github.com/ruipengliu/yanshi/spi/auth"
	spiconfig "github.com/ruipengliu/yanshi/spi/config"
	spiobs "github.com/ruipengliu/yanshi/spi/observability"
	spisecrets "github.com/ruipengliu/yanshi/spi/secrets"
)

type runtimeSetup struct {
	extRegs         []wiring.AdapterRegistration
	extClients      map[string]*httpadapter.Client
	opts            wiring.Options
	caps            ResolvedCapabilities
	secrets         spisecrets.SecretStore
	targets         *target.MemRegistry
	targetsFound    bool
	lines           []auth.BusinessLine
	authz           *dynamicAuthz
	authReloader    spiauth.BusinessLineReloader
	outboxTokens    *outbox.TokenCodec
	metricsExporter spiobs.MetricsExporter
	kernelKeys      *auth.KernelKeyring
	devTarget       *target.Target
	lifecycle       *LifecycleManager
}

// Serve parses minimal CLI entry flags (-config / -profile / -roles / -data-dir) and runs
// the Yanshi server. Omitting all flags activates the default "local" Profile.
func (a *App) Serve(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	configPath := cliflags.PrivateString(fs, "config", os.Getenv("YANSHI_CONFIG"), "YAML v1 声明式配置文件路径（留空则按默认 local 启动）")
	profile := fs.String("profile", "", "覆盖部署 Profile（默认 local）")
	rolesFlag := fs.String("roles", "", "覆盖本进程承担的角色，逗号分隔（gateway,worker,janitor 或 all）")
	dataDir := fs.String("data-dir", "", "本地单机持久化数据目录（未指定 -config 时自动启用 file 存储与本地工件目录）")
	if err := parseFlags(fs, args, a.stdout, a.stderr); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("%w: serve accepts flags only", ErrInvalidFlags)
	}
	cfgPath := strings.TrimSpace(*configPath)
	dir := strings.TrimSpace(*dataDir)
	if cfgPath != "" && dir != "" {
		return fmt.Errorf("%w: -config and -data-dir cannot be used together", ErrInvalidFlags)
	}
	var rolesOverride []string
	if strings.TrimSpace(*rolesFlag) != "" {
		rolesOverride = []string{*rolesFlag}
	}
	cfg, err := LoadConfig(LoadOptions{
		ConfigPath:      cfgPath,
		ProfileOverride: *profile,
		RolesOverride:   rolesOverride,
	}, a.reg)
	if err != nil {
		return err
	}
	if dir != "" {
		cfg.Strategies.Storage = StrategySpec{
			Provider: "file",
			Config:   RawYAMLFromValue(map[string]any{"dir": filepath.Join(dir, "state")}),
		}
		cfg.Strategies.Blob = StrategySpec{
			Provider: "fs",
			Config:   RawYAMLFromValue(map[string]any{"dir": filepath.Join(dir, "blobs")}),
		}
		cfg.Strategies.EventBus = StrategySpec{}
		cfg.Strategies.LiveBus = StrategySpec{}
		applyDefaultBuses(cfg, a.reg)
	}
	return a.ServeConfig(ctx, cfg)
}

// ServeConfig validates and runs a resolved YAML v1 Config until ctx is cancelled
// or SIGINT/SIGTERM is received. Every acquired resource is registered into a
// single LifecycleManager so failure rollback and graceful shutdown follow one
// deterministic LIFO teardown order.
func (a *App) ServeConfig(ctx context.Context, cfg *Config) error {
	caps, err := Preflight(cfg, a.reg)
	if err != nil {
		return err
	}
	roles, err := ParseRoleSet(cfg.Roles)
	if err != nil {
		return err
	}
	logger, err := buildLogger(ctx, a.reg, a.stderr, cfg.Strategies.Observability.Logging)
	if err != nil {
		return err
	}
	drainTimeout, err := ParseDuration(cfg.Runtime.DrainTimeout, 20*time.Second)
	if err != nil {
		return err
	}

	runCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	cs, err := openCatalogSources(runCtx, cfg, a.reg)
	if err != nil {
		return err
	}

	setup, err := prepareRuntime(runCtx, a.reg, cfg, roles, caps, cs, logger)
	if err != nil {
		return err
	}
	mgr := setup.lifecycle
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = mgr.CloseAll(shutdownCtx)
	}()

	if err := setup.configureExternalAdapters(runCtx, roles); err != nil {
		return err
	}

	var listeners roleListeners
	if err := listeners.bind(cfg, roles); err != nil {
		return err
	}
	mgr.RegisterCleanup("listeners", listeners.close)

	if err := maybeStartDevDecider(cfg, roles, setup, mgr, logger); err != nil {
		return err
	}

	opts := &setup.opts
	storageCtx, stopStorage := context.WithCancel(context.Background())
	b, closeStorage, err := openRuntimeStorage(storageCtx, a.reg, cfg, roles, opts.Clock, setup.secrets, logger)
	if err != nil {
		stopStorage()
		return err
	}
	mgr.RegisterCleanup("storage", func() {
		stopStorage()
		closeStorage()
	})

	var started atomic.Bool
	ready := &readiness{
		st:        b,
		roles:     roles,
		lifecycle: mgr,
		serving:   func() bool { return started.Load() && runCtx.Err() == nil },
	}
	if err := attachRuntimeDependencies(runCtx, storageCtx, a.reg, cfg, roles, b, setup.secrets, opts, mgr, logger); err != nil {
		return err
	}

	kernel, err := wiring.Build(b.stores, *opts)
	if err != nil {
		return err
	}

	var servers []roleServer
	if listeners.metrics != nil {
		var metricsHandler http.Handler
		if setup.metricsExporter != nil {
			metricsHandler = setup.metricsExporter.Handler()
		}
		servers = append(servers, roleServer{"metrics", listeners.metrics, buildMetricsServer(storageCtx, ready, metricsHandler)})
	}

	prodMode := spi.ProductionMode(cfg.IsProduction())
	moduleRoutes := make(map[string]http.Handler)
	for _, mod := range a.reg.CapabilityModules() {
		if err := mod.Register(runCtx, ModuleContext{
			Config:     cfg,
			Production: prodMode,
			Roles:      roles,
			Stores:     b.stores,
			Blobs:      opts.Blobs,
			Secrets:    setup.secrets,
			Lifecycle:  mgr,
			Logger:     logger,
			MountHTTP: func(pattern string, handler http.Handler) {
				if pattern != "" && handler != nil {
					moduleRoutes[pattern] = handler
				}
			},
		}); err != nil {
			return fmt.Errorf("capability module %q: %w", mod.Name(), err)
		}
	}

	var wg sync.WaitGroup
	if listeners.gateway != nil {
		srv, gw, rlComp, err := buildGatewayServer(runCtx, a.reg, cfg, kernel, ready, opts.Clock, logger, moduleRoutes)
		if err != nil {
			return err
		}
		mgr.Register("ratelimit", rlComp)
		servers = append(servers, roleServer{"gateway", listeners.gateway, srv})
		if setup.authz != nil {
			setup.authz.OnReload(gw.DisconnectBusinessLines)
		}
		wg.Go(func() {
			<-runCtx.Done()
			gw.Shutdown()
		})
	}
	if err := mgr.StartAll(runCtx); err != nil {
		return err
	}

	proc := ids.Random()()[:8]
	canArchive := kernel.Store != nil && kernel.Store.Archives != nil && kernel.Store.Blobs != nil
	if err := validateArchiveRetention(roles, setup.lines, canArchive, prodMode); err != nil {
		return err
	}
	if roles[spi.RoleJanitor] && hasArchiveRetention(setup.lines) && !canArchive {
		logger.Warn("archive retention configured without archive store and blob store; automatic cold archiving disabled")
	}
	var retention atomic.Pointer[map[string]lifecycle.Retention]
	initRet := retentionMapFromLines(setup.lines)
	retention.Store(&initRet)
	startWorkers(runCtx, &wg, cfg, roles, kernel, proc)
	startMaintenance(runCtx, &wg, roles, func() map[string]lifecycle.Retention {
		if m := retention.Load(); m != nil {
			return *m
		}
		return nil
	}, kernel, proc)
	startHotReloadWatchers(runCtx, &wg, cs, cfg, roles, setup, &retention, canArchive, prodMode, logger)

	started.Store(true)
	logServingStartup(logger, cfg, roles, proc)
	err = serveRolesWithTimeout(runCtx, stop, httpShutdownTimeout(drainTimeout), servers...)
	wg.Wait()
	return err
}

func maybeStartDevDecider(cfg *Config, roles map[spi.Role]bool, setup *runtimeSetup, mgr *LifecycleManager, logger *slog.Logger) error {
	if !shouldStartDevDecider(cfg, roles, setup.caps, setup.targets, setup.targetsFound) {
		return nil
	}
	devTarget, closeDevDecider, err := startDevDecider()
	if err != nil {
		return err
	}
	mgr.RegisterCleanup("dev-decider", closeDevDecider)
	if err := setup.targets.Register(devTarget); err != nil {
		return fmt.Errorf("register default dev target: %w", err)
	}
	setup.devTarget = devTarget
	logger.Info(`default dev target "assistant" active`,
		"business_line", devTarget.BusinessLine, "target", devTarget.ID, "decider_url", devTarget.Decider.URL)
	return nil
}

func attachRuntimeDependencies(
	runCtx, storageCtx context.Context,
	reg *Registry,
	cfg *Config,
	roles map[spi.Role]bool,
	b *storageRuntime,
	secretsStore spisecrets.SecretStore,
	opts *wiring.Options,
	mgr *LifecycleManager,
	logger *slog.Logger,
) error {
	blobs, err := openArtifacts(runCtx, reg, cfg, secretsStore, logger)
	if err != nil {
		return err
	}
	mgr.Register("blob", blobs)
	opts.Blobs = blobs

	local := live.NewMemBusWithDeletions(storageCtx, b.stores.Deletions)
	liveBus, err := buildLiveBus(storageCtx, reg, cfg, local, b.backend, secretsStore, logger)
	if err != nil {
		return err
	}
	mgr.Register("livebus", liveBus)
	opts.Observability.Live = liveBus

	admission, admissionComp, err := buildAdmission(runCtx, reg, cfg, roles, b.stores.Queue, opts.Clock, secretsStore, logger)
	if err != nil {
		return err
	}
	opts.Admission = admission
	mgr.Register("admission", admissionComp)
	return nil
}

func hasArchiveRetention(lines []auth.BusinessLine) bool {
	for _, bl := range lines {
		if bl.Retention.HasArchive() {
			return true
		}
	}
	return false
}

func validateArchiveRetention(roles map[spi.Role]bool, lines []auth.BusinessLine, canArchive bool, prod spi.ProductionMode) error {
	for _, bl := range lines {
		if err := bl.Retention.Validate(); err != nil {
			return fmt.Errorf("businessline %q retention: %w", bl.Name, err)
		}
	}
	if bool(prod) && roles[spi.RoleJanitor] && hasArchiveRetention(lines) && !canArchive {
		return errors.New("production janitor with archive retention requires storage archive support and blob store")
	}
	return nil
}

func startHotReloadWatchers(
	runCtx context.Context,
	wg *sync.WaitGroup,
	cs *catalogSources,
	cfg *Config,
	roles map[spi.Role]bool,
	setup *runtimeSetup,
	retention *atomic.Pointer[map[string]lifecycle.Retention],
	canArchive bool,
	prod spi.ProductionMode,
	logger *slog.Logger,
) {
	var reloadMu sync.Mutex
	cs.startWatchers(
		runCtx,
		wg,
		func(doc spiconfig.DocumentSnapshot) error {
			reloadMu.Lock()
			defer reloadMu.Unlock()
			next, err := decodeTargetSnapshot(doc)
			if err != nil {
				return err
			}
			if setup.devTarget != nil {
				if _, err := next.Resolve(setup.devTarget.BusinessLine, setup.devTarget.ID, setup.devTarget.Version); errors.Is(err, target.ErrNotFound) {
					if err := next.Register(setup.devTarget); err != nil {
						return err
					}
				}
			}
			if err := validateTargetsAgainstKeys(cfg, roles, next, setup.kernelKeys); err != nil {
				return err
			}
			if err := setup.targets.Reload(next); err != nil {
				return err
			}
			logger.Info("targets config reloaded", "active_targets", len(setup.targets.List("")))
			return nil
		},
		func(doc spiconfig.DocumentSnapshot) error {
			reloadMu.Lock()
			defer reloadMu.Unlock()
			nextLines, err := decodeBusinessLinesSnapshot(doc)
			if err != nil {
				return err
			}
			if err := validateArchiveRetention(roles, nextLines, canArchive, prod); err != nil {
				metrics.ReleaseReloadErrors.WithLabelValues().Inc()
				return err
			}
			if roles[spi.RoleJanitor] && hasArchiveRetention(nextLines) && !canArchive {
				logger.Warn("reloaded businesslines enable archive retention without archive/blob support")
			}
			if setup.authReloader != nil {
				changed, err := setup.authReloader.ReloadBusinessLines(runCtx, doc)
				if err != nil {
					return err
				}
				setup.authz.NotifyReload(changed)
			} else {
				setup.authz.UpdateDomains(nextLines)
			}
			setup.lines = nextLines
			nextRet := retentionMapFromLines(nextLines)
			retention.Store(&nextRet)
			logger.Info("businesslines config reloaded", "count", len(nextLines))
			return nil
		},
		logger,
	)
}

func logServingStartup(logger *slog.Logger, cfg *Config, roles map[spi.Role]bool, proc string) {
	workers, interactive := resolvedWorkers(cfg, roles)
	logger.Info("yanshi serving",
		"profile", cfg.Profile,
		"roles", strings.Join(cfg.Roles, ","),
		"addr", cfg.Runtime.Addr,
		"auth", cfg.Strategies.Auth.Provider,
		"process", proc,
		"workers", workers,
		"interactive_workers", interactive,
		"storage", cfg.Strategies.Storage.Provider,
		"blob", cfg.Strategies.Blob.Provider,
	)
}

func prepareRuntime(ctx context.Context, reg *Registry, cfg *Config, roles map[spi.Role]bool, caps ResolvedCapabilities, cs *catalogSources, logger *slog.Logger) (*runtimeSetup, error) {
	mgr := &LifecycleManager{}
	prepared := false
	defer func() {
		if !prepared {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = mgr.CloseAll(shutdownCtx)
		}
	}()
	prod := spi.ProductionMode(cfg.IsProduction())
	clk := clock.Real{}

	secretsStore, err := openSecretsStore(ctx, reg, cfg, roles, logger)
	if err != nil {
		return nil, err
	}
	mgr.Register("secrets", secretsStore)
	if err := mgr.probeRange(ctx, 0, true); err != nil {
		return nil, err
	}

	authenticated := caps.For(DomainAuth).Authenticated
	sessionKeySecret, outboxTokens, err := loadGatewaySecrets(ctx, secretsStore, roles, authenticated, prod)
	if err != nil {
		return nil, err
	}
	targets, targetsFound, err := cs.loadTargets(ctx)
	if err != nil {
		return nil, err
	}
	lines, err := cs.loadBusinessLines(ctx)
	if err != nil {
		return nil, err
	}

	authz, authReloader, identityDomainFn, effectiveClientAccess, err := prepareAuthStrategy(ctx, reg, cfg, prod, authenticated, clk, cs.businessLines, lines, mgr, logger, false)
	if err != nil {
		return nil, err
	}

	kernelKeys, err := loadRoleKeysFromKMS(ctx, reg, cfg.Strategies.KMS, roles, prod, clk)
	if err != nil {
		return nil, err
	}
	if err := validateTargetsAgainstKeys(cfg, roles, targets, kernelKeys); err != nil {
		return nil, err
	}

	externalPolicy, err := buildPolicyEvaluator(ctx, reg, cfg.Strategies.Policy, roles, prod, clk, secretsStore, logger)
	if err != nil {
		return nil, err
	}
	mgr.Register("policy", externalPolicy)

	leaseTTL, _ := ParseDuration(cfg.Runtime.LeaseTTL, 10*time.Second)
	drainTimeout, _ := ParseDuration(cfg.Runtime.DrainTimeout, 20*time.Second)

	opts := wiring.Options{
		Clock:   clk,
		Targets: targets,
		Security: wiring.SecurityOptions{
			RequireControlledDispatch: cfg.IsProduction(),
			Auth:                      authz,
			ClientAccess:              effectiveClientAccess,
			SessionKeySecret:          sessionKeySecret,
			KernelKeys:                kernelKeys,
			OutboxTokens:              outboxTokens,
			NodeAuth:                  authz,
			ExternalPolicy:            externalPolicy,
			IdentityDomain:            identityDomainFn,
		},
		Limits: wiring.LimitOptions{
			DefaultTimeout:   30 * time.Minute,
			NodeCacheTTL:     10 * time.Second,
			LeaseTTL:         leaseTTL,
			DrainTimeout:     drainTimeout,
			DisableSchedules: !cfg.SchedulesEnabled(),
		},
		Observability: wiring.ObservabilityOptions{
			Logger: logger,
		},
	}

	extRegs, extClients, err := configureAdapterCatalog(ctx, cfg, roles, cs, secretsStore, &opts)
	if err != nil {
		return nil, err
	}

	metricsExp, err := prepareObservabilityStrategies(ctx, reg, cfg, roles, prod, secretsStore, &opts, mgr, logger)
	if err != nil {
		return nil, err
	}

	prepared = true
	return &runtimeSetup{
		extRegs: extRegs, extClients: extClients,
		opts: opts, caps: caps, secrets: secretsStore,
		targets: targets, targetsFound: targetsFound, lines: lines,
		authz: authz, authReloader: authReloader,
		outboxTokens: outboxTokens, metricsExporter: metricsExp,
		kernelKeys: kernelKeys, lifecycle: mgr,
	}, nil
}

func sameComponent(a, b any) bool {
	if a == nil || b == nil {
		return false
	}
	ra, rb := reflect.ValueOf(a), reflect.ValueOf(b)
	if ra.Type() != rb.Type() {
		return false
	}
	switch ra.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Chan, reflect.Func, reflect.UnsafePointer:
		return ra.Pointer() == rb.Pointer()
	default:
		return false
	}
}

func prepareAuthStrategy(
	ctx context.Context,
	reg *Registry,
	cfg *Config,
	prod spi.ProductionMode,
	authenticated bool,
	clk clock.Clock,
	blSource spiconfig.ByteSource,
	lines []auth.BusinessLine,
	mgr *LifecycleManager,
	logger *slog.Logger,
	offline bool,
) (*dynamicAuthz, spiauth.BusinessLineReloader, func(string) (string, bool), auth.ClientAccessPolicy, error) {
	prov := strings.TrimSpace(cfg.Strategies.Auth.Provider)
	authFactory, ok := Auth.Lookup(reg, prov)
	if !ok {
		return nil, nil, nil, nil, fmt.Errorf("unknown strategies.auth provider %q", prov)
	}
	insecureRemote := cfg.Runtime.Debug.InsecureRemote != nil && *cfg.Runtime.Debug.InsecureRemote
	var nowFn func() time.Time
	if clk != nil {
		nowFn = clk.Now
	}
	res, err := authFactory(ctx, cfg.Strategies.Auth.Config.AsRawConfig(), spiauth.BuildOptions{
		Production:     prod,
		Now:            nowFn,
		Logger:         logger,
		RuntimeAddr:    cfg.Runtime.Addr,
		InsecureRemote: insecureRemote,
		Offline:        offline,
		BusinessLines:  blSource,
	})
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("strategies.auth %q: %w", prov, err)
	}
	mgr.Register("auth", res.Authenticator)
	if res.NodeAuthenticator != nil && !sameComponent(res.NodeAuthenticator, res.Authenticator) {
		mgr.Register("auth-node", res.NodeAuthenticator)
	}
	if res.Directory != nil && !sameComponent(res.Directory, res.Authenticator) && !sameComponent(res.Directory, res.NodeAuthenticator) {
		mgr.Register("auth-directory", res.Directory)
	}

	verifier, clientAccessPolicy, customDomainFn, err := auth.FromSPI(res, prod)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	var nodeAuth node.Authenticator
	if !authenticated && !bool(prod) && res.NodeAuthenticator == nil {
		nodeAuth = node.InsecureDevAuth{}
	} else {
		nodeAuth = node.AuthenticatorFromSPI(res.NodeAuthenticator, verifier)
	}
	reloader, _ := res.Authenticator.(spiauth.BusinessLineReloader)

	var trackLines bool
	var initialLines []auth.BusinessLine
	if reloader != nil {
		trackLines = true
	} else {
		initialLines = lines
	}
	authz := newDynamicAuthz(verifier, nodeAuth, clientAccessPolicy, !authenticated, trackLines, initialLines)
	identityDomainFn := authz.IdentityDomain
	if customDomainFn != nil {
		identityDomainFn = customDomainFn
	}
	var effectiveClientAccess auth.ClientAccessPolicy
	if trackLines || clientAccessPolicy != nil {
		effectiveClientAccess = authz
	}
	return authz, reloader, identityDomainFn, effectiveClientAccess, nil
}

func prepareObservabilityStrategies(
	ctx context.Context,
	reg *Registry,
	cfg *Config,
	roles map[spi.Role]bool,
	prod spi.ProductionMode,
	secretsStore spisecrets.SecretStore,
	opts *wiring.Options,
	mgr *LifecycleManager,
	logger *slog.Logger,
) (spiobs.MetricsExporter, error) {
	roleStrings := make([]string, 0, len(roles))
	for r := range roles {
		roleStrings = append(roleStrings, string(r))
	}
	slices.Sort(roleStrings)

	var (
		spiTraceExp spiobs.SpanExporter
		metricsExp  spiobs.MetricsExporter
	)
	if reg != nil {
		if traceProv := strings.TrimSpace(cfg.Strategies.Observability.Tracing.Provider); traceProv != "" {
			traceFactory, ok := Tracing.Lookup(reg, traceProv)
			if !ok {
				return nil, fmt.Errorf("unknown observability.tracing provider %q", traceProv)
			}
			exp, terr := traceFactory(ctx, cfg.Strategies.Observability.Tracing.Config.AsRawConfig(), spiobs.TracingOptions{
				Production: prod,
				Roles:      roleStrings,
				Logger:     logger,
				Secrets:    secretsStore,
			})
			if terr != nil {
				return nil, fmt.Errorf("observability.tracing %q: %w", traceProv, terr)
			}
			spiTraceExp = exp
			mgr.Register("tracing-spi", spiTraceExp)
		}
		if metricsProv := strings.TrimSpace(cfg.Strategies.Observability.Metrics.Provider); metricsProv != "" {
			metricsFactory, ok := Metrics.Lookup(reg, metricsProv)
			if !ok {
				return nil, fmt.Errorf("unknown observability.metrics provider %q", metricsProv)
			}
			mexp, merr := metricsFactory(ctx, cfg.Strategies.Observability.Metrics.Config.AsRawConfig(), spiobs.MetricsOptions{
				Source:     metrics.Handler(),
				Production: prod,
				Logger:     logger,
			})
			if merr != nil {
				return nil, fmt.Errorf("observability.metrics %q: %w", metricsProv, merr)
			}
			metricsExp = mexp
			mgr.Register("metrics", metricsExp)
		}
	}
	traceLogs := cfg.Runtime.Debug.Trace != nil && *cfg.Runtime.Debug.Trace
	switch {
	case spiTraceExp != nil && traceLogs:
		opts.Observability.Tracer = tracing.NewWithSpanExporter(logger, spiTraceExp)
	case spiTraceExp != nil:
		opts.Observability.Tracer = tracing.NewWithSpanExporter(nil, spiTraceExp)
	case traceLogs:
		opts.Observability.Tracer = tracing.New(logger)
	}
	return metricsExp, nil
}
