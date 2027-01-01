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
)

type runtimeSetup struct {
	extRegs         []wiring.AdapterRegistration
	extClients      map[string]*httpadapter.Client
	opts            wiring.Options
	targets         *target.MemRegistry
	targetsFound    bool
	lines           []auth.BusinessLine
	authz           *dynamicAuthz
	jwtVerifier     *auth.JWT
	jwtAudience     string
	outboxTokens    *outbox.TokenCodec
	metricsExporter spiobs.MetricsExporter
	kernelKeys      *auth.KernelKeyring
	devTarget       *target.Target
	lifecycle       *LifecycleManager
}

// jwksController serializes JWKS background refresher restarts across hot reloads
// and graceful shutdown so no goroutine or cancel func races.
type jwksController struct {
	mu     sync.Mutex
	parent context.Context
	logger *slog.Logger
	cancel context.CancelFunc
}

func (c *jwksController) Restart(jv *auth.JWT) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cancel != nil {
		c.cancel()
		c.cancel = nil
	}
	if jv != nil && jv.HasJWKS() {
		var jctx context.Context
		jctx, c.cancel = context.WithCancel(c.parent)
		jv.StartJWKSRefresh(jctx, auth.DefaultJWKSInterval, func(err error) {
			c.logger.Warn("business line jwks refresh failed", "err_code", tracing.ErrorCode(err))
		})
	}
}

func (c *jwksController) Stop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cancel != nil {
		c.cancel()
		c.cancel = nil
	}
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
	var rolesOverride []string
	if strings.TrimSpace(*rolesFlag) != "" {
		rolesOverride = []string{*rolesFlag}
	}
	cfg, err := LoadConfig(LoadOptions{
		ConfigPath:      *configPath,
		ProfileOverride: *profile,
		RolesOverride:   rolesOverride,
	}, a.reg)
	if err != nil {
		return err
	}
	if dir := strings.TrimSpace(*dataDir); dir != "" && strings.TrimSpace(*configPath) == "" {
		cfg.Strategies.Storage = StrategySpec{
			Provider: "file",
			Config:   RawYAMLFromValue(map[string]any{"dir": filepath.Join(dir, "state")}),
		}
		cfg.Strategies.Blob = StrategySpec{
			Provider: "fs",
			Config:   RawYAMLFromValue(map[string]any{"dir": filepath.Join(dir, "blobs")}),
		}
	}
	return a.ServeConfig(ctx, cfg)
}

// ServeConfig validates and runs a resolved YAML v1 Config until ctx is cancelled
// or SIGINT/SIGTERM is received. Every acquired resource is registered into a
// single LifecycleManager so failure rollback and graceful shutdown follow one
// deterministic LIFO teardown order.
func (a *App) ServeConfig(ctx context.Context, cfg *Config) error {
	if _, err := Preflight(cfg, a.reg); err != nil {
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

	setup, err := prepareRuntime(runCtx, a.reg, cfg, roles, cs, logger)
	if err != nil {
		return err
	}
	mgr := setup.lifecycle
	defer func() { _ = mgr.CloseAll(context.Background()) }()

	jwks := &jwksController{parent: runCtx, logger: logger}
	mgr.RegisterCleanup("jwks", jwks.Stop)
	jwks.Restart(setup.jwtVerifier)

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
	b, closeStorage, err := openRuntimeStorage(storageCtx, a.reg, cfg, roles, opts.Clock, logger)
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
	if err := attachRuntimeDependencies(runCtx, storageCtx, a.reg, cfg, roles, b, opts, mgr, logger); err != nil {
		return err
	}

	kernel, err := wiring.Build(b.Stores, *opts)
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

	moduleRoutes := make(map[string]http.Handler)
	for _, mod := range a.reg.CapabilityModules() {
		if err := mod.Register(runCtx, ModuleContext{
			Config:    cfg,
			Roles:     roles,
			Lifecycle: mgr,
			Logger:    logger,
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
	prodMode := spi.ProductionMode(cfg.IsProduction())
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
	startHotReloadWatchers(runCtx, &wg, cs, cfg, roles, setup, jwks, &retention, canArchive, prodMode, logger)

	started.Store(true)
	logServingStartup(logger, cfg, roles, proc)
	err = serveRolesWithTimeout(runCtx, stop, httpShutdownTimeout(drainTimeout), servers...)
	wg.Wait()
	return err
}

func maybeStartDevDecider(cfg *Config, roles map[spi.Role]bool, setup *runtimeSetup, mgr *LifecycleManager, logger *slog.Logger) error {
	if !shouldStartDevDecider(cfg, roles, setup.targets, setup.targetsFound) {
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
	opts *wiring.Options,
	mgr *LifecycleManager,
	logger *slog.Logger,
) error {
	blobs, err := openArtifacts(runCtx, reg, cfg, logger)
	if err != nil {
		return err
	}
	mgr.Register("blob", blobs)
	opts.Blobs = blobs

	local := live.NewMemBusWithDeletions(storageCtx, b.Deletions)
	liveBus, closeLiveBus, err := buildLiveBus(storageCtx, reg, cfg, local, b.Log, logger)
	if err != nil {
		return err
	}
	if closeLiveBus != nil {
		if _, hasCloser := liveBus.(spi.Closer); !hasCloser {
			mgr.Register("livebus", liveBus)
		}
		mgr.RegisterCloser("livebus", closeLiveBus)
	} else {
		mgr.Register("livebus", liveBus)
	}
	opts.Observability.Live = liveBus

	admission, admissionComp, err := buildAdmission(runCtx, reg, cfg, roles, b.Queue, opts.Clock, logger)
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
	jwks *jwksController,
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
			if cfg.Strategies.Auth.Provider == "jwt" {
				if len(nextLines) == 0 {
					return errors.New("businesslines reload produced empty set")
				}
				nextJWT, err := auth.NewJWT(setup.jwtAudience, setup.opts.Clock, nextLines...)
				if err != nil {
					return err
				}
				if nextJWT.HasJWKS() {
					rctx, cancel := context.WithTimeout(runCtx, 5*time.Second)
					rerr := nextJWT.RefreshJWKS(rctx)
					cancel()
					if rerr != nil {
						return rerr
					}
				}
				nextClientAccess, err := auth.NewClientAccess(nextLines)
				if err != nil {
					return err
				}
				// 单次原子发布 verifier、nodeAuth、clientAccess 与 identityDomains。
				setup.authz.Publish(nextJWT, nextNodeAuth(nextJWT), nextClientAccess, nextLines)
				setup.jwtVerifier = nextJWT
				jwks.Restart(nextJWT)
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

func nextNodeAuth(v auth.Verifier) node.Authenticator {
	return node.TokenAuth{Verifier: v}
}

func prepareRuntime(ctx context.Context, reg *Registry, cfg *Config, roles map[spi.Role]bool, cs *catalogSources, logger *slog.Logger) (*runtimeSetup, error) {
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

	sessionKeySecret, outboxTokens, err := loadGatewaySecrets(ctx, reg, cfg, roles, logger)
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

	authz, jwtVerifier, audience, identityDomainFn, effectiveClientAccess, err := prepareAuthStrategy(ctx, reg, cfg, prod, clk, lines, mgr, logger)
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
	if cfg.Strategies.Auth.Provider == "none" && !isLoopbackAddr(cfg.Runtime.Addr) {
		logger.Warn("auth=none on a non-loopback address (insecure_remote): anyone on this network can act as any user; debugging only", "addr", cfg.Runtime.Addr)
	}

	externalPolicy, err := buildPolicyEvaluator(ctx, reg, cfg.Strategies.Policy, prod, clk, logger)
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

	extRegs, extClients, err := configureAdapterCatalog(ctx, cfg, roles, cs, &opts)
	if err != nil {
		return nil, err
	}

	metricsExp, err := prepareObservabilityStrategies(ctx, reg, cfg, roles, prod, &opts, mgr, logger)
	if err != nil {
		return nil, err
	}

	prepared = true
	return &runtimeSetup{
		extRegs: extRegs, extClients: extClients,
		opts: opts, targets: targets, targetsFound: targetsFound, lines: lines,
		authz:       authz,
		jwtVerifier: jwtVerifier, jwtAudience: audience,
		outboxTokens: outboxTokens, metricsExporter: metricsExp,
		kernelKeys: kernelKeys, lifecycle: mgr,
	}, nil
}

func prepareAuthStrategy(
	ctx context.Context,
	reg *Registry,
	cfg *Config,
	prod spi.ProductionMode,
	clk clock.Clock,
	lines []auth.BusinessLine,
	mgr *LifecycleManager,
	logger *slog.Logger,
) (*dynamicAuthz, *auth.JWT, string, func(string) (string, bool), auth.ClientAccessPolicy, error) {
	var (
		verifier           auth.Verifier
		nodeAuth           node.Authenticator
		jwtVerifier        *auth.JWT
		audience           string
		clientAccessPolicy auth.ClientAccessPolicy
		customDomainFn     func(string) (string, bool)
		err                error
	)
	if reg != nil {
		if authFactory, ok := reg.AuthFactory(cfg.Strategies.Auth.Provider); ok {
			res, ferr := authFactory(ctx, cfg.Strategies.Auth.Config.AsRawConfig(), spiauth.BuildOptions{
				Production: prod,
				Now:        clk.Now,
				Logger:     logger,
			})
			if ferr != nil {
				return nil, nil, "", nil, nil, fmt.Errorf("strategies.auth %q: %w", cfg.Strategies.Auth.Provider, ferr)
			}
			mgr.RegisterCloser("auth", res.Close)
			v, ca, df, aerr := auth.FromSPI(res, prod)
			if aerr != nil {
				return nil, nil, "", nil, nil, aerr
			}
			verifier, nodeAuth = v, node.AuthenticatorFromSPI(res.NodeAuthenticator, v)
			if ca != nil {
				clientAccessPolicy = ca
			}
			if df != nil {
				customDomainFn = df
			}
		}
	}
	if verifier == nil {
		verifier, nodeAuth, jwtVerifier, audience, err = buildAuthenticator(cfg, lines, clk)
		if err != nil {
			return nil, nil, "", nil, nil, err
		}
		if jwtVerifier != nil && jwtVerifier.HasJWKS() {
			rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			rerr := jwtVerifier.RefreshJWKS(rctx)
			cancel()
			if rerr != nil {
				return nil, nil, "", nil, nil, errors.New("initial JWKS refresh failed for sources.businesslines")
			}
		}
		if cfg.Strategies.Auth.Provider == "jwt" {
			ca, cerr := auth.NewClientAccess(lines)
			if cerr != nil {
				return nil, nil, "", nil, nil, cerr
			}
			if ca != nil {
				clientAccessPolicy = ca
			}
		}
	}
	trackLines := cfg.Strategies.Auth.Provider == "jwt"
	authz := newDynamicAuthz(verifier, nodeAuth, clientAccessPolicy, cfg.Strategies.Auth.Provider == "none", trackLines, lines)
	identityDomainFn := authz.IdentityDomain
	if customDomainFn != nil {
		identityDomainFn = customDomainFn
	}
	var effectiveClientAccess auth.ClientAccessPolicy
	if trackLines || clientAccessPolicy != nil {
		effectiveClientAccess = authz
	}
	return authz, jwtVerifier, audience, identityDomainFn, effectiveClientAccess, nil
}

func prepareObservabilityStrategies(
	ctx context.Context,
	reg *Registry,
	cfg *Config,
	roles map[spi.Role]bool,
	prod spi.ProductionMode,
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
			traceFactory, ok := reg.TracingFactory(traceProv)
			if !ok {
				return nil, fmt.Errorf("unknown observability.tracing provider %q", traceProv)
			}
			exp, terr := traceFactory(ctx, cfg.Strategies.Observability.Tracing.Config.AsRawConfig(), spiobs.TracingOptions{
				Production: prod,
				Roles:      roleStrings,
				Logger:     logger,
			})
			if terr != nil {
				return nil, fmt.Errorf("observability.tracing %q: %w", traceProv, terr)
			}
			spiTraceExp = exp
			if spiTraceExp != nil {
				mgr.RegisterCloser("tracing-spi", func(c context.Context) error {
					shutdownCtx, cancel := context.WithTimeout(c, 5*time.Second)
					defer cancel()
					if serr := spiTraceExp.Shutdown(shutdownCtx); serr != nil {
						logger.Warn("spi trace exporter shutdown failed", "err_code", tracing.ErrorCode(serr))
					}
					return nil
				})
			}
		}
		if metricsProv := strings.TrimSpace(cfg.Strategies.Observability.Metrics.Provider); metricsProv != "" {
			metricsFactory, ok := reg.MetricsFactory(metricsProv)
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
			if metricsExp != nil {
				mgr.RegisterCloser("metrics", func(c context.Context) error {
					shutdownCtx, cancel := context.WithTimeout(c, 5*time.Second)
					defer cancel()
					if serr := metricsExp.Shutdown(shutdownCtx); serr != nil {
						logger.Warn("metrics exporter shutdown failed", "err_code", tracing.ErrorCode(serr))
					}
					return nil
				})
			}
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
