package server

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	adaptera2a "github.com/ruipengliu/yanshi/internal/extensions/a2a"
	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/extensions/httpadapter"
	"github.com/ruipengliu/yanshi/internal/gateway/modelapi"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/faults"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/spi"
	spiauth "github.com/ruipengliu/yanshi/spi/auth"
	spiconfig "github.com/ruipengliu/yanshi/spi/config"
	spimodel "github.com/ruipengliu/yanshi/spi/model"
	spiobs "github.com/ruipengliu/yanshi/spi/observability"
)

type namedCloser struct {
	name string
	fn   func(context.Context) error
}

type runtimeSetup struct {
	a2aRegs         []wiring.AdapterRegistration
	extRegs         []wiring.AdapterRegistration
	extClients      map[string]*httpadapter.Client
	opts            wiring.Options
	targets         *target.MemRegistry
	targetsFound    bool
	lines           []auth.BusinessLine
	prices          *usage.PriceList
	limits          map[string]usage.Limits
	clientAccess    *auth.ClientAccess
	dynVerifier     *dynamicVerifier
	dynNodeAuth     *dynamicNodeAuth
	tenantPolicies  *dynamicTenantPolicies
	jwtVerifier     *auth.JWT
	jwtAudience     string
	outboxTokens    *outbox.TokenCodec
	traceExporter   *tracing.Exporter
	spiSpanExporter spiobs.SpanExporter
	metricsExporter spiobs.MetricsExporter
	closers         []namedCloser
	kernelKeys      *auth.KernelKeyring
	devTarget       *target.Target
	modelGW         *model.Gateway
	modelLimits     model.Limits
	minBGSet        bool
	modelSpecs      []string
	providers       cli.Providers
	injector        *faults.Injector
}

// Serve parses minimal CLI entry flags (-config / -profile / -roles) and runs
// the Yanshi server. Omitting all flags activates the default "local" Profile.
func (a *App) Serve(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	configPath := cli.PrivateString(fs, "config", os.Getenv("YANSHI_CONFIG"), "YAML v2 声明式配置文件路径（留空则按默认 local Profile 启动）")
	profile := fs.String("profile", "", "覆盖部署 Profile（例如 local / selfhost / 自定义云 Profile）")
	rolesFlag := fs.String("roles", "", "覆盖本进程承担的角色，逗号分隔（gateway,worker,sandbox,janitor,adapter 或 all）")
	if err := parseFlags(fs, args, a.stdout, a.stderr); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("unexpected argument: serve accepts flags only")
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
	return a.ServeConfig(ctx, cfg)
}

// ServeConfig validates and runs a resolved YAML v2 Config until ctx is cancelled
// or SIGINT/SIGTERM is received.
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

	adapterToken := os.Getenv("YANSHI_ADAPTER_TOKEN")
	listenAdapter, err := adapterListenAddr(roles, cfg.Strategies.Adapters.AdapterAddr, adapterToken)
	if err != nil {
		return err
	}
	mcpSource, mcpConn, err := configureMCPAccess(runCtx, roles, cs, cfg.Strategies.Adapters.AdapterURL, adapterToken, nil, logger)
	if err != nil {
		return err
	}
	if err := validateMCPControlled(cfg, roles, mcpConn); err != nil {
		return err
	}
	if cfg.Strategies.Adapters.A2AConfig != "" && len(roles) == 1 && roles[spi.RoleAdapter] {
		if len(mcpConn.Servers) != 0 {
			return errors.New("run an independent A2A adapter with an empty MCP source")
		}
		a2aHandler, closeA2A, err := configureA2A(runCtx, a.reg, cfg, roles, adapterToken, nil, logger)
		if err != nil {
			return err
		}
		defer closeA2A()
		ln, err := bindAdapter(listenAdapter, adapterToken)
		if err != nil {
			return err
		}
		defer func() { _ = ln.Close() }()
		logger.Info("adapter serving", "addr", ln.Addr().String())
		return serveRolesWithTimeout(runCtx, stop, httpShutdownTimeout(drainTimeout), roleServer{"adapter", ln, &http.Server{Handler: a2aHandler, ReadHeaderTimeout: 10 * time.Second}})
	}

	setup, err := prepareRuntime(runCtx, a.reg, cfg, roles, cs, mcpSource, logger)
	if err != nil {
		return err
	}
	lifecycleMgr := &LifecycleManager{}
	for _, cl := range setup.closers {
		lifecycleMgr.RegisterCloser(cl.name, cl.fn)
	}
	if setup.traceExporter != nil {
		lifecycleMgr.RegisterCloser("tracing", func(c context.Context) error {
			shutdownCtx, cancel := context.WithTimeout(c, 5*time.Second)
			defer cancel()
			if serr := setup.traceExporter.Shutdown(shutdownCtx); serr != nil {
				logger.Warn("otlp trace exporter shutdown failed", "err_code", tracing.ErrorCode(serr))
			}
			return nil
		})
	}
	if setup.spiSpanExporter != nil {
		lifecycleMgr.RegisterCloser("tracing-spi", func(c context.Context) error {
			shutdownCtx, cancel := context.WithTimeout(c, 5*time.Second)
			defer cancel()
			if serr := setup.spiSpanExporter.Shutdown(shutdownCtx); serr != nil {
				logger.Warn("spi trace exporter shutdown failed", "err_code", tracing.ErrorCode(serr))
			}
			return nil
		})
	}
	if setup.metricsExporter != nil {
		lifecycleMgr.RegisterCloser("metrics", func(c context.Context) error {
			shutdownCtx, cancel := context.WithTimeout(c, 5*time.Second)
			defer cancel()
			if serr := setup.metricsExporter.Shutdown(shutdownCtx); serr != nil {
				logger.Warn("metrics exporter shutdown failed", "err_code", tracing.ErrorCode(serr))
			}
			return nil
		})
	}
	defer func() {
		_ = lifecycleMgr.CloseAll(context.Background())
	}()

	var jwksCancel context.CancelFunc
	startJWKS := func(jv *auth.JWT) {
		if jwksCancel != nil {
			jwksCancel()
			jwksCancel = nil
		}
		if jv != nil && jv.HasJWKS() {
			var jctx context.Context
			jctx, jwksCancel = context.WithCancel(runCtx)
			jv.StartJWKSRefresh(jctx, auth.DefaultJWKSInterval, func(err error) {
				logger.Warn("business line jwks refresh failed", "err_code", tracing.ErrorCode(err))
			})
		}
	}
	startJWKS(setup.jwtVerifier)
	defer func() {
		if jwksCancel != nil {
			jwksCancel()
		}
	}()

	var localA2A adaptera2a.Handler
	localCheck := &localA2ACheck{}
	if cfg.Strategies.Adapters.A2AConfig != "" {
		var closeA2A func()
		localA2A, closeA2A, err = configureA2A(runCtx, a.reg, cfg, roles, adapterToken, localCheck, logger)
		if err != nil {
			return err
		}
		lifecycleMgr.RegisterCloser("a2a", func(context.Context) error { closeA2A(); return nil })
	}
	if err := setup.configureA2AWorker(runCtx, cfg, roles, adapterToken, localA2A.Adapter); err != nil {
		return err
	}
	if err := setup.configureExternalAdapters(runCtx, roles); err != nil {
		return err
	}

	var listeners roleListeners
	defer listeners.close()
	if err := listeners.bind(cfg, roles, listenAdapter, adapterToken); err != nil {
		return err
	}
	if shouldStartDevDecider(cfg, roles, setup.targets, setup.targetsFound) {
		devTarget, closeDevDecider, err := startDevDecider()
		if err != nil {
			return err
		}
		defer closeDevDecider()
		if err := setup.targets.Register(devTarget); err != nil {
			return fmt.Errorf("register default dev target: %w", err)
		}
		setup.devTarget = devTarget
		logger.Info(`default dev target "assistant" active; run 'yanshi chat' or open /console`,
			"business_line", devTarget.BusinessLine, "target", devTarget.ID, "decider_url", devTarget.Decider.URL)
	}

	opts := &setup.opts
	storageCtx, stopStorage := context.WithCancel(context.Background())
	b, closeStorage, err := openRuntimeStorage(storageCtx, a.reg, cfg, cs, opts.Clock, logger)
	if err != nil {
		stopStorage()
		return err
	}
	defer func() {
		stopStorage()
		closeStorage()
	}()
	opts.Limits.Meter, opts.Limits.Quotas = b.metering(setup.prices, setup.limits, logger)

	var started atomic.Bool
	ready := &readiness{
		st:        b,
		roles:     roles,
		lifecycle: lifecycleMgr,
		serving:   func() bool { return started.Load() && runCtx.Err() == nil },
	}
	blobs, provider, sbxDesc, err := openArtifactsAndSandbox(runCtx, a.reg, cfg, roles, logger)
	if err != nil {
		return err
	}
	opts.Blobs = blobs
	proc := ids.Random()()[:8]

	var metricsHandler http.Handler
	if setup.metricsExporter != nil {
		metricsHandler = setup.metricsExporter.Handler()
	}

	var servers []roleServer
	local := live.NewMemBusWithDeletions(storageCtx, b.Deletions)
	liveBus, peerSrv, closeLiveBus, err := buildLiveBusServer(storageCtx, a.reg, cfg, listeners.peerEndpoint, local, b.Log, ready, metricsHandler, listeners.peer != nil, logger)
	if err != nil {
		return err
	}
	if closeLiveBus != nil {
		lifecycleMgr.RegisterCloser("livebus", closeLiveBus)
	}
	opts.Observability.Live, opts.Observability.LiveEndpoint = liveBus, listeners.peerEndpoint
	if peerSrv != nil {
		servers = append(servers, roleServer{"peer", listeners.peer, peerSrv})
	}

	kernel := wiring.New(b.Stores, *opts)
	localCheck.svc = kernel.Service
	if mcpConn != nil {
		mcpConn.Artifacts = kernel.Artifacts
		defer mcpConn.Close()
		if cfg.Strategies.Adapters.A2AConfig == "" || len(mcpConn.Servers) > 0 {
			if err := configureMCPControlled(runCtx, cfg, roles, mcpConn, kernel); err != nil {
				return err
			}
		}
	}
	if listeners.adapter != nil {
		handler := http.NewServeMux()
		handler.Handle("/", serveAdapterMux(mcpConn, adapterToken))
		if localA2A.Adapter != nil {
			handler.Handle(adaptera2a.HTTPPrefix, localA2A)
		}
		srv := &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 120 * time.Second}
		servers = append(servers, roleServer{"adapter", listeners.adapter, srv})
	}
	if err := configureAdmission(runCtx, a.reg, cfg, roles, kernel, opts.Clock, logger); err != nil {
		return err
	}

	var wg sync.WaitGroup
	if listeners.gateway != nil {
		srv, gw, err := buildGatewayServer(runCtx, a.reg, cfg, kernel, ready, opts.Clock, logger)
		if err != nil {
			return err
		}
		servers = append(servers, roleServer{"gateway", listeners.gateway, srv})
		wg.Go(func() {
			<-runCtx.Done()
			gw.Shutdown()
		})
	}
	startWorkers(runCtx, &wg, cfg, roles, kernel, proc)
	startMaintenance(runCtx, &wg, cfg, roles, setup, kernel, proc, provider, sbxDesc)

	// Start fail-closed dynamic watchers for all 5 hot-reloadable sources.
	var reloadMu sync.Mutex
	cs.startWatchers(
		runCtx,
		&wg,
		// 1. targets hot-reload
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
			if err := validateTargetsAgainstKeys(cfg, roles, next, setup.kernelKeys, logger); err != nil {
				return err
			}
			if err := setup.targets.Reload(next); err != nil {
				return err
			}
			logger.Info("targets config reloaded", "active_targets", len(setup.targets.List("")))
			return nil
		},
		// 2. shards routing hot-reload
		func(doc spiconfig.DocumentSnapshot) error {
			ver, nextDigest, err := b.backend.SwapShards(doc.Single)
			if err != nil {
				return err
			}
			if nextDigest != "" {
				logger.Info("shard locator reloaded", "version", ver, "digest", nextDigest)
			}
			return nil
		},
		// 3. businesslines atomic hot-reload
		func(doc spiconfig.DocumentSnapshot) error {
			reloadMu.Lock()
			defer reloadMu.Unlock()
			nextLines, err := decodeBusinessLinesSnapshot(doc)
			if err != nil {
				return err
			}
			if cfg.Strategies.Auth.Provider == "jwt" {
				if len(nextLines) == 0 {
					return errors.New("businesslines reload produced empty set")
				}
				nextJWT, err := auth.NewJWT(setup.jwtAudience, opts.Clock, nextLines...)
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
				if setup.clientAccess != nil {
					if err := setup.clientAccess.Reload(nextLines); err != nil {
						return err
					}
				}
				setup.dynVerifier.Swap(nextJWT)
				setup.dynNodeAuth.Swap(nextNodeAuth(nextJWT))
				setup.jwtVerifier = nextJWT
				startJWKS(nextJWT)
			}
			setup.lines = nextLines
			setup.tenantPolicies.Update(nextLines)
			if opts.Limits.Quotas != nil {
				opts.Limits.Quotas.SetLimits(extractQuotaLimits(nextLines))
			}
			logger.Info("businesslines config reloaded", "count", len(nextLines))
			return nil
		},
		// 4. pricing atomic hot-reload
		func(doc spiconfig.DocumentSnapshot) error {
			reloadMu.Lock()
			defer reloadMu.Unlock()
			nextPrices, _, err := loadPricingFromBytes(doc.Single, true, setup.lines, setup.targets, logger, setup.providers)
			if err != nil {
				return err
			}
			setup.prices = nextPrices
			if opts.Limits.Meter != nil {
				opts.Limits.Meter.SetPrices(nextPrices)
			}
			logger.Info("pricing config reloaded")
			return nil
		},
		// 5. providers atomic hot-reload
		func(doc spiconfig.DocumentSnapshot) error {
			reloadMu.Lock()
			defer reloadMu.Unlock()
			nextProviders, err := cli.ParseProviders(doc.Single)
			if err != nil {
				return err
			}
			providerLimits, err := nextProviders.ModelLimits(setup.modelLimits, setup.minBGSet, setup.modelSpecs)
			if err != nil {
				return err
			}
			nextGW := nextProviders.Gateway(logger, setup.modelLimits, providerLimits, setup.injector)
			setup.providers = nextProviders
			if setup.modelGW != nil {
				setup.modelGW.Swap(nextGW)
			}
			logger.Info("model providers config reloaded")
			return nil
		},
		logger,
	)

	started.Store(true)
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
		"console", cfg.Runtime.Debug.Console != nil && *cfg.Runtime.Debug.Console,
		"live_endpoint", opts.Observability.LiveEndpoint,
	)
	if listeners.adapter != nil {
		logger.Info("adapter serving", "addr", listeners.adapter.Addr().String())
	}
	err = serveRolesWithTimeout(runCtx, stop, httpShutdownTimeout(drainTimeout), servers...)
	wg.Wait()
	stopStorage()
	return err
}

func nextNodeAuth(v auth.Verifier) node.Authenticator {
	return node.TokenAuth{Verifier: v}
}

func prepareRuntime(ctx context.Context, reg *Registry, cfg *Config, roles map[spi.Role]bool, cs *catalogSources, mcpSource capability.MCPSource, logger *slog.Logger) (*runtimeSetup, error) {
	var closers []namedCloser
	prod := spi.ProductionMode(cfg.IsProduction())
	clk := clock.Real{}

	var mc builtinModelConfig
	if cfg.Strategies.Model.Provider == "" || cfg.Strategies.Model.Provider == "builtin" {
		if err := cfg.Strategies.Model.Config.AsRawConfig().Decode(&mc); err != nil {
			return nil, err
		}
	}
	providers, err := cs.loadProviders(ctx)
	if err != nil {
		return nil, err
	}
	baseLimits := cli.DefaultModelLimits
	if mc.Timeout != "" {
		baseLimits.Timeout, _ = ParseDuration(mc.Timeout, baseLimits.Timeout)
	}
	if mc.Deadline != "" {
		baseLimits.Deadline, _ = ParseDuration(mc.Deadline, baseLimits.Deadline)
	}
	if mc.Retries != nil {
		baseLimits.Retries = *mc.Retries
	}
	baseLimits.MaxConcurrency = mc.Concurrency
	minBGSet := mc.MinBackground != nil
	if minBGSet {
		baseLimits.MinBackground = *mc.MinBackground
	}
	baseLimits.RPS = mc.RPS
	baseLimits.BreakerThreshold = mc.BreakerThreshold
	if mc.BreakerCooldown != "" {
		baseLimits.BreakerCooldown, _ = ParseDuration(mc.BreakerCooldown, 0)
	}
	modelLimits, err := cli.ConfigureModelLimits(baseLimits, minBGSet)
	if err != nil {
		return nil, err
	}
	providerLimits, err := providers.ModelLimits(modelLimits, minBGSet, mc.ModelLimits)
	if err != nil {
		return nil, err
	}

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

	var (
		verifier           auth.Verifier
		nodeAuth           node.Authenticator
		jwtVerifier        *auth.JWT
		audience           string
		clientAccess       *auth.ClientAccess
		clientAccessPolicy auth.ClientAccessPolicy
	)
	tenantPolicies := newDynamicTenantPolicies(cfg.Strategies.Auth.Provider == "none", lines)
	consentEnabledFn := tenantPolicies.ConsentEnabled
	identityDomainFn := tenantPolicies.IdentityDomain

	if reg != nil {
		if authFactory, ok := reg.AuthFactory(cfg.Strategies.Auth.Provider); ok {
			res, ferr := authFactory(ctx, cfg.Strategies.Auth.Config.AsRawConfig(), spiauth.BuildOptions{
				Production: prod,
				Now:        clk.Now,
				Logger:     logger,
			})
			if ferr != nil {
				return nil, fmt.Errorf("strategies.auth %q: %w", cfg.Strategies.Auth.Provider, ferr)
			}
			if res.Close != nil {
				closers = append(closers, namedCloser{name: "auth", fn: res.Close})
			}
			v, na, ca, cf, df, aerr := adaptSPIAuth(res)
			if aerr != nil {
				return nil, aerr
			}
			verifier, nodeAuth = v, na
			if ca != nil {
				clientAccessPolicy = ca
			}
			if cf != nil {
				consentEnabledFn = cf
			}
			if df != nil {
				identityDomainFn = df
			}
		}
	}
	if verifier == nil {
		verifier, nodeAuth, jwtVerifier, audience, err = buildAuthenticator(cfg, lines, clk)
		if err != nil {
			return nil, err
		}
		if jwtVerifier != nil && jwtVerifier.HasJWKS() {
			rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			rerr := jwtVerifier.RefreshJWKS(rctx)
			cancel()
			if rerr != nil {
				return nil, errors.New("initial JWKS refresh failed for sources.businesslines")
			}
		}
		if cfg.Strategies.Auth.Provider == "jwt" {
			clientAccess, err = auth.NewClientAccess(lines)
			if err != nil {
				return nil, err
			}
			if clientAccess != nil {
				clientAccessPolicy = clientAccess
			}
		}
	}
	dynVerifier := newDynamicVerifier(verifier)
	dynNodeAuth := newDynamicNodeAuth(nodeAuth)

	kernelKeys, err := loadRoleKeysFromKMS(ctx, reg, cfg.Strategies.KMS, roles, prod, clk)
	if err != nil {
		return nil, err
	}
	if err := validateTargetsAgainstKeys(cfg, roles, targets, kernelKeys, logger); err != nil {
		return nil, err
	}
	if cfg.Strategies.Auth.Provider == "none" && !isLoopbackAddr(cfg.Runtime.Addr) {
		logger.Warn("auth=none on a non-loopback address (insecure_remote): anyone on this network can act as any user; debugging only", "addr", cfg.Runtime.Addr)
	}

	loopMax := mc.LoopModelConcurrency
	if loopMax == 0 {
		loopMax = modelapi.DefaultEndpointMax
	}
	if loopMax < 0 {
		return nil, errors.New("strategies.model.loop_model_concurrency must be positive")
	}
	if kernelKeys != nil && kernelKeys.HasStepKeys() && modelLimits.MaxConcurrency > 0 && loopMax >= modelLimits.MaxConcurrency {
		return nil, errors.New("strategies.model.loop_model_concurrency must be positive and below model concurrency")
	}

	pricingBytes, hasPricing, err := cs.loadPricingBytes(ctx)
	if err != nil {
		return nil, err
	}
	prices, limits, err := loadPricingFromBytes(pricingBytes, hasPricing, lines, targets, logger, providers)
	if err != nil {
		return nil, err
	}
	moderator, err := buildModerator(ctx, reg, cfg.Strategies.Moderation, prod, clk, logger)
	if err != nil {
		return nil, err
	}
	disclosureHooks, err := buildDisclosureHooks(ctx, reg, cfg.Strategies.Disclosure, prod, clk, logger)
	if err != nil {
		return nil, err
	}
	acceptRelay, err := buildRelayPolicy(ctx, reg, cfg.Strategies.Relay, prod, clk, logger)
	if err != nil {
		return nil, err
	}
	var injector *faults.Injector
	if cfg.Runtime.Debug.Faults != nil && *cfg.Runtime.Debug.Faults {
		injector = &faults.Injector{}
		logger.Warn("fault injection enabled (runtime.debug.faults): debug deployments only")
	}

	var (
		gw            *model.Gateway
		modelProvider model.Provider
		spProvider    interface {
			Recognize(context.Context, []byte) (string, time.Duration, error)
			Synthesize(context.Context, string) ([]byte, int, error)
		}
	)
	if reg != nil {
		if modelFactory, ok := reg.ModelFactory(cfg.Strategies.Model.Provider); ok {
			mres, merr := modelFactory(ctx, cfg.Strategies.Model.Config.AsRawConfig(), spimodel.BuildOptions{
				Production: prod,
				Logger:     logger,
			})
			if merr != nil {
				return nil, fmt.Errorf("strategies.model %q: %w", cfg.Strategies.Model.Provider, merr)
			}
			if mres.Close != nil {
				closers = append(closers, namedCloser{name: "model", fn: mres.Close})
			}
			modelProvider = adaptSPIModelProvider(mres.Provider)
			spProvider = adaptSPISpeechProvider(mres.Speech)
		}
	}
	if modelProvider == nil {
		gw = providers.Gateway(logger, modelLimits, providerLimits, injector)
		modelProvider = gw
		ttsVoice := mc.TTSVoice
		if ttsVoice == "" {
			ttsVoice = cli.EnvOr("YANSHI_TTS_VOICE", "alloy")
		}
		spProvider, err = providers.Speech(mc.ASRModel, mc.TTSModel, ttsVoice)
		if err != nil {
			return nil, fmt.Errorf("speech provider: %w", err)
		}
	}

	pusher, err := buildNotifyPusher(ctx, reg, cfg.Strategies.Notify.Pusher, prod, clk, logger)
	if err != nil {
		return nil, err
	}
	waker, err := buildNotifyWaker(ctx, reg, cfg.Strategies.Notify.Waker, prod, clk, logger)
	if err != nil {
		return nil, err
	}
	leaseTTL, _ := ParseDuration(cfg.Runtime.LeaseTTL, 10*time.Second)
	drainTimeout, _ := ParseDuration(cfg.Runtime.DrainTimeout, 20*time.Second)

	opts := wiring.Options{
		Clock:          clk,
		Targets:        targets,
		MCP:            mcpSource,
		ApprovalFields: map[string]func(*v2.EffectIntent) ([]string, error){adaptera2a.AdapterID: adaptera2a.ApprovalParams},
		Security: wiring.SecurityOptions{
			RequireControlledDispatch: cfg.IsProduction(),
			Auth:                      dynVerifier,
			ClientAccess:              clientAccessPolicy,
			SessionKeySecret:          sessionKeySecret,
			KernelKeys:                kernelKeys,
			OutboxTokens:              outboxTokens,
			NodeAuth:                  dynNodeAuth,
			AcceptRelay:               acceptRelay,
			DisclosureHooks:           disclosureHooks,
			ConsentEnabled:            consentEnabledFn,
			IdentityDomain:            identityDomainFn,
			Moderator:                 moderator,
		},
		Models: wiring.ModelOptions{
			Model:        modelProvider,
			Speech:       spProvider,
			ASRModel:     mc.ASRModel,
			TTSModel:     mc.TTSModel,
			LoopModelMax: loopMax,
		},
		Limits: wiring.LimitOptions{
			DefaultTimeout: 30 * time.Minute,
			NodeCacheTTL:   10 * time.Second,
			LeaseTTL:       leaseTTL,
			DrainTimeout:   drainTimeout,
			SandboxTools:   cfg.Strategies.Sandbox.Provider != "" && cfg.Strategies.Sandbox.Provider != "none",
		},
		Observability: wiring.ObservabilityOptions{
			Logger:   logger,
			Pusher:   pusher,
			Waker:    waker,
			Injector: injector,
		},
	}
	if roles[spi.RoleGateway] {
		opts.Models.Realtime = providers.RealtimeGateway(logger)
	}
	a2aRegs, extRegs, extClients, err := configureAdapterCatalog(ctx, cfg, roles, cs, &opts)
	if err != nil {
		return nil, err
	}
	configureLineLimits(&opts, lines)

	roleStrings := make([]string, 0, len(roles))
	for r := range roles {
		roleStrings = append(roleStrings, string(r))
	}
	slices.Sort(roleStrings)

	var (
		traceExp    *tracing.Exporter
		spiTraceExp spiobs.SpanExporter
		metricsExp  spiobs.MetricsExporter
	)
	if reg != nil {
		if traceFactory, ok := reg.TracingFactory(cfg.Strategies.Observability.Tracing.Provider); ok {
			exp, terr := traceFactory(ctx, cfg.Strategies.Observability.Tracing.Config.AsRawConfig(), spiobs.TracingOptions{
				Production: prod,
				Roles:      roleStrings,
				Logger:     logger,
			})
			if terr != nil {
				return nil, fmt.Errorf("observability.tracing %q: %w", cfg.Strategies.Observability.Tracing.Provider, terr)
			}
			spiTraceExp = exp
		}
		if metricsFactory, ok := reg.MetricsFactory(cfg.Strategies.Observability.Metrics.Provider); ok {
			mexp, merr := metricsFactory(ctx, cfg.Strategies.Observability.Metrics.Config.AsRawConfig(), spiobs.MetricsOptions{
				Production: prod,
				Logger:     logger,
			})
			if merr != nil {
				return nil, fmt.Errorf("observability.metrics %q: %w", cfg.Strategies.Observability.Metrics.Provider, merr)
			}
			metricsExp = mexp
		}
	}
	if spiTraceExp == nil && cfg.Strategies.Observability.Tracing.Provider == "otlp-http" {
		var tc otlpTracingConfig
		if err := cfg.Strategies.Observability.Tracing.Config.AsRawConfig().Decode(&tc); err != nil {
			return nil, err
		}
		ep := strings.TrimSpace(tc.Endpoint)
		if ep == "" {
			ep = cli.EnvOr("YANSHI_OTEL_EXPORTER_OTLP_ENDPOINT",
				cli.EnvOr("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")))
		}
		if ep != "" {
			instanceID := tc.InstanceID
			if instanceID == "" {
				instanceID, _ = os.Hostname()
			}
			if instanceID == "" {
				instanceID = fmt.Sprintf("pid-%d", os.Getpid())
			}
			svcName := tc.ServiceName
			if svcName == "" {
				svcName = cli.EnvOr("OTEL_SERVICE_NAME", "yanshi")
			}
			headers := tc.Headers
			if len(headers) == 0 {
				headers = parseOTLPHeaders(cli.EnvOr("OTEL_EXPORTER_OTLP_TRACES_HEADERS", os.Getenv("OTEL_EXPORTER_OTLP_HEADERS")))
			}
			traceExp, err = tracing.NewExporter(tracing.ExporterConfig{
				Endpoint:    ep,
				ServiceName: svcName,
				InstanceID:  cli.EnvOr("OTEL_SERVICE_INSTANCE_ID", instanceID),
				Roles:       strings.Join(roleStrings, ","),
				Headers:     headers,
			})
			if err != nil {
				return nil, fmt.Errorf("otlp trace exporter: %w", err)
			}
			logger.Info("otlp trace exporter configured", "service", svcName)
		}
	}
	traceLogs := cfg.Runtime.Debug.Trace != nil && *cfg.Runtime.Debug.Trace
	switch {
	case spiTraceExp != nil && traceLogs:
		opts.Observability.Tracer = tracing.NewWithSpanExporter(logger, spiTraceExp)
	case spiTraceExp != nil:
		opts.Observability.Tracer = tracing.NewWithSpanExporter(nil, spiTraceExp)
	case traceLogs && traceExp != nil:
		opts.Observability.Tracer = tracing.NewWithExporter(logger, traceExp)
	case traceExp != nil:
		opts.Observability.Tracer = tracing.NewWithExporter(nil, traceExp)
	case traceLogs:
		opts.Observability.Tracer = tracing.New(logger)
	}
	_ = maps.Clone(roles)
	return &runtimeSetup{
		a2aRegs: a2aRegs, extRegs: extRegs, extClients: extClients,
		opts: opts, targets: targets, targetsFound: targetsFound, lines: lines, prices: prices, limits: limits,
		clientAccess: clientAccess, dynVerifier: dynVerifier, dynNodeAuth: dynNodeAuth, tenantPolicies: tenantPolicies,
		jwtVerifier: jwtVerifier, jwtAudience: audience, outboxTokens: outboxTokens,
		traceExporter: traceExp, spiSpanExporter: spiTraceExp, metricsExporter: metricsExp, closers: closers,
		kernelKeys: kernelKeys, modelGW: gw, modelLimits: modelLimits, minBGSet: minBGSet, modelSpecs: mc.ModelLimits,
		providers: providers, injector: injector,
	}, nil
}
