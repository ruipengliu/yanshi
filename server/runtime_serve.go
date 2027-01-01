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

type namedCloser struct {
	name string
	fn   func(context.Context) error
}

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
	spiSpanExporter spiobs.SpanExporter
	metricsExporter spiobs.MetricsExporter
	closers         []namedCloser
	kernelKeys      *auth.KernelKeyring
	devTarget       *target.Target
}

// Serve parses minimal CLI entry flags (-config / -profile / -roles) and runs
// the Yanshi server. Omitting all flags activates the default "local" Profile.
func (a *App) Serve(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	configPath := cliflags.PrivateString(fs, "config", os.Getenv("YANSHI_CONFIG"), "YAML v1 声明式配置文件路径（留空则按默认 local 启动）")
	profile := fs.String("profile", "", "覆盖部署 Profile（默认 local）")
	rolesFlag := fs.String("roles", "", "覆盖本进程承担的角色，逗号分隔（gateway,worker,janitor 或 all）")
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
	return a.ServeConfig(ctx, cfg)
}

// ServeConfig validates and runs a resolved YAML v1 Config until ctx is cancelled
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

	setup, err := prepareRuntime(runCtx, a.reg, cfg, roles, cs, logger)
	if err != nil {
		return err
	}
	lifecycleMgr := &LifecycleManager{}
	for _, cl := range setup.closers {
		lifecycleMgr.RegisterCloser(cl.name, cl.fn)
	}
	if setup.opts.Security.ExternalPolicy != nil {
		lifecycleMgr.Register("policy", setup.opts.Security.ExternalPolicy)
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

	if err := setup.configureExternalAdapters(runCtx, roles); err != nil {
		return err
	}

	var listeners roleListeners
	defer listeners.close()
	if err := listeners.bind(cfg, roles); err != nil {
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
		logger.Info(`default dev target "assistant" active`,
			"business_line", devTarget.BusinessLine, "target", devTarget.ID, "decider_url", devTarget.Decider.URL)
	}

	opts := &setup.opts
	storageCtx, stopStorage := context.WithCancel(context.Background())
	b, closeStorage, err := openRuntimeStorage(storageCtx, a.reg, cfg, roles, opts.Clock, logger)
	if err != nil {
		stopStorage()
		return err
	}
	defer func() {
		stopStorage()
		closeStorage()
	}()

	var started atomic.Bool
	ready := &readiness{
		st:        b,
		roles:     roles,
		lifecycle: lifecycleMgr,
		serving:   func() bool { return started.Load() && runCtx.Err() == nil },
	}
	blobs, err := openArtifacts(runCtx, a.reg, cfg, logger)
	if err != nil {
		return err
	}
	lifecycleMgr.Register("blob", blobs)
	opts.Blobs = blobs
	proc := ids.Random()()[:8]

	var metricsHandler http.Handler
	if setup.metricsExporter != nil {
		metricsHandler = setup.metricsExporter.Handler()
	}

	var servers []roleServer
	local := live.NewMemBusWithDeletions(storageCtx, b.Deletions)
	liveBus, closeLiveBus, err := buildLiveBus(storageCtx, a.reg, cfg, local, b.Log, logger)
	if err != nil {
		return err
	}
	if closeLiveBus != nil {
		if _, hasCloser := liveBus.(spi.Closer); !hasCloser {
			lifecycleMgr.Register("livebus", liveBus)
		}
		lifecycleMgr.RegisterCloser("livebus", closeLiveBus)
	} else {
		lifecycleMgr.Register("livebus", liveBus)
	}
	opts.Observability.Live = liveBus
	if listeners.metrics != nil {
		servers = append(servers, roleServer{"metrics", listeners.metrics, buildMetricsServer(storageCtx, ready, metricsHandler)})
	}

	var admissionComp any
	opts.Admission, admissionComp, err = buildAdmission(runCtx, a.reg, cfg, roles, b.Queue, opts.Clock, logger)
	if err != nil {
		return err
	}
	lifecycleMgr.Register("admission", admissionComp)
	kernel, err := wiring.Build(b.Stores, *opts)
	if err != nil {
		return err
	}

	var wg sync.WaitGroup
	if listeners.gateway != nil {
		srv, gw, rlComp, err := buildGatewayServer(runCtx, a.reg, cfg, kernel, ready, opts.Clock, logger)
		if err != nil {
			return err
		}
		lifecycleMgr.Register("ratelimit", rlComp)
		servers = append(servers, roleServer{"gateway", listeners.gateway, srv})
		if setup.authz != nil {
			setup.authz.OnReload(gw.DisconnectBusinessLines)
		}
		wg.Go(func() {
			<-runCtx.Done()
			gw.Shutdown()
		})
	}
	if err := lifecycleMgr.StartAll(runCtx); err != nil {
		return err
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

	// Start fail-closed dynamic watchers for hot-reloadable sources.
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
			if err := validateTargetsAgainstKeys(cfg, roles, next, setup.kernelKeys); err != nil {
				return err
			}
			if err := setup.targets.Reload(next); err != nil {
				return err
			}
			logger.Info("targets config reloaded", "active_targets", len(setup.targets.List("")))
			return nil
		},
		// 2. businesslines atomic hot-reload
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
				nextClientAccess, err := auth.NewClientAccess(nextLines)
				if err != nil {
					return err
				}
				// 单次原子发布 verifier、nodeAuth、clientAccess 与 identityDomains。
				setup.authz.Publish(nextJWT, nextNodeAuth(nextJWT), nextClientAccess, nextLines)
				setup.jwtVerifier = nextJWT
				startJWKS(nextJWT)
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
	)
	err = serveRolesWithTimeout(runCtx, stop, httpShutdownTimeout(drainTimeout), servers...)
	wg.Wait()
	stopStorage()
	return err
}

func nextNodeAuth(v auth.Verifier) node.Authenticator {
	return node.TokenAuth{Verifier: v}
}

func prepareRuntime(ctx context.Context, reg *Registry, cfg *Config, roles map[spi.Role]bool, cs *catalogSources, logger *slog.Logger) (*runtimeSetup, error) {
	var closers []namedCloser
	var (
		spiTraceExp spiobs.SpanExporter
		metricsExp  spiobs.MetricsExporter
		prepared    bool
	)
	defer func() {
		if prepared {
			return
		}
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if metricsExp != nil {
			_ = metricsExp.Shutdown(shutdownCtx)
		}
		if spiTraceExp != nil {
			_ = spiTraceExp.Shutdown(shutdownCtx)
		}
		for i := len(closers) - 1; i >= 0; i-- {
			if closers[i].fn != nil {
				_ = closers[i].fn(shutdownCtx)
			}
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

	var (
		verifier           auth.Verifier
		nodeAuth           node.Authenticator
		jwtVerifier        *auth.JWT
		audience           string
		clientAccessPolicy auth.ClientAccessPolicy
		customDomainFn     func(string) (string, bool)
	)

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
			v, na, ca, df, aerr := adaptSPIAuth(res, prod)
			if aerr != nil {
				return nil, aerr
			}
			verifier, nodeAuth = v, na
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
			ca, cerr := auth.NewClientAccess(lines)
			if cerr != nil {
				return nil, cerr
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

	roleStrings := make([]string, 0, len(roles))
	for r := range roles {
		roleStrings = append(roleStrings, string(r))
	}
	slices.Sort(roleStrings)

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
	prepared = true
	return &runtimeSetup{
		extRegs: extRegs, extClients: extClients,
		opts: opts, targets: targets, targetsFound: targetsFound, lines: lines,
		authz:       authz,
		jwtVerifier: jwtVerifier, jwtAudience: audience,
		outboxTokens: outboxTokens, spiSpanExporter: spiTraceExp, metricsExporter: metricsExp,
		closers: closers, kernelKeys: kernelKeys,
	}, nil
}
