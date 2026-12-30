package server

import (
	"cmp"
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/extensions/a2a"
	"github.com/ruipengliu/yanshi/internal/extensions/console"
	"github.com/ruipengliu/yanshi/internal/extensions/httpadapter"
	adaptermcp "github.com/ruipengliu/yanshi/internal/extensions/mcp"
	"github.com/ruipengliu/yanshi/internal/extensions/mcp/mcpcap"
	"github.com/ruipengliu/yanshi/internal/gateway"
	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/notify"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/livebus"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
	spiratelimit "github.com/ruipengliu/yanshi/spi/ratelimit"
	spistorage "github.com/ruipengliu/yanshi/spi/storage"
)

const (
	defaultHTTPShutdownTimeout = 5 * time.Second
	defaultAdapterAddr         = "127.0.0.1:8081"

	defaultProdAdmissionClusterMaxReady         = 2000
	defaultProdAdmissionClusterMaxActivePerUser = 32
	defaultProdAdmissionMaxWait                 = 30 * time.Second
	defaultProdGatewayMaxUserStreams            = 32
)

func httpShutdownTimeout(drain time.Duration) time.Duration {
	return max(defaultHTTPShutdownTimeout, drain)
}

func shutdownHTTP(srv *http.Server, timeout time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), max(defaultHTTPShutdownTimeout, timeout))
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		_ = srv.Close()
	}
}

type roleListeners struct {
	gateway, adapter, peer net.Listener
	peerEndpoint           string
}

func (l *roleListeners) close() {
	for _, ln := range []net.Listener{l.gateway, l.adapter, l.peer} {
		if ln != nil {
			_ = ln.Close()
		}
	}
}

func (l *roleListeners) bind(cfg *Config, roles map[spi.Role]bool, adapterAddr, adapterToken string) error {
	var err error
	if roles[spi.RoleGateway] {
		l.gateway, err = net.Listen("tcp", cmp.Or(cfg.Runtime.Addr, ":http"))
		if err != nil {
			return fmt.Errorf("gateway listen: %w", err)
		}
	}
	if cfg.Strategies.Adapters.A2AConfig != "" {
		adapterAddr = cmp.Or(adapterAddr, defaultAdapterAddr)
	}
	if adapterAddr != "" {
		l.adapter, err = bindAdapter(adapterAddr, adapterToken)
		if err != nil {
			return err
		}
	}
	addr := cfg.Runtime.PeerAddr
	if addr == "" && cfg.Strategies.LiveBus.Provider == "peer-http" {
		addr = "127.0.0.1:0"
	}
	if addr == "" || addr == "off" {
		return nil
	}
	l.peer, err = net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("peer listen: %w", err)
	}
	l.peerEndpoint = cfg.Runtime.PeerAdvertise
	if l.peerEndpoint == "" {
		host, _, _ := net.SplitHostPort(l.peer.Addr().String())
		if ip := net.ParseIP(host); ip == nil || ip.IsUnspecified() {
			return fmt.Errorf("runtime.peer_addr %s listens on all interfaces; set runtime.peer_advertise", addr)
		}
		l.peerEndpoint = "http://" + l.peer.Addr().String()
	}
	return nil
}

type roleServer struct {
	name     string
	listener net.Listener
	server   *http.Server
}

func serveRolesWithTimeout(ctx context.Context, stop context.CancelFunc, timeout time.Duration, servers ...roleServer) error {
	var wg sync.WaitGroup
	errs := make([]error, len(servers))
	for i, role := range servers {
		wg.Go(func() {
			err := role.server.Serve(role.listener)
			stop()
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				errs[i] = fmt.Errorf("%s serve: %w", role.name, err)
			}
		})
	}
	<-ctx.Done()
	for _, role := range servers {
		wg.Go(func() { shutdownHTTP(role.server, timeout) })
	}
	wg.Wait()
	return errors.Join(errs...)
}

func buildLiveBusServer(ctx context.Context, reg *Registry, cfg *Config, advertise string, local livebus.LocalBus, log eventlog.Log, ready http.Handler, metricsHandler http.Handler, hasPeerListener bool, logger *slog.Logger) (live.Bus, *http.Server, func(context.Context) error, error) {
	token := os.Getenv("YANSHI_PEER_TOKEN")
	providerName := cfg.Strategies.LiveBus.Provider
	if providerName == "" {
		providerName = "memory"
	}
	var res livebus.BuildResult
	if factory, ok := reg.LiveBusFactory(providerName); ok {
		var err error
		res, err = factory(ctx, cfg.Strategies.LiveBus.Config.AsRawConfig(), livebus.BuildOptions{
			Local:        local,
			Log:          log,
			SelfEndpoint: advertise,
			PeerToken:    token,
			Logger:       logger,
		})
		if err != nil {
			return nil, nil, nil, fmt.Errorf("open strategies.livebus %q: %w", providerName, err)
		}
	} else {
		res.Bus = local
	}
	if res.Bus == nil {
		res.Bus = local
	}
	if !hasPeerListener {
		return res.Bus, nil, res.Close, nil
	}
	mux := http.NewServeMux()
	if res.PeerPath != "" && res.PeerHandler != nil {
		mux.Handle(res.PeerPath, res.PeerHandler)
	}
	if metricsHandler == nil {
		metricsHandler = metrics.Handler()
	}
	mux.Handle("/metrics", metricsHandler)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.Handle("GET /readyz", ready)
	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	return res.Bus, srv, res.Close, nil
}

func buildGatewayServer(ctx context.Context, reg *Registry, cfg *Config, kernel *wiring.Kernel, ready http.Handler, clk clock.Clock, logger *slog.Logger) (*http.Server, *gateway.Runtime, error) {
	var consoleHandler http.Handler
	var extensions map[string]http.Handler
	if cfg.Runtime.Debug.Console != nil && *cfg.Runtime.Debug.Console {
		consoleHandler = console.Handler()
		extensions = map[string]http.Handler{
			"/call":          consoleHandler,
			"/sdk/yanshi.js": consoleHandler,
		}
	}
	playbackGrace, err := ParseDuration(cfg.Runtime.CallPlaybackGrace, 0)
	if err != nil {
		return nil, nil, err
	}
	rt := gateway.New(kernel, gateway.Options{
		ReadyHandler:  ready,
		Console:       consoleHandler,
		Extensions:    extensions,
		PlaybackGrace: playbackGrace,
	})
	if reg != nil {
		if factory, ok := reg.RateLimitFactory(cfg.Strategies.RateLimit.Provider); ok {
			var nowFn func() time.Time
			if clk != nil {
				nowFn = clk.Now
			}
			lim, err := factory(ctx, cfg.Strategies.RateLimit.Config.AsRawConfig(), spiratelimit.BuildOptions{
				Production: spi.ProductionMode(cfg.IsProduction()),
				Now:        nowFn,
				Logger:     logger,
			})
			if err != nil {
				return nil, nil, fmt.Errorf("strategies.ratelimit %q: %w", cfg.Strategies.RateLimit.Provider, err)
			}
			if lim != nil {
				rt.SetRateLimiter(adaptSPIRateLimiter(lim))
			}
		} else {
			applyBuiltinRateLimit(cfg, rt)
		}
	} else {
		applyBuiltinRateLimit(cfg, rt)
	}
	srv := &http.Server{
		Addr:              cfg.Runtime.Addr,
		Handler:           rt.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	return srv, rt, nil
}

func applyBuiltinRateLimit(cfg *Config, rt *gateway.Runtime) {
	var rl memoryRateLimitConfig
	if cfg.Strategies.RateLimit.Provider == "" || cfg.Strategies.RateLimit.Provider == "memory" {
		_ = cfg.Strategies.RateLimit.Config.AsRawConfig().Decode(&rl)
	}
	maxStreams := 0
	if rl.MaxUserStreams != nil {
		maxStreams = *rl.MaxUserStreams
	} else if cfg.IsProduction() {
		maxStreams = defaultProdGatewayMaxUserStreams
	}
	if rl.UserRPS > 0 || rl.LineRPS > 0 || maxStreams > 0 {
		rt.SetRateLimiter(httpapi.NewRateLimiter(httpapi.RateLimitConfig{
			UserRPS:        rl.UserRPS,
			UserBurst:      rl.UserBurst,
			LineRPS:        rl.LineRPS,
			LineBurst:      rl.LineBurst,
			MaxUserStreams: maxStreams,
		}))
	}
}

func configureAdmission(ctx context.Context, reg *Registry, cfg *Config, roles map[spi.Role]bool, kernel *wiring.Kernel, clk clock.Clock, logger *slog.Logger) error {
	svc, b := kernel.Service, kernel.Stores
	svc.RecentDevice = (&notify.RecentDevices{Registry: b.Push, TTL: 30 * time.Second, Clock: clk}).Label

	if reg != nil {
		if factory, ok := reg.AdmissionFactory(cfg.Strategies.Admission.Provider); ok {
			var nowFn func() time.Time
			if clk != nil {
				nowFn = clk.Now
			}
			ctrl, err := factory(ctx, cfg.Strategies.Admission.Config.AsRawConfig(), spipolicy.BuildOptions{
				Production: spi.ProductionMode(cfg.IsProduction()),
				Now:        nowFn,
				Logger:     logger,
			})
			if err != nil {
				return fmt.Errorf("strategies.admission %q: %w", cfg.Strategies.Admission.Provider, err)
			}
			if ctrl != nil {
				svc.Admission = adaptSPIAdmission(ctrl)
			}
			return nil
		}
	}

	var ac queueAdmissionConfig
	if cfg.Strategies.Admission.Provider == "" || cfg.Strategies.Admission.Provider == "queue" {
		if err := cfg.Strategies.Admission.Config.AsRawConfig().Decode(&ac); err != nil {
			return err
		}
	}
	maxReady, clusterMaxReady := 0, 0
	if ac.MaxReady != nil {
		maxReady = *ac.MaxReady
	}
	if ac.ClusterMaxReady != nil {
		clusterMaxReady = *ac.ClusterMaxReady
	} else if cfg.IsProduction() && roles[spi.RoleGateway] && ac.MaxReady == nil {
		clusterMaxReady = defaultProdAdmissionClusterMaxReady
	}
	maxActive, clusterMaxActive := 0, 0
	if ac.MaxActivePerUser != nil {
		maxActive = *ac.MaxActivePerUser
	}
	if ac.ClusterMaxActivePerUser != nil {
		clusterMaxActive = *ac.ClusterMaxActivePerUser
	} else if cfg.IsProduction() && roles[spi.RoleGateway] && ac.MaxActivePerUser == nil {
		clusterMaxActive = defaultProdAdmissionClusterMaxActivePerUser
	}
	maxWait, err := ParseDuration(ac.MaxWait, 0)
	if err != nil {
		return err
	}
	resumeWait, err := ParseDuration(ac.ResumeWait, 0)
	if err != nil {
		return err
	}
	if cfg.IsProduction() && roles[spi.RoleGateway] && ac.MaxWait == "" && ac.ResumeWait == "" {
		maxWait = defaultProdAdmissionMaxWait
	}

	svc.MaxReadyPerClass = scaleClusterLimit(maxReady, clusterMaxReady, kernel.Stores.ShardCount())
	svc.MaxActivePerUser = scaleClusterLimit(maxActive, clusterMaxActive, kernel.Stores.ShardCount())
	if maxWait > 0 {
		st, ok := b.Queue.(workqueue.Stats)
		if !ok {
			return fmt.Errorf("admission.max_wait: storage %s work queue does not report its backlog", cfg.Strategies.Storage.Provider)
		}
		svc.Admission = &service.QueueAdmission{Stats: st, MaxWait: maxWait, ResumeWait: resumeWait, Clock: clk}
	}
	return nil
}

func scaleClusterLimit(perShard, cluster, shards int) int {
	if perShard > 0 {
		return perShard
	}
	if cluster <= 0 {
		return 0
	}
	n := max(1, shards)
	return (cluster + n - 1) / n
}

func resolvedWorkers(cfg *Config, roles map[spi.Role]bool) (workers, interactive int) {
	if !roles[spi.RoleWorker] {
		return 0, 0
	}
	workers = 4
	if cfg.Runtime.Workers.Count != nil {
		workers = *cfg.Runtime.Workers.Count
	}
	pool := cfg.Runtime.Workers.Pool
	if pool == "" {
		pool = "mixed"
	}
	switch pool {
	case "interactive":
		return workers, workers
	case "any":
		return workers, 0
	default:
		if cfg.Runtime.Workers.Interactive != nil && *cfg.Runtime.Workers.Interactive >= 0 {
			return workers, *cfg.Runtime.Workers.Interactive
		}
		return workers, workers / 4
	}
}

func startWorkers(ctx context.Context, wg *sync.WaitGroup, cfg *Config, roles map[spi.Role]bool, kernel *wiring.Kernel, proc string) {
	if !roles[spi.RoleWorker] {
		return
	}
	workers, interactive := resolvedWorkers(cfg, roles)
	idle, interactiveIdle := &workqueue.IdleGate{}, &workqueue.IdleGate{}
	if s, ok := kernel.Stores.Queue.(workqueue.Signaler); ok {
		ready := workqueue.Fanout(ctx, s.Ready(), 2)
		idle.Ready, interactiveIdle.Ready = ready[0], ready[1]
	}
	for i := range workers {
		pool, gate := workqueue.Pool{BusinessLines: cfg.Runtime.Workers.BusinessLines}, idle
		if i < interactive {
			pool.MinPriority, gate = workqueue.Interactive, interactiveIdle
		}
		wcfg := kernel.WorkerConfig(fmt.Sprintf("%s-worker-%d", proc, i), pool, gate)
		wcfg.ExecutionBackoff = 100 * time.Millisecond
		w := runtime.New(wcfg)
		wg.Go(func() { w.Run(ctx) })
	}
	if kernel.Stores.Effects != nil {
		wg.Go(func() { kernel.RunReconciler(ctx, time.Second, 16) })
	}
}

func startMaintenance(ctx context.Context, wg *sync.WaitGroup, cfg *Config, roles map[spi.Role]bool, setup *runtimeSetup, kernel *wiring.Kernel, proc string, provider sandbox.Provider, sbxDesc []any) {
	controllers := 2
	if cfg.Runtime.Workers.SandboxControllers != nil {
		controllers = *cfg.Runtime.Workers.SandboxControllers
	}
	if provider != nil && roles[spi.RoleSandbox] {
		sbxIdle := &workqueue.IdleGate{}
		if s, ok := kernel.Stores.SandboxQueue.(workqueue.Signaler); ok {
			sbxIdle.Ready = s.Ready()
		}
		for i := range controllers {
			c := kernel.ControllerConfig(fmt.Sprintf("%s-sandbox-%d", proc, i), provider, sbxIdle)
			wg.Go(func() { c.Run(ctx) })
		}
	}
	if provider != nil && setup.opts.Observability.Logger != nil {
		setup.opts.Observability.Logger.Info("sandbox enabled", sbxDesc...)
	}
	if roles[spi.RoleJanitor] {
		retention := map[string]lifecycle.Retention{}
		for _, bl := range setup.lines {
			retention[bl.Name] = bl.Retention
		}
		usageRet, _ := ParseDuration(cfg.Runtime.UsageRetention, 400*24*time.Hour)
		jan := kernel.Janitor(proc+"-janitor", provider, retention, usageRet)
		wg.Go(func() { jan.Run(ctx) })
	}
}

func adapterListenAddr(roles map[spi.Role]bool, addr, token string) (string, error) {
	if !roles[spi.RoleAdapter] {
		if addr != "" {
			return "", errors.New("strategies.adapters.adapter_addr requires adapter role")
		}
		return "", nil
	}
	if addr == "" && !roles[spi.RoleWorker] {
		addr = defaultAdapterAddr
	}
	if addr != "" && !isLoopbackAddr(addr) && token == "" {
		return "", errors.New("non-loopback adapter_addr requires YANSHI_ADAPTER_TOKEN")
	}
	return addr, nil
}

func bindAdapter(addr, token string) (net.Listener, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("adapter listen: %w", err)
	}
	if token == "" && !isLoopbackAddr(ln.Addr().String()) {
		_ = ln.Close()
		return nil, errors.New("non-loopback adapter_addr requires YANSHI_ADAPTER_TOKEN")
	}
	return ln, nil
}

func serveAdapterMux(connector *mcpcap.Connector, token string) http.Handler {
	return adaptermcp.Handler{Source: connector, Token: token}
}

func configureMCPAccess(ctx context.Context, roles map[spi.Role]bool, cs *catalogSources, adapterURL, token string, client *http.Client, logger *slog.Logger) (capability.MCPSource, *mcpcap.Connector, error) {
	if roles[spi.RoleAdapter] {
		servers, err := cs.loadMCPServers(ctx)
		if err != nil {
			return nil, nil, err
		}
		for _, s := range servers {
			if logger != nil {
				logger.Info("MCP server registered", "name", s.Name, "business_line", s.BusinessLine)
			}
		}
		conn := &mcpcap.Connector{Servers: servers, Logger: logger}
		if roles[spi.RoleWorker] && len(servers) > 0 {
			return conn, conn, nil
		}
		return nil, conn, nil
	}
	if !roles[spi.RoleWorker] {
		return nil, nil, nil
	}
	if adapterURL != "" {
		remote, err := adaptermcp.NewRemoteSource(adapterURL, token, client)
		if err != nil {
			return nil, nil, fmt.Errorf("strategies.adapters.adapter_url: %w", err)
		}
		return remote, nil, nil
	}
	servers, err := cs.loadMCPServers(ctx)
	if err != nil {
		return nil, nil, err
	}
	if len(servers) > 0 {
		return nil, nil, errors.New("worker role without adapter role cannot connect directly to MCP servers; run adapter role or set strategies.adapters.adapter_url")
	}
	return nil, nil, nil
}

func validateMCPControlled(cfg *Config, roles map[spi.Role]bool, conn *mcpcap.Connector) error {
	a := cfg.Strategies.Adapters
	if a.AdapterJWKSURL != "" {
		u, err := url.Parse(a.AdapterJWKSURL)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" ||
			strings.ContainsAny(a.AdapterJWKSURL, "#\\") {
			return errors.New("adapter_jwks_url requires an HTTPS URL without credentials, fragments or backslashes")
		}
	}
	if !cfg.IsProduction() || conn == nil || len(conn.Servers) == 0 {
		return nil
	}
	switch {
	case roles[spi.RoleGateway] || roles[spi.RoleWorker]:
		return errors.New("production forbids active MCP adapter with gateway or worker")
	case (a.AdapterJWKSFile == "") == (a.AdapterJWKSURL == ""):
		return errors.New("production requires exactly one of adapter_jwks_file or adapter_jwks_url for MCP")
	case !validEndpointURL(a.ExecutionCheckURL, true):
		return errors.New("production requires an HTTPS execution_check_url for MCP")
	case strings.TrimSpace(os.Getenv("YANSHI_EXECUTION_CHECK_TOKEN")) == "":
		return errors.New("production requires YANSHI_EXECUTION_CHECK_TOKEN for MCP")
	}
	return nil
}

func configureMCPControlled(ctx context.Context, cfg *Config, roles map[spi.Role]bool, conn *mcpcap.Connector, kernel *wiring.Kernel) error {
	if err := validateMCPControlled(cfg, roles, conn); err != nil {
		return err
	}
	a := cfg.Strategies.Adapters
	opts := kernel.Options()
	now := opts.Clock.Now
	if keys := opts.Security.KernelKeys; keys != nil && keys.HasExecutionKeys() && (!cfg.IsProduction() || len(conn.Servers) == 0) {
		controlled, err := mcpcap.NewLocalControlledConfig(keys.JWKS(), now, kernel.Service.CheckExecution)
		if err != nil {
			return err
		}
		conn.Controlled = controlled
		return nil
	}
	if a.AdapterJWKSFile == "" && a.AdapterJWKSURL == "" && a.ExecutionCheckURL == "" {
		return nil
	}
	if (a.AdapterJWKSFile == "") == (a.AdapterJWKSURL == "") || a.ExecutionCheckURL == "" {
		return errors.New("controlled MCP requires execution_check_url and exactly one of adapter_jwks_file or adapter_jwks_url")
	}
	checker, err := adapter.NewHTTPExecutionChecker(a.ExecutionCheckURL, os.Getenv("YANSHI_EXECUTION_CHECK_TOKEN"), nil)
	if err != nil {
		return err
	}
	controlled := &mcpcap.ControlledConfig{Checker: checker, Now: now, Deduper: adapter.NewMemDeduper(now, 0)}
	if a.AdapterJWKSFile != "" {
		v, err := adapter.LoadVerifierFromJWKSFile(a.AdapterJWKSFile, now)
		if err != nil {
			return err
		}
		controlled.Verifier, controlled.ExecutionVerifier = v, v
	} else {
		client := &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		v := adapter.NewJWKSVerifier(a.AdapterJWKSURL, client, now, 0)
		if err := v.Refresh(ctx); err != nil {
			return err
		}
		controlled.Verifier, controlled.ExecutionVerifier = v, v
	}
	conn.Controlled = controlled
	return nil
}

type localA2ACheck struct{ svc *service.Service }

func (c *localA2ACheck) CheckExecution(ctx context.Context, req *v2.ExecutionCheckRequest) (*v2.ExecutionCheckResponse, error) {
	if c.svc == nil {
		return nil, adapter.ErrExecutionDenied
	}
	return c.svc.CheckExecution(ctx, req, service.ExecutionCaller{Kind: service.CallerAdapter, Unrestricted: true})
}

func configureA2A(ctx context.Context, reg *Registry, cfg *Config, roles map[spi.Role]bool, token string, localCheck adapter.ExecutionChecker, logger *slog.Logger) (a2a.Handler, func(), error) {
	if strings.TrimSpace(token) == "" {
		return a2a.Handler{}, nil, errors.New("A2A requires YANSHI_ADAPTER_TOKEN")
	}
	clk := clock.Real{}
	controlled, err := buildA2AControlled(ctx, cfg, roles, localCheck, clk.Now)
	if err != nil {
		return a2a.Handler{}, nil, err
	}
	providerName := cfg.Strategies.Storage.Provider
	if providerName == "" {
		providerName = "postgres"
	}
	storageProvider, ok := reg.StorageProvider(providerName)
	if !ok {
		return a2a.Handler{}, nil, fmt.Errorf("A2A: storage provider %q is not registered", providerName)
	}
	file, err := os.Open(filepath.Clean(cfg.Strategies.Adapters.A2AConfig)) //nolint:gosec // G703: operator-configured A2A path
	if err != nil {
		return a2a.Handler{}, nil, errors.New("open A2A registrations")
	}
	defer func() { _ = file.Close() }()
	registrations, err := readA2ARegistrations(file)
	if err != nil {
		return a2a.Handler{}, nil, err
	}
	claimStore, err := storageProvider.OpenClaimStore(ctx, cfg.Strategies.Storage.Config.AsRawConfig(), spistorage.ClaimStoreOptions{
		Target: os.Getenv("YANSHI_A2A_DSN"),
		Logger: logger,
	})
	if err != nil {
		return a2a.Handler{}, nil, err
	}
	adp, err := a2a.New(registrations, a2a.AdaptClaimStore(claimStore), controlled, clk, nil)
	if err != nil {
		_ = claimStore.Close()
		return a2a.Handler{}, nil, err
	}
	cleanupCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		for {
			pruneCtx, stop := context.WithTimeout(cleanupCtx, 10*time.Second)
			err := adp.Prune(pruneCtx)
			stop()
			if err != nil && cleanupCtx.Err() == nil && logger != nil {
				logger.Warn("A2A claim cleanup failed")
			}
			select {
			case <-cleanupCtx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return a2a.Handler{Adapter: adp, Token: token}, func() {
		cancel()
		<-done
		_ = claimStore.Close()
	}, nil
}

func readA2ARegistrations(r io.Reader) ([]a2a.Registration, error) {
	const maxBytes = 1 << 20
	data, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	var entries []a2a.Registration
	if err != nil || len(data) > maxBytes || jsonv2.Unmarshal(data, &entries, jsonv2.RejectUnknownMembers(true),
		jsonv2.MatchCaseInsensitiveNames(true), json.MatchCaseSensitiveDelimiter(true)) != nil || entries == nil {
		return nil, errors.New("invalid A2A registrations")
	}
	return entries, nil
}

func buildA2AControlled(ctx context.Context, cfg *Config, roles map[spi.Role]bool, localCheck adapter.ExecutionChecker, now func() time.Time) (a2a.ControlledConfig, error) {
	var controlled a2a.ControlledConfig
	a := cfg.Strategies.Adapters
	path := a.AdapterJWKSFile
	if path == "" {
		path = os.Getenv("YANSHI_A2A_JWKS_FILE")
	}
	if (path == "") == (a.AdapterJWKSURL == "") {
		return controlled, errors.New("A2A requires exactly one JWKS file or URL")
	}
	if path != "" {
		verifier, err := adapter.LoadVerifierFromJWKSFile(path, now)
		if err != nil {
			return controlled, errors.New("invalid A2A public JWKS file")
		}
		controlled.Verifier, controlled.ExecutionVerifier = verifier, verifier
	} else {
		u, err := url.Parse(a.AdapterJWKSURL)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || strings.ContainsAny(a.AdapterJWKSURL, "#\\") {
			return controlled, errors.New("invalid A2A HTTPS adapter_jwks_url")
		}
		client := &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		verifier := adapter.NewJWKSVerifier(a.AdapterJWKSURL, client, now, 0)
		if err := verifier.Refresh(ctx); err != nil {
			return controlled, err
		}
		controlled.Verifier, controlled.ExecutionVerifier = verifier, verifier
	}
	if a.ExecutionCheckURL != "" {
		token := os.Getenv("YANSHI_EXECUTION_CHECK_TOKEN")
		if cfg.IsProduction() && (!validEndpointURL(a.ExecutionCheckURL, true) || strings.TrimSpace(token) == "") {
			return controlled, errors.New("production A2A requires HTTPS execution_check_url and YANSHI_EXECUTION_CHECK_TOKEN")
		}
		checker, err := adapter.NewHTTPExecutionChecker(a.ExecutionCheckURL, token, nil)
		if err != nil {
			return controlled, err
		}
		controlled.Checker = checker
	} else if !cfg.IsProduction() && roles[spi.RoleAdapter] && len(roles) > 1 && localCheck != nil {
		controlled.Checker = localCheck
	} else {
		return controlled, errors.New("A2A requires execution_check_url")
	}
	return controlled, nil
}

type catalogEntry struct {
	AdapterID              string         `json:"adapter_id"`
	ReceiverID             string         `json:"receiver_id"`
	BusinessLine           string         `json:"business_line"`
	TargetID               string         `json:"target_id"`
	TargetVersion          string         `json:"target_version"`
	Recipient              string         `json:"recipient"`
	Resource               string         `json:"resource"`
	Operation              string         `json:"operation"`
	Description            string         `json:"description"`
	ParamsSchemaJSON       jsontext.Value `json:"params_schema_json"`
	PolicyVersion          string         `json:"policy_version"`
	ReconcileTTL           string         `json:"reconcile_ttl"`
	ApprovalParams         []string       `json:"approval_params"`
	OptionalApprovalParams []string       `json:"optional_approval_params"`
	AllowedDestinations    []string       `json:"allowed_destinations"`
	ReadOnly               bool           `json:"read_only"`
	LocalDestination       *bool          `json:"local_destination"`
	ExitKind               string         `json:"exit_kind"`
	Risk                   string         `json:"risk"`
	ApprovalMode           string         `json:"approval_mode"`
	Spec                   jsontext.Value `json:"spec"`
}

func parseAdapterCatalogBytes(raw []byte, clients map[string]*httpadapter.Client) (*wiring.StaticAdapterCatalog, []wiring.AdapterRegistration, error) {
	var entries []catalogEntry
	if jsonv2.Unmarshal(raw, &entries, jsonv2.RejectUnknownMembers(true)) != nil || len(entries) == 0 {
		return nil, nil, errors.New("invalid sources.adapter_catalog")
	}
	regs := make([]wiring.AdapterRegistration, len(entries))
	for i, entry := range entries {
		r, err := entry.registration(clients[entry.AdapterID])
		if err != nil {
			return nil, nil, fmt.Errorf("invalid adapter_catalog entry %d: %w", i, err)
		}
		regs[i] = r
	}
	catalog, err := wiring.NewStaticAdapterCatalog(regs...)
	if err != nil {
		return nil, nil, fmt.Errorf("adapter_catalog: %w", err)
	}
	return catalog, regs, nil
}

func (e catalogEntry) registration(remote *httpadapter.Client) (wiring.AdapterRegistration, error) {
	r := wiring.AdapterRegistration{
		AdapterID: e.AdapterID, ReceiverID: e.ReceiverID, BusinessLine: e.BusinessLine, TargetID: e.TargetID, TargetVersion: e.TargetVersion,
		Recipient: e.Recipient, Resource: e.Resource, Operation: e.Operation, Description: e.Description,
		PolicyVersion: e.PolicyVersion, ApprovalParams: e.ApprovalParams, OptionalApprovalParams: e.OptionalApprovalParams,
		AllowedDestinations: e.AllowedDestinations, ReadOnly: e.ReadOnly, LocalDestination: e.LocalDestination,
		Risk:         map[string]v2.Risk{"low": v2.Risk_RISK_LOW, "high": v2.Risk_RISK_HIGH}[e.Risk],
		ApprovalMode: map[string]wiring.ApprovalMode{"always": wiring.ApprovalModeAlways, "taint_gated": wiring.ApprovalModeTaintGated, "exempt": wiring.ApprovalModeExempt}[e.ApprovalMode],
		Spec:         new(v2.AdapterCapabilitySpec),
	}
	switch e.ExitKind {
	case "":
	case "capability_adapter":
		r.ExitKind = policy.ExitCapabilityAdapter
	case "third_party_a2a":
		r.ExitKind = policy.ExitThirdPartyA2A
	default:
		return r, wiring.ErrInvalidAdapterRegistration
	}
	if e.ReconcileTTL != "" {
		ttl, err := time.ParseDuration(e.ReconcileTTL)
		if err != nil {
			return r, wiring.ErrInvalidAdapterRegistration
		}
		r.ReconcileTTL = ttl
	}
	if len(e.ParamsSchemaJSON) > 0 {
		schema := e.ParamsSchemaJSON
		if schema.Kind() == '"' {
			var str string
			if jsonv2.Unmarshal(schema, &str) != nil {
				return r, wiring.ErrInvalidAdapterRegistration
			}
			schema = jsontext.Value(str)
		}
		if !schema.IsValid() || schema.Kind() != '{' {
			return r, wiring.ErrInvalidAdapterRegistration
		}
		r.ParamsSchemaJSON = schema
	}
	var fields map[string]jsontext.Value
	if jsonv2.Unmarshal(e.Spec, &fields) != nil {
		return r, wiring.ErrInvalidAdapterRegistration
	}
	for name := range fields {
		switch name {
		case "capability_id", "capability_version", "canonicalizer_version", "idempotency_mode", "idempotency_window_seconds",
			"reconcile_mode", "cancel_mode", "requires_prepare", "allowed_data_labels":
		default:
			return r, wiring.ErrInvalidAdapterRegistration
		}
	}
	if protojson.Unmarshal(e.Spec, r.Spec) != nil {
		return r, wiring.ErrInvalidAdapterRegistration
	}
	if r.Spec.RequiresPrepare {
		if remote == nil || r.AdapterID == a2a.AdapterID {
			return r, wiring.ErrInvalidAdapterRegistration
		}
		r.Preparer = remote.Prepare
	}
	return r, nil
}

func configureAdapterCatalog(ctx context.Context, cfg *Config, roles map[spi.Role]bool, cs *catalogSources, opts *wiring.Options) ([]wiring.AdapterRegistration, []wiring.AdapterRegistration, map[string]*httpadapter.Client, error) {
	var externalClients map[string]*httpadapter.Client
	if len(cfg.Strategies.Adapters.Endpoints) > 0 && (roles[spi.RoleGateway] || roles[spi.RoleWorker]) {
		externalClients = make(map[string]*httpadapter.Client, len(cfg.Strategies.Adapters.Endpoints))
		for id, rawURL := range cfg.Strategies.Adapters.Endpoints {
			if id == a2a.AdapterID {
				return nil, nil, nil, errors.New("use strategies.adapters.a2a_adapter_url instead of endpoints for a2a")
			}
			cl, err := httpadapter.New(id, rawURL, adapterEndpointToken(id), nil)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("adapter endpoint %q: %w", id, err)
			}
			externalClients[id] = cl
		}
	}
	var a2aRegs, extRegs []wiring.AdapterRegistration
	if cs != nil && cs.adapterCatalog != nil && (roles[spi.RoleGateway] || roles[spi.RoleWorker]) {
		catalog, entries, err := cs.loadAdapterCatalog(ctx, externalClients)
		if err != nil {
			return nil, nil, nil, err
		}
		if catalog != nil {
			opts.AdapterCatalog = catalog
			for _, r := range entries {
				if r.AdapterID == a2a.AdapterID {
					a2aRegs = append(a2aRegs, r)
				} else if externalClients[r.AdapterID] != nil {
					extRegs = append(extRegs, r)
				}
			}
		}
	}
	a := cfg.Strategies.Adapters
	if len(a2aRegs) == 0 && (a.A2AAdapterURL != "" || roles[spi.RoleWorker] && a.A2AConfig != "") {
		return nil, nil, nil, errors.New("A2A worker requires an a2a registration in sources.adapter_catalog")
	}
	keys := opts.Security.KernelKeys
	var approvalDomains map[string]bool
	if roles[spi.RoleGateway] && (cfg.IsProduction() || len(approvalSignerDomains(keys)) > 0) {
		approvalDomains = approvalSignerDomains(keys)
	}
	hasExecKeys := keys != nil && keys.HasExecutionKeys()
	checkRegs := slices.Concat(a2aRegs, extRegs)
	for _, r := range checkRegs {
		line := r.BusinessLine
		if cfg.IsProduction() && strings.TrimSpace(line) == "" {
			return nil, nil, nil, fmt.Errorf("production requires an explicit business_line for adapter %q in adapter_catalog", r.AdapterID)
		}
		if line == "" {
			continue
		}
		if approvalDomains != nil && !approvalDomains[line] {
			return nil, nil, nil, fmt.Errorf("missing approval signing key for adapter %q business line %q", r.AdapterID, line)
		}
		if workerHandlesLine(cfg, roles, line) && (cfg.IsProduction() || hasExecKeys) && (keys == nil || !keys.CanSignExecutionProof(line)) {
			return nil, nil, nil, fmt.Errorf("missing execution signing key for adapter %q business line %q", r.AdapterID, line)
		}
	}
	if len(a2aRegs) > 0 && roles[spi.RoleWorker] && a.A2AAdapterURL == "" && (cfg.IsProduction() || !roles[spi.RoleAdapter] || a.A2AConfig == "") {
		return nil, nil, nil, errors.New("A2A worker requires strategies.adapters.a2a_adapter_url")
	}
	return a2aRegs, extRegs, externalClients, nil
}

func verifyA2ACatalog(descriptors []a2a.Descriptor, regs []wiring.AdapterRegistration) error {
	for _, r := range regs {
		if r.AdapterID != a2a.AdapterID {
			continue
		}
		matched := false
		for _, d := range descriptors {
			a, b := r.Spec, d.Spec
			if a == nil || b == nil || a.CapabilityId != b.CapabilityId || a.CapabilityVersion != b.CapabilityVersion {
				continue
			}
			if matched || r.AdapterID != d.AdapterID || r.ReceiverID != d.ReceiverID || r.Recipient != d.Recipient || r.Resource != d.Resource ||
				a.CanonicalizerVersion != b.CanonicalizerVersion || a.IdempotencyMode != b.IdempotencyMode ||
				a.IdempotencyWindowSeconds != b.IdempotencyWindowSeconds || a.ReconcileMode != b.ReconcileMode ||
				a.CancelMode != b.CancelMode || a.RequiresPrepare != b.RequiresPrepare ||
				len(d.BusinessLines) > 0 && (r.BusinessLine == "" || !slices.Contains(d.BusinessLines, r.BusinessLine)) {
				return errors.New("A2A descriptor mismatch")
			}
			matched = true
		}
		if !matched {
			return errors.New("missing A2A descriptor")
		}
	}
	return nil
}

func (s *runtimeSetup) configureA2AWorker(ctx context.Context, cfg *Config, roles map[spi.Role]bool, token string, local *a2a.Adapter) error {
	if !roles[spi.RoleWorker] || len(s.a2aRegs) == 0 {
		return nil
	}
	var receiver a2a.Receiver
	if cfg.Strategies.Adapters.A2AAdapterURL != "" {
		if strings.TrimSpace(token) == "" {
			return errors.New("a2a_adapter_url requires YANSHI_ADAPTER_TOKEN")
		}
		remote, err := a2a.NewRemote(cfg.Strategies.Adapters.A2AAdapterURL, token, nil)
		if err != nil {
			return err
		}
		descs, err := remote.Descriptors(ctx)
		if err != nil {
			return fmt.Errorf("A2A descriptor discovery: %w", err)
		}
		if err := verifyA2ACatalog(descs, s.a2aRegs); err != nil {
			return err
		}
		receiver = remote
	} else {
		if cfg.IsProduction() || local == nil || !roles[spi.RoleAdapter] || cfg.Strategies.Adapters.A2AConfig == "" {
			return errors.New("missing A2A receiver")
		}
		descriptors, err := local.Descriptors(ctx)
		if err != nil {
			return err
		}
		if err := verifyA2ACatalog(descriptors, s.a2aRegs); err != nil {
			return err
		}
		receiver = local
	}
	if s.opts.EffectAdapterFactories == nil {
		s.opts.EffectAdapterFactories = make(map[string]wiring.EffectAdapterFactory)
	}
	s.opts.EffectAdapterFactories[a2a.AdapterID] = func(services wiring.AdapterServices) effect.AdapterClient {
		return a2a.EffectClient{Receiver: receiver, RecordEvidence: services.RecordEvidence}
	}
	return nil
}

func (s *runtimeSetup) configureExternalAdapters(ctx context.Context, roles map[spi.Role]bool) error {
	if !roles[spi.RoleWorker] || len(s.extClients) == 0 {
		return nil
	}
	byAdapter := make(map[string][]wiring.AdapterRegistration)
	for _, r := range s.extRegs {
		byAdapter[r.AdapterID] = append(byAdapter[r.AdapterID], r)
	}
	for id, cl := range s.extClients {
		regs := byAdapter[id]
		if len(regs) == 0 {
			continue
		}
		descs, err := cl.Descriptors(ctx)
		if err != nil {
			return fmt.Errorf("adapter %q descriptor discovery: %w", id, err)
		}
		if err := httpadapter.VerifyCatalog(descs, regs); err != nil {
			return fmt.Errorf("adapter %q: %w", id, err)
		}
		if s.opts.EffectAdapterFactories == nil {
			s.opts.EffectAdapterFactories = make(map[string]wiring.EffectAdapterFactory)
		}
		client := cl
		s.opts.EffectAdapterFactories[id] = func(wiring.AdapterServices) effect.AdapterClient {
			return client
		}
	}
	return nil
}
