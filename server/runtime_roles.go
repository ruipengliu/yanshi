package server

import (
	"cmp"
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/extensions/httpadapter"
	"github.com/ruipengliu/yanshi/internal/gateway"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/livebus"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
	spiratelimit "github.com/ruipengliu/yanshi/spi/ratelimit"
)

const (
	defaultHTTPShutdownTimeout = 5 * time.Second

	defaultProdAdmissionMaxReady         = 2000
	defaultProdAdmissionMaxActivePerUser = 32
	defaultProdAdmissionMaxWait          = 30 * time.Second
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
	gateway net.Listener
	metrics net.Listener
}

func (l *roleListeners) close() {
	for _, ln := range []net.Listener{l.gateway, l.metrics} {
		if ln != nil {
			_ = ln.Close()
		}
	}
}

func (l *roleListeners) bind(cfg *Config, roles map[spi.Role]bool) error {
	var err error
	if roles[spi.RoleGateway] {
		l.gateway, err = net.Listen("tcp", cmp.Or(cfg.Runtime.Addr, ":http"))
		if err != nil {
			return fmt.Errorf("gateway listen: %w", err)
		}
	}
	if addr := strings.TrimSpace(cfg.Runtime.MetricsAddr); addr != "" && addr != "off" {
		l.metrics, err = net.Listen("tcp", addr)
		if err != nil {
			return fmt.Errorf("metrics listen: %w", err)
		}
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

func buildLiveBus(ctx context.Context, reg *Registry, cfg *Config, local livebus.LocalBus, log eventlog.Log, logger *slog.Logger) (live.Bus, func(context.Context) error, error) {
	providerName := strings.TrimSpace(cfg.Strategies.LiveBus.Provider)
	if providerName == "" {
		providerName = "memory"
	}
	var res livebus.BuildResult
	if factory, ok := reg.LiveBusFactory(providerName); ok {
		var err error
		res, err = factory(ctx, cfg.Strategies.LiveBus.Config.AsRawConfig(), livebus.BuildOptions{
			Local:      local,
			Log:        log,
			Production: spi.ProductionMode(cfg.IsProduction()),
			Logger:     logger,
		})
		if err != nil {
			return nil, nil, fmt.Errorf("open strategies.livebus %q: %w", providerName, err)
		}
	} else {
		res.Bus = local
	}
	if res.Bus == nil {
		res.Bus = local
	}
	return res.Bus, res.Close, nil
}

func buildMetricsServer(ctx context.Context, ready http.Handler, metricsHandler http.Handler) *http.Server {
	mux := http.NewServeMux()
	if metricsHandler != nil {
		mux.Handle("/metrics", metricsHandler)
	}
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.Handle("GET /readyz", ready)
	return &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
}

func buildGatewayServer(ctx context.Context, reg *Registry, cfg *Config, kernel *wiring.Kernel, ready http.Handler, clk clock.Clock, logger *slog.Logger, extraRoutes ...map[string]http.Handler) (*http.Server, *gateway.Runtime, any, error) {
	extensions, err := reg.HTTPExtensions(cfg)
	if err != nil {
		return nil, nil, nil, err
	}
	for _, routes := range extraRoutes {
		if len(routes) == 0 {
			continue
		}
		if extensions == nil {
			extensions = make(map[string]http.Handler, len(routes))
		}
		for pattern, h := range routes {
			if h != nil {
				extensions[pattern] = h
			}
		}
	}
	rt := gateway.New(kernel, gateway.Options{
		ReadyHandler:     ready,
		Extensions:       extensions,
		DisableSchedules: !cfg.SchedulesEnabled(),
	})
	var rlComp any
	rlProvider := strings.TrimSpace(cfg.Strategies.RateLimit.Provider)
	if rlProvider != "" && reg != nil {
		factory, ok := reg.RateLimitFactory(rlProvider)
		if !ok {
			return nil, nil, nil, fmt.Errorf("unknown strategies.ratelimit provider %q", rlProvider)
		}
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
			return nil, nil, nil, fmt.Errorf("strategies.ratelimit %q: %w", rlProvider, err)
		}
		if lim != nil {
			rlComp = lim
			rt.SetRateLimiter(lim)
		}
	}
	srv := &http.Server{
		Addr:              cfg.Runtime.Addr,
		Handler:           rt.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	return srv, rt, rlComp, nil
}

func buildAdmission(ctx context.Context, reg *Registry, cfg *Config, roles map[spi.Role]bool, queue workqueue.Queue, clk clock.Clock, logger *slog.Logger) (service.AdmissionOptions, any, error) {
	var opts service.AdmissionOptions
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
				return service.AdmissionOptions{}, nil, fmt.Errorf("strategies.admission %q: %w", cfg.Strategies.Admission.Provider, err)
			}
			if ctrl != nil {
				opts.Admission = ctrl
			}
			return opts, ctrl, nil
		}
	}

	var ac queueAdmissionConfig
	if cfg.Strategies.Admission.Provider == "" || cfg.Strategies.Admission.Provider == "queue" {
		if err := cfg.Strategies.Admission.Config.AsRawConfig().Decode(&ac); err != nil {
			return service.AdmissionOptions{}, nil, err
		}
	}
	maxReady := 0
	if ac.MaxReady != nil {
		maxReady = *ac.MaxReady
	} else if cfg.IsProduction() && roles[spi.RoleGateway] {
		maxReady = defaultProdAdmissionMaxReady
	}
	maxActive := 0
	if ac.MaxActivePerUser != nil {
		maxActive = *ac.MaxActivePerUser
	} else if cfg.IsProduction() && roles[spi.RoleGateway] {
		maxActive = defaultProdAdmissionMaxActivePerUser
	}
	maxWait, err := ParseDuration(ac.MaxWait, 0)
	if err != nil {
		return service.AdmissionOptions{}, nil, err
	}
	resumeWait, err := ParseDuration(ac.ResumeWait, 0)
	if err != nil {
		return service.AdmissionOptions{}, nil, err
	}
	if cfg.IsProduction() && roles[spi.RoleGateway] && ac.MaxWait == "" && ac.ResumeWait == "" {
		maxWait = defaultProdAdmissionMaxWait
	}

	opts.MaxReadyPerClass = maxReady
	opts.MaxActivePerUser = maxActive
	if maxWait > 0 {
		st, ok := queue.(workqueue.Stats)
		if !ok {
			return service.AdmissionOptions{}, nil, fmt.Errorf("admission.max_wait: storage %s work queue does not report its backlog", cfg.Strategies.Storage.Provider)
		}
		opts.Admission = &workqueue.QueueAdmission{Stats: st, MaxWait: maxWait, ResumeWait: resumeWait, Clock: clk}
	}
	return opts, nil, nil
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

func retentionMapFromLines(lines []auth.BusinessLine) map[string]lifecycle.Retention {
	retention := make(map[string]lifecycle.Retention, len(lines))
	for _, bl := range lines {
		retention[bl.Name] = bl.Retention
	}
	return retention
}

func startMaintenance(ctx context.Context, wg *sync.WaitGroup, roles map[spi.Role]bool, retentionLookup func() map[string]lifecycle.Retention, kernel *wiring.Kernel, proc string) {
	if !roles[spi.RoleJanitor] {
		return
	}
	var initial map[string]lifecycle.Retention
	if retentionLookup != nil {
		initial = retentionLookup()
	}
	jan := kernel.Janitor(proc+"-janitor", initial)
	jan.RetentionLookup = retentionLookup
	wg.Go(func() { jan.Run(ctx) })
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
		Risk:         map[string]v1.Risk{"low": v1.Risk_RISK_LOW, "high": v1.Risk_RISK_HIGH}[e.Risk],
		ApprovalMode: map[string]wiring.ApprovalMode{"always": wiring.ApprovalModeAlways, "taint_gated": wiring.ApprovalModeTaintGated, "exempt": wiring.ApprovalModeExempt}[e.ApprovalMode],
		Spec:         new(v1.AdapterCapabilitySpec),
	}
	switch e.ExitKind {
	case "", "capability_adapter":
		if e.ExitKind == "capability_adapter" {
			r.ExitKind = policy.ExitCapabilityAdapter
		}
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
		if remote == nil {
			return r, wiring.ErrInvalidAdapterRegistration
		}
		r.Preparer = remote.Prepare
	}
	return r, nil
}

func configureAdapterCatalog(ctx context.Context, cfg *Config, roles map[spi.Role]bool, cs *catalogSources, opts *wiring.Options) ([]wiring.AdapterRegistration, map[string]*httpadapter.Client, error) {
	var externalClients map[string]*httpadapter.Client
	if len(cfg.Strategies.Adapters.Endpoints) > 0 && (roles[spi.RoleGateway] || roles[spi.RoleWorker]) {
		externalClients = make(map[string]*httpadapter.Client, len(cfg.Strategies.Adapters.Endpoints))
		for id, rawURL := range cfg.Strategies.Adapters.Endpoints {
			cl, err := httpadapter.New(id, rawURL, adapterEndpointToken(id), nil)
			if err != nil {
				return nil, nil, fmt.Errorf("adapter endpoint %q: %w", id, err)
			}
			externalClients[id] = cl
		}
	}
	var extRegs []wiring.AdapterRegistration
	if cs != nil && cs.adapterCatalog != nil && (roles[spi.RoleGateway] || roles[spi.RoleWorker]) {
		catalog, entries, err := cs.loadAdapterCatalog(ctx, externalClients)
		if err != nil {
			return nil, nil, err
		}
		if catalog != nil {
			opts.AdapterCatalog = catalog
			for _, r := range entries {
				if externalClients[r.AdapterID] != nil {
					extRegs = append(extRegs, r)
				}
			}
		}
	}
	keys := opts.Security.KernelKeys
	var approvalDomains map[string]bool
	if roles[spi.RoleGateway] && (cfg.IsProduction() || len(approvalSignerDomains(keys)) > 0) {
		approvalDomains = approvalSignerDomains(keys)
	}
	hasExecKeys := keys != nil && keys.HasExecutionKeys()
	for _, r := range extRegs {
		line := r.BusinessLine
		if cfg.IsProduction() && strings.TrimSpace(line) == "" {
			return nil, nil, fmt.Errorf("production requires an explicit business_line for adapter %q in adapter_catalog", r.AdapterID)
		}
		if line == "" {
			continue
		}
		if approvalDomains != nil && !approvalDomains[line] {
			return nil, nil, fmt.Errorf("missing approval signing key for adapter %q business line %q", r.AdapterID, line)
		}
		if workerHandlesLine(cfg, roles, line) && (cfg.IsProduction() || hasExecKeys) && (keys == nil || !keys.CanSignExecutionProof(line)) {
			return nil, nil, fmt.Errorf("missing execution signing key for adapter %q business line %q", r.AdapterID, line)
		}
	}
	return extRegs, externalClients, nil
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
