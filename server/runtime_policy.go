package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/notify"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi"
	spikms "github.com/ruipengliu/yanshi/spi/kms"
	spinotify "github.com/ruipengliu/yanshi/spi/notify"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
	spisandbox "github.com/ruipengliu/yanshi/spi/sandbox"
	spisecrets "github.com/ruipengliu/yanshi/spi/secrets"
)

const devSessionKeySecret = "yanshi-dev-session-key-secret-v1" //nolint:gosec // G101: dev-only placeholder secret, rejected outside auth=none

type authSpecConfig struct {
	Audience string `yaml:"audience"`
}

type queueAdmissionConfig struct {
	MaxActivePerUser        *int   `yaml:"max_active_per_user"`
	MaxReady                *int   `yaml:"max_ready"`
	ClusterMaxActivePerUser *int   `yaml:"cluster_max_active_per_user"`
	ClusterMaxReady         *int   `yaml:"cluster_max_ready"`
	MaxWait                 string `yaml:"max_wait"`
	ResumeWait              string `yaml:"resume_wait"`
}

type builtinModelConfig struct {
	LoopModelConcurrency int      `yaml:"loop_model_concurrency"`
	Timeout              string   `yaml:"timeout"`
	Deadline             string   `yaml:"deadline"`
	Retries              *int     `yaml:"retries"`
	Concurrency          int      `yaml:"concurrency"`
	MinBackground        *int     `yaml:"min_background"`
	RPS                  float64  `yaml:"rps"`
	BreakerThreshold     int      `yaml:"breaker_threshold"`
	BreakerCooldown      string   `yaml:"breaker_cooldown"`
	ASRModel             string   `yaml:"asr_model"`
	TTSModel             string   `yaml:"tts_model"`
	TTSVoice             string   `yaml:"tts_voice"`
	ModelLimits          []string `yaml:"model_limits"`
}

func buildLogger(ctx context.Context, reg *Registry, out io.Writer, spec StrategySpec) (*slog.Logger, error) {
	provider := strings.TrimSpace(spec.Provider)
	if provider == "" {
		provider = "slog-text"
	}
	if reg != nil {
		if factory, ok := reg.LoggingFactory(provider); ok {
			h, err := factory(ctx, spec.Config.AsRawConfig(), out)
			if err != nil {
				return nil, fmt.Errorf("observability.logging %q: %w", provider, err)
			}
			if h == nil {
				return slog.New(slog.DiscardHandler), nil
			}
			return slog.New(h), nil
		}
	}
	if spec.Provider == "" {
		return slog.New(slog.NewTextHandler(out, nil)), nil
	}
	return nil, fmt.Errorf("unknown observability.logging provider %q", spec.Provider)
}

func buildAuthenticator(cfg *Config, lines []auth.BusinessLine, clk clock.Clock) (auth.Verifier, node.Authenticator, *auth.JWT, string, error) {
	var authCfg authSpecConfig
	if err := cfg.Strategies.Auth.Config.AsRawConfig().Decode(&authCfg); err != nil {
		return nil, nil, nil, "", err
	}
	audience := strings.TrimSpace(authCfg.Audience)
	if audience == "" {
		audience = "yanshi"
	}
	insecureRemote := cfg.Runtime.Debug.InsecureRemote != nil && *cfg.Runtime.Debug.InsecureRemote
	switch cfg.Strategies.Auth.Provider {
	case "none":
		if !isLoopbackAddr(cfg.Runtime.Addr) && !insecureRemote {
			return nil, nil, nil, "", errors.New("auth=none requires a loopback runtime.addr; use auth=jwt for remote access")
		}
		return auth.Insecure{}, node.InsecureDevAuth{}, nil, audience, nil
	case "jwt":
		if len(lines) == 0 {
			return nil, nil, nil, "", errors.New("no business lines in sources.businesslines, run yanshi keygen for a dev key")
		}
		v, err := auth.NewJWT(audience, clk, lines...)
		if err != nil {
			return nil, nil, nil, "", errors.New("cannot load or validate sources.businesslines configuration")
		}
		return v, node.TokenAuth{Verifier: v}, v, audience, nil
	default:
		return nil, nil, nil, "", fmt.Errorf("unknown strategies.auth provider %q", cfg.Strategies.Auth.Provider)
	}
}

func buildModerator(ctx context.Context, reg *Registry, spec StrategySpec, prod spi.ProductionMode, clk clock.Clock, logger *slog.Logger) (moderation.Moderator, error) {
	provider := strings.TrimSpace(spec.Provider)
	if provider == "" {
		provider = "none"
	}
	factory, ok := reg.ModerationFactory(provider)
	if !ok {
		if spec.Provider == "" {
			return nil, nil
		}
		return nil, fmt.Errorf("unknown strategies.moderation provider %q", spec.Provider)
	}
	var nowFn func() time.Time
	if clk != nil {
		nowFn = clk.Now
	}
	m, err := factory(ctx, spec.Config.AsRawConfig(), spipolicy.BuildOptions{
		Production: prod,
		Now:        nowFn,
		Logger:     logger,
	})
	if err != nil {
		return nil, fmt.Errorf("strategies.moderation %q: %w", provider, err)
	}
	return adaptSPIModerator(m), nil
}

func buildDisclosureHooks(ctx context.Context, reg *Registry, spec StrategySpec, prod spi.ProductionMode, clk clock.Clock, logger *slog.Logger) ([]policy.RiskHook, error) {
	provider := strings.TrimSpace(spec.Provider)
	if provider == "" {
		return nil, nil
	}
	factory, ok := reg.DisclosureFactory(provider)
	if !ok {
		return nil, fmt.Errorf("unknown strategies.disclosure provider %q", spec.Provider)
	}
	var nowFn func() time.Time
	if clk != nil {
		nowFn = clk.Now
	}
	hooks, err := factory(ctx, spec.Config.AsRawConfig(), spipolicy.BuildOptions{
		Production: prod,
		Now:        nowFn,
		Logger:     logger,
	})
	if err != nil {
		return nil, fmt.Errorf("strategies.disclosure %q: %w", provider, err)
	}
	return adaptSPIDisclosureHooks(hooks), nil
}

func buildRelayPolicy(ctx context.Context, reg *Registry, spec StrategySpec, prod spi.ProductionMode, clk clock.Clock, logger *slog.Logger) (policy.RelayPolicy, error) {
	provider := strings.TrimSpace(spec.Provider)
	if provider == "" {
		return nil, nil
	}
	factory, ok := reg.RelayFactory(provider)
	if !ok {
		return nil, fmt.Errorf("unknown strategies.relay provider %q", spec.Provider)
	}
	var nowFn func() time.Time
	if clk != nil {
		nowFn = clk.Now
	}
	rp, err := factory(ctx, spec.Config.AsRawConfig(), spipolicy.BuildOptions{
		Production: prod,
		Now:        nowFn,
		Logger:     logger,
	})
	if err != nil {
		return nil, fmt.Errorf("strategies.relay %q: %w", provider, err)
	}
	return adaptSPIRelayPolicy(rp), nil
}

func buildNotifyPusher(ctx context.Context, reg *Registry, spec StrategySpec, prod spi.ProductionMode, clk clock.Clock, logger *slog.Logger) (notify.Pusher, error) {
	provider := strings.TrimSpace(spec.Provider)
	if provider == "" {
		return nil, nil
	}
	factory, ok := reg.NotifyPusherFactory(provider)
	if !ok {
		return nil, fmt.Errorf("unknown strategies.notify.pusher provider %q", spec.Provider)
	}
	var nowFn func() time.Time
	if clk != nil {
		nowFn = clk.Now
	}
	p, err := factory(ctx, spec.Config.AsRawConfig(), spinotify.BuildOptions{
		Production: prod,
		Now:        nowFn,
		Logger:     logger,
	})
	if err != nil {
		return nil, fmt.Errorf("strategies.notify.pusher %q: %w", provider, err)
	}
	return adaptSPINotifyPusher(p), nil
}

func buildNotifyWaker(ctx context.Context, reg *Registry, spec StrategySpec, prod spi.ProductionMode, clk clock.Clock, logger *slog.Logger) (node.Waker, error) {
	provider := strings.TrimSpace(spec.Provider)
	if provider == "" {
		return nil, nil
	}
	factory, ok := reg.NotifyWakerFactory(provider)
	if !ok {
		return nil, fmt.Errorf("unknown strategies.notify.waker provider %q", spec.Provider)
	}
	var nowFn func() time.Time
	if clk != nil {
		nowFn = clk.Now
	}
	w, err := factory(ctx, spec.Config.AsRawConfig(), spinotify.BuildOptions{
		Production: prod,
		Now:        nowFn,
		Logger:     logger,
	})
	if err != nil {
		return nil, fmt.Errorf("strategies.notify.waker %q: %w", provider, err)
	}
	return adaptSPINotifyWaker(w, logger), nil
}

func loadRoleKeysFromKMS(ctx context.Context, reg *Registry, spec StrategySpec, roles map[spi.Role]bool, prod spi.ProductionMode, clk clock.Clock) (*auth.KernelKeyring, error) {
	provider := strings.TrimSpace(spec.Provider)
	if provider == "" {
		return nil, nil
	}
	factory, ok := reg.KMSFactory(provider)
	if !ok {
		return nil, fmt.Errorf("unknown strategies.kms provider %q", spec.Provider)
	}
	var nowFn func() time.Time
	if clk != nil {
		nowFn = clk.Now
	}
	km, err := factory(ctx, spec.Config.AsRawConfig(), spikms.BuildOptions{
		Roles:      roles,
		Production: prod,
		Now:        nowFn,
	})
	if err != nil {
		return nil, fmt.Errorf("strategies.kms %q: %w", provider, err)
	}
	if km == nil {
		return nil, nil
	}
	return auth.NewKernelKeyringFromKMS(clk, 0, km)
}

func loadGatewaySecrets(ctx context.Context, reg *Registry, cfg *Config, roles map[spi.Role]bool, logger *slog.Logger) ([]byte, *outbox.TokenCodec, error) {
	if !roles[spi.RoleGateway] {
		return nil, nil, nil
	}
	provider := strings.TrimSpace(cfg.Strategies.Secrets.Provider)
	if provider == "" {
		if cfg.Strategies.Auth.Provider == "none" {
			return []byte(devSessionKeySecret), nil, nil
		}
		return nil, nil, errors.New("gateway requires strategies.secrets to supply a 32+ byte session key secret")
	}
	factory, ok := reg.SecretsFactory(provider)
	if !ok {
		return nil, nil, fmt.Errorf("unknown strategies.secrets provider %q", provider)
	}
	store, err := factory(ctx, cfg.Strategies.Secrets.Config.AsRawConfig(), spisecrets.BuildOptions{
		Roles:      roles,
		Production: spi.ProductionMode(cfg.IsProduction()),
		Logger:     logger,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("strategies.secrets %q: %w", provider, err)
	}
	if store == nil {
		return nil, nil, errors.New("strategies.secrets factory returned nil store")
	}
	sessionKeySecret, err := store.SessionKeySecret(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("strategies.secrets session_key_secret: %w", err)
	}
	if len(sessionKeySecret) != 0 && len(sessionKeySecret) < 32 {
		return nil, nil, errors.New("session key secret must contain at least 32 bytes")
	}
	if len(sessionKeySecret) == 0 {
		if cfg.Strategies.Auth.Provider != "none" {
			return nil, nil, errors.New("gateway requires a 32+ byte session key secret from strategies.secrets")
		}
		sessionKeySecret = []byte(devSessionKeySecret)
	}
	ring, err := store.OutboxKeys(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("strategies.secrets outbox_keys: %w", err)
	}
	outboxTokens, err := outboxCodecFromSecrets(ring)
	if err != nil {
		return nil, nil, err
	}
	return sessionKeySecret, outboxTokens, nil
}

func configureLineLimits(opts *wiring.Options, lines []auth.BusinessLine) {
	opts.Limits.ManagedCallLimits = make(map[string]int64)
	for _, line := range lines {
		if line.ManagedCallLimit != nil {
			opts.Limits.ManagedCallLimits[line.Name] = *line.ManagedCallLimit
		}
	}
}

type missingPrices struct {
	models []string
	quota  bool
	noFile bool
}

func (e *missingPrices) Error() string {
	source := "sources.pricing"
	if e.noFile {
		source = "no sources.pricing configured"
	}
	if e.quota {
		return fmt.Sprintf("quotas are configured but %s has no price for %d models", source, len(e.models))
	}
	return fmt.Sprintf("%s has no price for %d custom provider models", source, len(e.models))
}

func loadPricingFromBytes(raw []byte, hasSource bool, lines []auth.BusinessLine, targets *target.MemRegistry, logger *slog.Logger, providers cli.Providers) (*usage.PriceList, map[string]usage.Limits, error) {
	var prices *usage.PriceList
	if hasSource && len(raw) > 0 {
		var err error
		prices, err = usage.ParsePriceList(raw)
		if err != nil {
			return nil, nil, errors.New("cannot load sources.pricing, check price definitions")
		}
	}
	if prices != nil {
		prices.CustomModelBase = providers.CustomModelBase
	}
	limits := extractQuotaLimits(lines)
	var missing []string
	checkPrice := func(ref string) {
		if ref != "" && !prices.Has(ref) && !slices.Contains(missing, ref) {
			missing = append(missing, ref)
		}
	}
	for _, t := range targets.ListAll("") {
		for _, m := range t.AllowedModels {
			checkPrice(m)
		}
		for _, m := range t.AllowedRealtimeModels {
			checkPrice(m)
		}
	}
	if len(missing) > 0 {
		if len(limits) > 0 {
			return nil, nil, &missingPrices{models: missing, quota: true, noFile: !hasSource}
		}
		var custom []string
		for _, ref := range missing {
			if providers.HasCustomModel(ref) {
				custom = append(custom, ref)
			}
		}
		if len(custom) > 0 {
			return nil, nil, &missingPrices{models: custom, noFile: !hasSource}
		}
		if logger != nil {
			logger.Warn("models without price: usage is recorded at zero cost", "model_count", len(missing))
		}
	}
	return prices, limits, nil
}

func extractQuotaLimits(lines []auth.BusinessLine) map[string]usage.Limits {
	limits := map[string]usage.Limits{}
	for _, bl := range lines {
		if bl.Quota.Enabled() {
			limits[bl.Name] = bl.Quota
		}
	}
	return limits
}

func approvalSignerDomains(keys *auth.KernelKeyring) map[string]bool {
	domains := make(map[string]bool)
	if keys != nil {
		for _, key := range keys.JWKS().Keys {
			if key.Purpose == auth.PurposeApprovalProof {
				domains[key.Domain] = true
			}
		}
	}
	return domains
}

func validateTargetsAgainstKeys(cfg *Config, roles map[spi.Role]bool, targets *target.MemRegistry, kernelKeys *auth.KernelKeyring, logger *slog.Logger) error {
	if cfg.IsProduction() {
		approvals := approvalSignerDomains(kernelKeys)
		for _, t := range targets.ListAll("") {
			if roles[spi.RoleGateway] && !approvals[t.BusinessLine] {
				return fmt.Errorf("production requires an approval signing key for business line %q", t.BusinessLine)
			}
			if workerHandlesLine(cfg, roles, t.BusinessLine) && (kernelKeys == nil || !kernelKeys.CanSignExecutionProof(t.BusinessLine)) {
				return fmt.Errorf("production requires an execution signing key for business line %q", t.BusinessLine)
			}
		}
	}
	if cfg.Strategies.Auth.Provider != "none" {
		if err := checkTargetStepKeys(targets, kernelKeys, roles, cfg.IsProduction(), logger); err != nil {
			return err
		}
	}
	return nil
}

func checkTargetStepKeys(targets *target.MemRegistry, keys *auth.KernelKeyring, roles map[spi.Role]bool, production bool, logger *slog.Logger) error {
	if !roles[spi.RoleGateway] && !roles[spi.RoleWorker] {
		return nil
	}
	for _, t := range targets.ListAll("") {
		if len(t.AllowedModels) == 0 {
			continue
		}
		if keys == nil || !keys.CanSignStepToken(t.BusinessLine) {
			if production {
				return fmt.Errorf("production requires a step-token signing key for business line %q (target %q version %q)", t.BusinessLine, t.ID, t.Version)
			}
			if logger != nil {
				logger.Warn("target allows kernel model calls but no step-token signing key is loaded for its business line",
					"business_line", t.BusinessLine, "target", t.ID, "version", t.Version)
			}
		}
	}
	return nil
}

func workerHandlesLine(cfg *Config, roles map[spi.Role]bool, line string) bool {
	return roles[spi.RoleWorker] && (len(cfg.Runtime.Workers.BusinessLines) == 0 || slices.Contains(cfg.Runtime.Workers.BusinessLines, line))
}

func buildSandboxProvider(ctx context.Context, reg *Registry, spec StrategySpec, prod spi.ProductionMode, blobs artifact.BlobStore, logger *slog.Logger) (sandbox.Provider, []any, error) {
	provider := strings.TrimSpace(spec.Provider)
	if provider == "" || provider == "none" {
		return nil, nil, nil
	}
	factory, ok := reg.SandboxFactory(provider)
	if !ok {
		return nil, nil, fmt.Errorf("unknown strategies.sandbox provider %q", spec.Provider)
	}
	opts := spisandbox.BuildOptions{
		Production: prod,
		Logger:     logger,
	}
	if blobs != nil {
		opts.Blobs = kernelBlobAsSPI{s: blobs}
	}
	p, err := factory(ctx, spec.Config.AsRawConfig(), opts)
	if err != nil {
		return nil, nil, fmt.Errorf("strategies.sandbox %q: %w", provider, err)
	}
	if p == nil {
		return nil, nil, nil
	}
	return adaptSPISandboxProvider(p), []any{"provider", provider}, nil
}

// shouldStartDevDecider enables the built-in loopback echo Decider for
// zero-config local runs when no user targets exist on disk.
func shouldStartDevDecider(cfg *Config, roles map[spi.Role]bool, targets *target.MemRegistry, targetsFound bool) bool {
	if cfg.IsProduction() || cfg.Profile != "local" || cfg.Strategies.Auth.Provider != "none" || cfg.Strategies.Storage.Provider != "memory" {
		return false
	}
	if !roles[spi.RoleGateway] && !roles[spi.RoleWorker] {
		return false
	}
	return !targetsFound && (targets == nil || len(targets.ListAll("")) == 0)
}

// StartDevDecider starts the built-in loopback HTTP v2 echo Decider for local
// zero-config development and benchmarking.
func StartDevDecider() (*target.Target, func(), error) {
	return startDevDecider()
}

func startDevDecider() (*target.Target, func(), error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, nil, fmt.Errorf("dev decider listen: %w", err)
	}
	mux := http.NewServeMux()
	mux.Handle("POST /negotiate", decider.StandardProfile(decider.TierL0Mediated).HTTPHandler())
	mux.HandleFunc("POST /decide", handleDevDecide)
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ln)
	}()
	closeFn := func() {
		shutdownHTTP(srv, 5*time.Second)
		<-done
	}
	t := &target.Target{
		BusinessLine: "dev",
		ID:           "assistant",
		Version:      "1",
		Default:      true,
		Decider: target.DeciderEndpoint{
			URL:           "http://" + ln.Addr().String(),
			Timeout:       30 * time.Second,
			GuaranteeTier: decider.TierL0Mediated,
			Streaming:     true,
		},
	}
	return t, closeFn, nil
}

func handleDevDecide(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, decider.MaxHTTPBody+1))
	if err != nil || len(raw) > decider.MaxHTTPBody {
		http.Error(w, "invalid decide request size", http.StatusBadRequest)
		return
	}
	var req v2.DecideRequest
	if err := protojson.Unmarshal(raw, &req); err != nil {
		http.Error(w, "invalid decide request", http.StatusBadRequest)
		return
	}
	if err := v2.ValidateDecide(&req); err != nil {
		http.Error(w, err.Error(), http.StatusUnprocessableEntity)
		return
	}
	if err := v2.ValidateFactConstraints(&req, nil); err != nil {
		http.Error(w, err.Error(), http.StatusUnprocessableEntity)
		return
	}
	text, recipient, hasInput := extractLatestDevInput(req.GetNewFacts())
	reply := ""
	var intents []*v2.EffectIntent
	if hasInput {
		if text == "" {
			reply = "ready"
		} else {
			reply = "echo: " + text
		}
		intent, err := buildDevOutputIntent(
			"dev-out-"+req.GetExecId()+"-"+strconv.FormatUint(req.GetStateRev(), 10),
			recipient,
			reply,
		)
		if err != nil {
			http.Error(w, "failed to build output intent", http.StatusInternalServerError)
			return
		}
		intents = []*v2.EffectIntent{intent}
	}
	prop := &v2.Proposal{
		ProposalId:       "dev-" + req.GetExecId() + "-" + strconv.FormatUint(req.GetStateRev(), 10),
		ExecId:           req.GetExecId(),
		ExecEpoch:        req.GetExecEpoch(),
		ExpectedStateRev: req.GetStateRev(),
		ConsumedSeq:      req.GetFactsThrough(),
		Barrier:          v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Intents:          intents,
		Control:          &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
	}
	propBytes, err := protojson.Marshal(prop)
	if err != nil {
		http.Error(w, "failed to encode proposal", http.StatusInternalServerError)
		return
	}
	if strings.Contains(r.Header.Get("Accept"), decider.ContentTypeNDJSON) {
		w.Header().Set("Content-Type", decider.ContentTypeNDJSON)
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		if reply != "" {
			delta, err := json.Marshal(struct {
				Delta decider.DraftDelta `json:"delta"`
			}{Delta: decider.DraftDelta{Text: reply}})
			if err == nil {
				_, _ = w.Write(append(delta, '\n'))
				if flusher != nil {
					flusher.Flush()
				}
			}
		}
		_, _ = w.Write([]byte(`{"proposal":`))
		_, _ = w.Write(propBytes)
		_, _ = w.Write([]byte("}\n"))
		if flusher != nil {
			flusher.Flush()
		}
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(propBytes)
}

func extractLatestDevInput(facts []*v2.Event) (text, recipient string, ok bool) {
	recipient = "dev"
	for _, ev := range facts {
		in := ev.GetInputAccepted()
		if in == nil {
			continue
		}
		ok = true
		if u := strings.TrimSpace(ev.GetEnvelope().GetEndUser()); u != "" {
			recipient = u
		}
		var parts []string
		for _, block := range in.GetInput() {
			if tb := block.GetText(); tb != nil && tb.GetText() != "" {
				parts = append(parts, tb.GetText())
			}
		}
		text = strings.Join(parts, "\n")
	}
	return text, recipient, ok
}

func buildDevOutputIntent(intentID, recipient, text string) (*v2.EffectIntent, error) {
	params, err := json.Marshal(map[string]string{
		"text":        text,
		"speech_text": text,
	})
	if err != nil {
		return nil, err
	}
	sha, err := jcs.ParamsSHA256(params)
	if err != nil {
		return nil, err
	}
	return &v2.EffectIntent{
		IntentId:          intentID,
		Kind:              v2.EffectKind_EFFECT_KIND_OUTPUT,
		CapabilityId:      "output",
		CapabilityVersion: "v1",
		Recipient:         recipient,
		Resource:          "output://" + recipient + "/" + intentID,
		ParamsJson:        params,
		SpeechText:        text,
		SafetyProjection: &v2.SafetyProjection{
			Recipient:     recipient,
			PayloadSha256: sha,
			Texts:         []string{text},
		},
	}, nil
}
