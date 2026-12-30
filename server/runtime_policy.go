package server

import (
	"context"
	"encoding/json"
	"encoding/pem"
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
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/extensions/httpadapter"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/notify"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox/docker"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox/httpsandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox/k8s"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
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

type pemKMSConfig struct {
	ApprovalDir  string `yaml:"approval_dir"`
	ExecutionDir string `yaml:"execution_dir"`
	StepDir      string `yaml:"step_dir"`
}

type fileEnvSecretsConfig struct {
	SessionKeyFile string `yaml:"session_key_file"`
	OutboxKeysFile string `yaml:"outbox_keys_file"`
}

type modNoneConfig struct {
	AllowUnmoderatedProduction bool `yaml:"allow_unmoderated_production"`
}

type modMockConfig struct {
	TermsPath string `yaml:"terms_path"`
	Timeout   string `yaml:"timeout"`
}

type modHTTPConfig struct {
	URL      string   `yaml:"url"`
	URLs     []string `yaml:"urls"`
	Timeout  string   `yaml:"timeout"`
	TokenEnv string   `yaml:"token_env"`
}

type modFailoverConfig struct {
	Timeout string         `yaml:"timeout"`
	Chain   []StrategySpec `yaml:"chain"`
}

type disclosureHTTPConfig struct {
	URLs     []string `yaml:"urls"`
	Timeout  string   `yaml:"timeout"`
	TokenEnv string   `yaml:"token_env"`
}

type relayStaticConfig struct {
	Allow []string `yaml:"allow"`
}

type relayHTTPConfig struct {
	URL      string `yaml:"url"`
	Timeout  string `yaml:"timeout"`
	TokenEnv string `yaml:"token_env"`
}

type webhookNotifyConfig struct {
	URL       string `yaml:"url"`
	SecretEnv string `yaml:"secret_env"`
}

type otlpTracingConfig struct {
	Endpoint    string            `yaml:"endpoint"`
	ServiceName string            `yaml:"service_name"`
	InstanceID  string            `yaml:"instance_id"`
	Headers     map[string]string `yaml:"headers"`
}

type memoryRateLimitConfig struct {
	UserRPS        float64 `yaml:"user_rps"`
	UserBurst      int     `yaml:"user_burst"`
	LineRPS        float64 `yaml:"line_rps"`
	LineBurst      int     `yaml:"line_burst"`
	MaxUserStreams *int    `yaml:"max_user_streams"`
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
	if reg != nil {
		if factory, ok := reg.LoggingFactory(spec.Provider); ok {
			h, err := factory(ctx, spec.Config.AsRawConfig(), out)
			if err != nil {
				return nil, fmt.Errorf("observability.logging %q: %w", spec.Provider, err)
			}
			if h == nil {
				return slog.New(slog.DiscardHandler), nil
			}
			return slog.New(h), nil
		}
	}
	switch spec.Provider {
	case "", "slog-text":
		return slog.New(slog.NewTextHandler(out, nil)), nil
	case "slog-json":
		return slog.New(slog.NewJSONHandler(out, nil)), nil
	default:
		return nil, fmt.Errorf("unknown observability.logging provider %q", spec.Provider)
	}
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
	if reg != nil {
		if factory, ok := reg.ModerationFactory(spec.Provider); ok {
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
				return nil, fmt.Errorf("strategies.moderation %q: %w", spec.Provider, err)
			}
			return adaptSPIModerator(m), nil
		}
	}
	switch spec.Provider {
	case "", "none":
		if logger != nil {
			logger.Warn("content moderation is disabled (provider=none): not allowed in production")
		}
		return nil, nil
	case "mock":
		var mc modMockConfig
		if err := spec.Config.AsRawConfig().Decode(&mc); err != nil {
			return nil, err
		}
		m := moderation.Mock{Terms: moderation.MockTerms}
		if strings.TrimSpace(mc.TermsPath) != "" {
			terms, err := moderation.LoadTerms(mc.TermsPath)
			if err != nil {
				return nil, errors.New("cannot load moderation mock terms_path")
			}
			m.Terms = terms
		}
		metrics.ModerationMock.Set(1)
		if logger != nil {
			logger.Warn("content moderation uses the MOCK provider (keyword list): replace it with a real provider before launch", "terms", len(m.Terms))
		}
		return m, nil
	case "http":
		var hc modHTTPConfig
		if err := spec.Config.AsRawConfig().Decode(&hc); err != nil {
			return nil, err
		}
		timeout, err := ParseDuration(hc.Timeout, 3*time.Second)
		if err != nil {
			return nil, err
		}
		urls := collectModerationHTTPURLs(hc)
		if len(urls) == 0 {
			return nil, errors.New("moderation http requires url/urls or YANSHI_MODERATION_URL")
		}
		tokEnv := hc.TokenEnv
		if tokEnv == "" {
			tokEnv = "YANSHI_MODERATION_TOKEN"
		}
		tok := os.Getenv(tokEnv)
		if len(urls) == 1 {
			return makeHTTPModerator(urls[0], tok, timeout, logger)
		}
		f := moderation.Failover{Timeout: timeout}
		for i, u := range urls {
			m, err := makeHTTPModerator(u, tok, timeout, logger)
			if err != nil {
				return nil, err
			}
			f.Names = append(f.Names, fmt.Sprintf("http-%d", i+1))
			f.Providers = append(f.Providers, m)
		}
		if logger != nil {
			logger.Info("content moderation failover", "providers", f.Names, "timeout", timeout)
		}
		return f, nil
	case "failover":
		var fc modFailoverConfig
		if err := spec.Config.AsRawConfig().Decode(&fc); err != nil {
			return nil, err
		}
		timeout, err := ParseDuration(fc.Timeout, 3*time.Second)
		if err != nil {
			return nil, err
		}
		if len(fc.Chain) == 0 {
			return nil, errors.New("moderation failover requires a non-empty chain")
		}
		f := moderation.Failover{Timeout: timeout}
		for _, item := range fc.Chain {
			if item.Provider == "none" {
				return nil, errors.New("moderation failover chain cannot include none")
			}
			m, err := buildModerator(ctx, reg, item, prod, clk, logger)
			if err != nil {
				return nil, err
			}
			f.Names = append(f.Names, item.Provider)
			f.Providers = append(f.Providers, m)
		}
		if logger != nil {
			logger.Info("content moderation failover", "providers", f.Names, "timeout", timeout)
		}
		return f, nil
	default:
		return nil, fmt.Errorf("unknown strategies.moderation provider %q", spec.Provider)
	}
}

func collectModerationHTTPURLs(hc modHTTPConfig) []string {
	var urls []string
	if u := strings.TrimSpace(hc.URL); u != "" {
		urls = append(urls, u)
	}
	for _, u := range hc.URLs {
		if u = strings.TrimSpace(u); u != "" {
			urls = append(urls, u)
		}
	}
	if len(urls) == 0 {
		for _, u := range strings.Split(os.Getenv("YANSHI_MODERATION_URL"), ",") {
			if u = strings.TrimSpace(u); u != "" {
				urls = append(urls, u)
			}
		}
	}
	return urls
}

func makeHTTPModerator(endpointURL, token string, timeout time.Duration, logger *slog.Logger) (moderation.Moderator, error) {
	u, err := url.Parse(endpointURL)
	if err != nil || endpointURL == "" || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, errors.New("moderation http requires an http(s) url")
	}
	var headers map[string]string
	if token != "" {
		headers = map[string]string{"Authorization": "Bearer " + token}
	}
	if logger != nil {
		logger.Info("content moderation uses HTTP webhook", "timeout", timeout)
	}
	return moderation.HTTP{URL: endpointURL, Headers: headers, Timeout: timeout}, nil
}

func buildDisclosureHooks(ctx context.Context, reg *Registry, spec StrategySpec, prod spi.ProductionMode, clk clock.Clock, logger *slog.Logger) ([]policy.RiskHook, error) {
	if reg != nil {
		if factory, ok := reg.DisclosureFactory(spec.Provider); ok {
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
				return nil, fmt.Errorf("strategies.disclosure %q: %w", spec.Provider, err)
			}
			return adaptSPIDisclosureHooks(hooks), nil
		}
	}
	switch spec.Provider {
	case "", "none":
		return nil, nil
	case "http":
		var dc disclosureHTTPConfig
		if err := spec.Config.AsRawConfig().Decode(&dc); err != nil {
			return nil, err
		}
		timeout, err := ParseDuration(dc.Timeout, 3*time.Second)
		if err != nil {
			return nil, err
		}
		tokEnv := dc.TokenEnv
		if tokEnv == "" {
			tokEnv = "YANSHI_DISCLOSURE_HOOK_TOKEN"
		}
		tok := os.Getenv(tokEnv)
		var hooks []policy.RiskHook
		for _, rawURL := range dc.URLs {
			h, err := httpadapter.NewDisclosureHookClient(strings.TrimSpace(rawURL), tok, timeout, nil)
			if err != nil {
				return nil, fmt.Errorf("strategies.disclosure: %w", err)
			}
			hooks = append(hooks, h)
		}
		return hooks, nil
	default:
		return nil, fmt.Errorf("unknown strategies.disclosure provider %q", spec.Provider)
	}
}

func buildRelayPolicy(ctx context.Context, reg *Registry, spec StrategySpec, prod spi.ProductionMode, clk clock.Clock, logger *slog.Logger) (policy.RelayPolicy, error) {
	if reg != nil {
		if factory, ok := reg.RelayFactory(spec.Provider); ok {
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
				return nil, fmt.Errorf("strategies.relay %q: %w", spec.Provider, err)
			}
			return adaptSPIRelayPolicy(rp), nil
		}
	}
	switch spec.Provider {
	case "", "deny-all":
		return nil, nil
	case "static":
		var rc relayStaticConfig
		if err := spec.Config.AsRawConfig().Decode(&rc); err != nil {
			return nil, err
		}
		allowed := make(map[string]map[string]bool)
		for i, entry := range rc.Allow {
			bl, dest, ok := strings.Cut(entry, "=")
			bl, dest = strings.TrimSpace(bl), strings.TrimSpace(dest)
			if !ok || bl == "" || dest == "" {
				return nil, fmt.Errorf("invalid static relay entry #%d (want business_line=destination or *)", i+1)
			}
			if allowed[bl] == nil {
				allowed[bl] = make(map[string]bool)
			}
			allowed[bl][dest] = true
		}
		return func(_ context.Context, businessLine, destination string) (bool, error) {
			m := allowed[businessLine]
			return m != nil && (m["*"] || m[destination]), nil
		}, nil
	case "http":
		var hc relayHTTPConfig
		if err := spec.Config.AsRawConfig().Decode(&hc); err != nil {
			return nil, err
		}
		timeout, err := ParseDuration(hc.Timeout, 2*time.Second)
		if err != nil {
			return nil, err
		}
		tokEnv := hc.TokenEnv
		if tokEnv == "" {
			tokEnv = "YANSHI_RELAY_POLICY_TOKEN"
		}
		rc, err := httpadapter.NewRelayPolicyClient(hc.URL, os.Getenv(tokEnv), timeout, nil)
		if err != nil {
			return nil, fmt.Errorf("strategies.relay: %w", err)
		}
		return rc.AcceptRelay, nil
	default:
		return nil, fmt.Errorf("unknown strategies.relay provider %q", spec.Provider)
	}
}

func buildNotifyPusher(ctx context.Context, reg *Registry, spec StrategySpec, prod spi.ProductionMode, clk clock.Clock, logger *slog.Logger) (notify.Pusher, error) {
	if reg != nil {
		if factory, ok := reg.NotifyPusherFactory(spec.Provider); ok {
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
				return nil, fmt.Errorf("strategies.notify.pusher %q: %w", spec.Provider, err)
			}
			return adaptSPINotifyPusher(p), nil
		}
	}
	switch spec.Provider {
	case "", "log":
		return notify.LogPusher{Logger: logger}, nil
	case "webhook":
		var wc webhookNotifyConfig
		if err := spec.Config.AsRawConfig().Decode(&wc); err != nil {
			return nil, err
		}
		envName := wc.SecretEnv
		if envName == "" {
			envName = "YANSHI_PUSH_WEBHOOK_SECRET"
		}
		return &notify.WebhookPusher{URL: wc.URL, Secret: os.Getenv(envName), Clock: clk}, nil
	default:
		return nil, fmt.Errorf("unknown strategies.notify.pusher provider %q", spec.Provider)
	}
}

func buildNotifyWaker(ctx context.Context, reg *Registry, spec StrategySpec, prod spi.ProductionMode, clk clock.Clock, logger *slog.Logger) (node.Waker, error) {
	if reg != nil {
		if factory, ok := reg.NotifyWakerFactory(spec.Provider); ok {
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
				return nil, fmt.Errorf("strategies.notify.waker %q: %w", spec.Provider, err)
			}
			return adaptSPINotifyWaker(w, logger), nil
		}
	}
	switch spec.Provider {
	case "", "none":
		return nil, nil
	case "webhook":
		var wc webhookNotifyConfig
		if err := spec.Config.AsRawConfig().Decode(&wc); err != nil {
			return nil, err
		}
		envName := wc.SecretEnv
		if envName == "" {
			envName = "YANSHI_WAKE_WEBHOOK_SECRET"
		}
		return &node.WebhookWaker{URL: wc.URL, Secret: os.Getenv(envName), Clock: clk, Logger: logger}, nil
	default:
		return nil, fmt.Errorf("unknown strategies.notify.waker provider %q", spec.Provider)
	}
}

func loadRoleKeysFromKMS(ctx context.Context, reg *Registry, spec StrategySpec, roles map[spi.Role]bool, prod spi.ProductionMode, clk clock.Clock) (*auth.KernelKeyring, error) {
	if reg != nil {
		if factory, ok := reg.KMSFactory(spec.Provider); ok {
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
				return nil, fmt.Errorf("strategies.kms %q: %w", spec.Provider, err)
			}
			if km == nil {
				return nil, nil
			}
			return auth.NewKernelKeyringFromKMS(clk, 0, km)
		}
	}
	switch spec.Provider {
	case "", "dev-ephemeral":
		return nil, nil
	case "pem-files":
		var kc pemKMSConfig
		if err := spec.Config.AsRawConfig().Decode(&kc); err != nil {
			return nil, err
		}
		if kc.StepDir == "" && kc.ApprovalDir == "" && kc.ExecutionDir == "" {
			return nil, nil
		}
		if roles[spi.RoleGateway] || roles[spi.RoleWorker] {
			return loadRoleKeys(kc.StepDir, kc.ApprovalDir, kc.ExecutionDir, roles[spi.RoleGateway], roles[spi.RoleWorker], clk)
		}
		if roles[spi.RoleSandbox] && kc.ExecutionDir != "" {
			return loadRoleKeys("", kc.ApprovalDir, kc.ExecutionDir, false, false, clk)
		}
		return nil, nil
	default:
		return nil, fmt.Errorf("unknown strategies.kms provider %q", spec.Provider)
	}
}

func loadRoleKeys(stepDir, approvalDir, executionDir string, gateway, worker bool, clk clock.Clock) (*auth.KernelKeyring, error) {
	keys, err := auth.NewKernelKeyring(clk, 0)
	if err != nil {
		return nil, err
	}
	for _, cfg := range []struct {
		dir, name  string
		purpose    auth.Purpose
		verifyOnly bool
	}{
		{stepDir, "step", auth.PurposeStepToken, false},
		{approvalDir, "approval", auth.PurposeApprovalProof, !gateway},
		{executionDir, "execution", auth.PurposeExecutionProof, !worker},
	} {
		if cfg.dir == "" {
			continue
		}
		entries, err := os.ReadDir(cfg.dir)
		if err != nil {
			return nil, fmt.Errorf("cannot read kms %s key directory", cfg.name)
		}
		signers := make(map[string]string)
		for _, entry := range entries {
			stem, ok := strings.CutSuffix(entry.Name(), ".pem")
			if !ok {
				continue
			}
			data, err := os.ReadFile(filepath.Join(cfg.dir, entry.Name())) //nolint:gosec // G703: operator-configured key directory
			if err != nil {
				return nil, fmt.Errorf("cannot read a PEM file in kms %s keys", cfg.name)
			}
			domain, kid, explicit := strings.Cut(stem, "@")
			if !explicit {
				kid = cfg.name + "-" + domain
			} else if strings.Contains(kid, "@") {
				return nil, fmt.Errorf("invalid key filename in kms %s keys", cfg.name)
			}
			block, _ := pem.Decode(data)
			if cfg.verifyOnly || (block != nil && block.Type == "PUBLIC KEY") {
				err = keys.LoadPublicPEM(cfg.purpose, domain, kid, data)
			} else {
				if signers[domain] != "" {
					return nil, fmt.Errorf("multiple signers for the same domain in kms %s keys", cfg.name)
				}
				err = keys.LoadPEM(cfg.purpose, domain, kid, data)
				signers[domain] = kid
			}
			if err != nil {
				return nil, fmt.Errorf("invalid PEM or key role in kms %s keys", cfg.name)
			}
			if _, ok := signers[domain]; !ok {
				signers[domain] = ""
			}
		}
		if len(signers) == 0 {
			return nil, fmt.Errorf("kms %s keys requires at least one business line PEM file", cfg.name)
		}
		if !cfg.verifyOnly {
			for domain, kid := range signers {
				if kid == "" {
					return nil, fmt.Errorf("missing signer in kms %s keys", cfg.name)
				}
				if err := keys.PromoteKey(cfg.purpose, domain, kid); err != nil {
					return nil, err
				}
			}
		}
	}
	return keys, nil
}

func loadGatewaySecrets(ctx context.Context, reg *Registry, cfg *Config, roles map[spi.Role]bool, logger *slog.Logger) ([]byte, *outbox.TokenCodec, error) {
	if !roles[spi.RoleGateway] {
		return nil, nil, nil
	}
	if reg != nil {
		if factory, ok := reg.SecretsFactory(cfg.Strategies.Secrets.Provider); ok {
			store, err := factory(ctx, cfg.Strategies.Secrets.Config.AsRawConfig(), spisecrets.BuildOptions{
				Roles:      roles,
				Production: spi.ProductionMode(cfg.IsProduction()),
				Logger:     logger,
			})
			if err != nil {
				return nil, nil, fmt.Errorf("strategies.secrets %q: %w", cfg.Strategies.Secrets.Provider, err)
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
	}
	var sc fileEnvSecretsConfig
	if cfg.Strategies.Secrets.Provider == "file-env" {
		if err := cfg.Strategies.Secrets.Config.AsRawConfig().Decode(&sc); err != nil {
			return nil, nil, err
		}
	}
	outboxPath := strings.TrimSpace(sc.OutboxKeysFile)
	if outboxPath == "" {
		outboxPath = strings.TrimSpace(os.Getenv("YANSHI_OUTBOX_V2_KEYS"))
	}
	outboxTokens, err := loadOutboxTokens(outboxPath)
	if err != nil {
		return nil, nil, err
	}
	sessionKeySecret := []byte(os.Getenv("YANSHI_SESSION_KEY_SECRET"))
	if strings.TrimSpace(sc.SessionKeyFile) != "" {
		sessionKeySecret, err = os.ReadFile(filepath.Clean(sc.SessionKeyFile)) //nolint:gosec // G703: operator-configured secret path
		if err != nil {
			return nil, nil, errors.New("cannot read secrets.session_key_file")
		}
	}
	if (len(sessionKeySecret) != 0 || strings.TrimSpace(sc.SessionKeyFile) != "") && len(sessionKeySecret) < 32 {
		return nil, nil, errors.New("session key secret must contain at least 32 bytes")
	}
	if len(sessionKeySecret) == 0 {
		if cfg.Strategies.Auth.Provider != "none" {
			return nil, nil, errors.New("gateway requires YANSHI_SESSION_KEY_SECRET or secrets.session_key_file")
		}
		sessionKeySecret = []byte(devSessionKeySecret)
		if logger != nil {
			logger.Warn("using a development session key secret; set YANSHI_SESSION_KEY_SECRET for production")
		}
	}
	return sessionKeySecret, outboxTokens, nil
}

func loadOutboxTokens(path string) (*outbox.TokenCodec, error) {
	if path == "" {
		return nil, nil
	}
	data, err := os.ReadFile(filepath.Clean(path)) //nolint:gosec // G703: operator-configured secret path
	if err != nil {
		return nil, errors.New("cannot read outbox_keys_file")
	}
	var config outbox.TokenConfig
	if err := json.Unmarshal(data, &config); err != nil {
		return nil, errors.New("invalid outbox key file")
	}
	return outbox.NewTokenCodec(config)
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
	if reg != nil {
		if factory, ok := reg.SandboxFactory(spec.Provider); ok {
			opts := spisandbox.BuildOptions{
				Production: prod,
				Logger:     logger,
			}
			if blobs != nil {
				opts.Blobs = kernelBlobAsSPI{s: blobs}
			}
			p, err := factory(ctx, spec.Config.AsRawConfig(), opts)
			if err != nil {
				return nil, nil, fmt.Errorf("strategies.sandbox %q: %w", spec.Provider, err)
			}
			if p == nil {
				return nil, nil, nil
			}
			return adaptSPISandboxProvider(p), []any{"provider", spec.Provider}, nil
		}
	}
	switch spec.Provider {
	case "", "none":
		return nil, nil, nil
	case "docker":
		var dc struct {
			Image            string `yaml:"image"`
			Runtime          string `yaml:"runtime"`
			WorkspaceLimitMB int    `yaml:"workspace_limit_mb"`
		}
		if err := spec.Config.AsRawConfig().Decode(&dc); err != nil {
			return nil, nil, err
		}
		img := dc.Image
		if img == "" {
			img = "yanshi-sandbox:dev"
		}
		p := &docker.Provider{Image: img, Runtime: dc.Runtime}
		return p, []any{"provider", "docker", "image", img, "runtime", dc.Runtime}, nil
	case "k8s":
		var kc struct {
			Image            string `yaml:"image"`
			RuntimeClass     string `yaml:"runtime_class"`
			Namespace        string `yaml:"namespace"`
			API              string `yaml:"api"`
			TokenFile        string `yaml:"token_file"`
			CAFile           string `yaml:"ca_file"`
			WorkspaceLimitMB int    `yaml:"workspace_limit_mb"`
		}
		if err := spec.Config.AsRawConfig().Decode(&kc); err != nil {
			return nil, nil, err
		}
		ns := kc.Namespace
		if ns == "" {
			ns = "yanshi-sandbox"
		}
		img := kc.Image
		if img == "" {
			img = "yanshi-sandbox:dev"
		}
		wsMB := kc.WorkspaceLimitMB
		if wsMB <= 0 {
			wsMB = 1024
		}
		cfg := k8s.Config{API: kc.API, TokenFile: kc.TokenFile, CAFile: kc.CAFile, Namespace: ns}
		if cfg.API == "" {
			var err error
			if cfg, err = k8s.InCluster(ns); err != nil {
				return nil, nil, err
			}
		}
		client, err := k8s.NewClient(cfg)
		if err != nil {
			return nil, nil, err
		}
		cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		if err := client.CheckNetworkPolicy(cctx); err != nil {
			return nil, nil, err
		}
		p := &k8s.Provider{
			Client:         client,
			Image:          img,
			RuntimeClass:   kc.RuntimeClass,
			WorkspaceLimit: int64(wsMB) << 20,
			Blobs:          blobs,
		}
		return p, []any{"provider", "k8s", "image", img, "runtime_class", kc.RuntimeClass, "namespace", ns}, nil
	case "http":
		var hc struct {
			URL              string `yaml:"url"`
			TokenEnv         string `yaml:"token_env"`
			WorkspaceLimitMB int    `yaml:"workspace_limit_mb"`
		}
		if err := spec.Config.AsRawConfig().Decode(&hc); err != nil {
			return nil, nil, err
		}
		u := strings.TrimSpace(hc.URL)
		if u == "" {
			u = strings.TrimSpace(os.Getenv("YANSHI_SANDBOX_HTTP_URL"))
		}
		tokEnv := hc.TokenEnv
		if tokEnv == "" {
			tokEnv = "YANSHI_SANDBOX_HTTP_TOKEN"
		}
		p, err := httpsandbox.New(u, os.Getenv(tokEnv), nil)
		if err != nil {
			return nil, nil, err
		}
		return p, []any{"provider", "http"}, nil
	default:
		return nil, nil, fmt.Errorf("unknown strategies.sandbox provider %q", spec.Provider)
	}
}

func parseOTLPHeaders(raw string) map[string]string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	out := make(map[string]string)
	for _, pair := range strings.Split(raw, ",") {
		k, v, ok := strings.Cut(pair, "=")
		if !ok {
			continue
		}
		k, v = strings.TrimSpace(k), strings.TrimSpace(v)
		if k == "" {
			continue
		}
		if dec, err := url.PathUnescape(v); err == nil {
			v = dec
		}
		out[k] = v
	}
	if len(out) == 0 {
		return nil
	}
	return out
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
