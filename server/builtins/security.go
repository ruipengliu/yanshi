package builtins

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi"
	spikms "github.com/ruipengliu/yanshi/spi/kms"
	spiratelimit "github.com/ruipengliu/yanshi/spi/ratelimit"
	spisecrets "github.com/ruipengliu/yanshi/spi/secrets"
)

const (
	devPlaceholderSessionSecret      = "yanshi-dev-session-key-secret-v1" //nolint:gosec // G101: dev-only placeholder secret
	defaultProdGatewayMaxUserStreams = 32
)

// --- Built-in KMS factories (dev-ephemeral, pem-files) ---

func devEphemeralKMSFactory(context.Context, spi.RawConfig, spikms.BuildOptions) (spikms.KeyManager, error) {
	return nil, nil
}

func pemFilesKMSFactory(_ context.Context, raw spi.RawConfig, opts spikms.BuildOptions) (spikms.KeyManager, error) {
	var kc PEMKMSConfig
	if err := raw.Decode(&kc); err != nil {
		return nil, err
	}
	if kc.StepDir == "" && kc.ApprovalDir == "" && kc.ExecutionDir == "" {
		return nil, nil
	}
	clk := funcClock{now: opts.Now}
	var (
		keys *auth.KernelKeyring
		err  error
	)
	if opts.Roles[spi.RoleGateway] || opts.Roles[spi.RoleWorker] {
		keys, err = loadRoleKeys(kc.StepDir, kc.ApprovalDir, kc.ExecutionDir, opts.Roles[spi.RoleGateway], opts.Roles[spi.RoleWorker], clk)
	} else if opts.Roles[spi.RoleSandbox] && kc.ExecutionDir != "" {
		keys, err = loadRoleKeys("", kc.ApprovalDir, kc.ExecutionDir, false, false, clk)
	}
	if err != nil || keys == nil {
		return nil, err
	}
	return keys.AsKMSKeyManager(), nil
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

// --- Built-in Secrets factories (dev, file-env) ---

func devSecretsFactory(_ context.Context, _ spi.RawConfig, opts spisecrets.BuildOptions) (spisecrets.SecretStore, error) {
	return &fileEnvSecretStore{devFallback: true, logger: opts.Logger}, nil
}

func fileEnvSecretsFactory(_ context.Context, raw spi.RawConfig, opts spisecrets.BuildOptions) (spisecrets.SecretStore, error) {
	var cfg FileEnvSecretsConfig
	if err := raw.Decode(&cfg); err != nil {
		return nil, err
	}
	return &fileEnvSecretStore{cfg: cfg, logger: opts.Logger}, nil
}

type fileEnvSecretStore struct {
	cfg         FileEnvSecretsConfig
	devFallback bool
	logger      interface {
		Warn(msg string, args ...any)
	}
}

func (s *fileEnvSecretStore) Resolve(_ context.Context, ref string) ([]byte, error) {
	if envName, ok := strings.CutPrefix(ref, "env:"); ok {
		v, exists := os.LookupEnv(strings.TrimSpace(envName))
		if !exists {
			return nil, spisecrets.ErrNotFound
		}
		return []byte(v), nil
	}
	if filePath, ok := strings.CutPrefix(ref, "file:"); ok {
		b, err := os.ReadFile(filepath.Clean(strings.TrimSpace(filePath))) //nolint:gosec // G703: operator-configured secret path
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil, spisecrets.ErrNotFound
			}
			return nil, spisecrets.ErrInvalid
		}
		return b, nil
	}
	return nil, spisecrets.ErrInvalid
}

func (s *fileEnvSecretStore) SessionKeySecret(_ context.Context) ([]byte, error) {
	secret := []byte(os.Getenv("YANSHI_SESSION_KEY_SECRET"))
	if strings.TrimSpace(s.cfg.SessionKeyFile) != "" {
		var err error
		secret, err = os.ReadFile(filepath.Clean(s.cfg.SessionKeyFile)) //nolint:gosec // G703: operator-configured secret path
		if err != nil {
			return nil, errors.New("cannot read secrets.session_key_file")
		}
	}
	if (len(secret) != 0 || strings.TrimSpace(s.cfg.SessionKeyFile) != "") && len(secret) < 32 {
		return nil, errors.New("session key secret must contain at least 32 bytes")
	}
	if len(secret) == 0 && s.devFallback {
		if s.logger != nil {
			s.logger.Warn("using a development session key secret; set YANSHI_SESSION_KEY_SECRET for production")
		}
		return []byte(devPlaceholderSessionSecret), nil
	}
	return secret, nil
}

func (s *fileEnvSecretStore) OutboxKeys(_ context.Context) (spisecrets.OutboxKeyRing, error) {
	path := strings.TrimSpace(s.cfg.OutboxKeysFile)
	if path == "" {
		path = strings.TrimSpace(os.Getenv("YANSHI_OUTBOX_V2_KEYS"))
	}
	if path == "" {
		return spisecrets.OutboxKeyRing{}, nil
	}
	data, err := os.ReadFile(filepath.Clean(path)) //nolint:gosec // G703: operator-configured secret path
	if err != nil {
		return spisecrets.OutboxKeyRing{}, errors.New("cannot read outbox_keys_file")
	}
	var cfg outbox.TokenConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return spisecrets.OutboxKeyRing{}, errors.New("invalid outbox key file")
	}
	return spisecrets.OutboxKeyRing{
		ActiveKID:    cfg.ActiveKID,
		Keys:         cfg.Keys,
		PartitionKey: cfg.PartitionKey,
	}, nil
}

// --- Built-in RateLimit factory (memory) ---

func memoryRateLimitFactory(_ context.Context, raw spi.RawConfig, opts spiratelimit.BuildOptions) (spiratelimit.Limiter, error) {
	var cfg MemoryRateLimitConfig
	if err := raw.Decode(&cfg); err != nil {
		return nil, err
	}
	maxStreams := 0
	if cfg.MaxUserStreams != nil {
		maxStreams = *cfg.MaxUserStreams
	} else if bool(opts.Production) {
		maxStreams = defaultProdGatewayMaxUserStreams
	}
	if cfg.UserRPS <= 0 && cfg.LineRPS <= 0 && maxStreams <= 0 {
		return nil, nil
	}
	rl := httpapi.NewRateLimiter(httpapi.RateLimitConfig{
		UserRPS:        cfg.UserRPS,
		UserBurst:      cfg.UserBurst,
		LineRPS:        cfg.LineRPS,
		LineBurst:      cfg.LineBurst,
		MaxUserStreams: maxStreams,
	})
	return memRateLimiterSPI{rl: rl}, nil
}

type memRateLimiterSPI struct {
	rl *httpapi.RateLimiter
}

func (m memRateLimiterSPI) AllowRequest(_ context.Context, t spi.TenantContext) (bool, error) {
	rel, ok := m.rl.Acquire(t.BusinessLine, t.EndUser, false)
	if ok && rel != nil {
		rel()
	}
	return ok, nil
}

func (m memRateLimiterSPI) AcquireStream(_ context.Context, t spi.TenantContext) (func(), bool, error) {
	rel, ok := m.rl.AcquireStream(t.BusinessLine, t.EndUser)
	return rel, ok, nil
}
