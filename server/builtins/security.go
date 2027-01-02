package builtins

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/spi"
	spiauth "github.com/ruipengliu/yanshi/spi/auth"
	spiconfig "github.com/ruipengliu/yanshi/spi/config"
	spikms "github.com/ruipengliu/yanshi/spi/kms"
	spiratelimit "github.com/ruipengliu/yanshi/spi/ratelimit"
	spisecrets "github.com/ruipengliu/yanshi/spi/secrets"
)

const (
	devPlaceholderSessionSecret      = "yanshi-dev-session-key-secret-v1" //nolint:gosec // G101: dev-only placeholder secret
	defaultProdGatewayMaxUserStreams = 32
)

// --- Built-in Auth factories (none, jwt) ---

func isLoopbackAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

type noneAuthenticator struct{}

func (noneAuthenticator) Verify(context.Context, string) (spiauth.Principal, error) {
	return spiauth.Principal{Unrestricted: true}, nil
}

func noneAuthFactory(_ context.Context, raw spi.RawConfig, opts spiauth.BuildOptions) (spiauth.Result, error) {
	var cfg AuthConfig
	if err := raw.Decode(&cfg); err != nil {
		return spiauth.Result{}, err
	}
	if bool(opts.Production) {
		return spiauth.Result{}, errors.New("production forbids auth=none")
	}
	if !isLoopbackAddr(opts.RuntimeAddr) && !opts.InsecureRemote {
		return spiauth.Result{}, errors.New("auth=none requires a loopback runtime.addr; use auth=jwt for remote access")
	}
	if !isLoopbackAddr(opts.RuntimeAddr) && opts.InsecureRemote && opts.Logger != nil {
		opts.Logger.Warn("auth=none on a non-loopback address (insecure_remote): anyone on this network can act as any user; debugging only", "addr", opts.RuntimeAddr)
	}
	return spiauth.Result{
		Authenticator: noneAuthenticator{},
	}, nil
}

type jwtAuthSnapshot struct {
	jwt          *auth.JWT
	clientAccess *auth.ClientAccess
	policies     map[string]spiauth.TenantPolicy
	fingerprints map[string]string
}

type jwtAuthProvider struct {
	audience string
	clk      clock.Clock
	prod     spi.ProductionMode
	offline  bool
	logger   *slog.Logger

	snap atomic.Pointer[jwtAuthSnapshot]

	jwksMu     sync.Mutex
	started    bool
	parentCtx  context.Context
	jwksCancel context.CancelFunc
}

var (
	_ spiauth.Authenticator        = (*jwtAuthProvider)(nil)
	_ spiauth.TenantDirectory      = (*jwtAuthProvider)(nil)
	_ spiauth.BusinessLineReloader = (*jwtAuthProvider)(nil)
	_ spi.Starter                  = (*jwtAuthProvider)(nil)
	_ spi.Closer                   = (*jwtAuthProvider)(nil)
)

func jwtAuthFactory(ctx context.Context, raw spi.RawConfig, opts spiauth.BuildOptions) (spiauth.Result, error) {
	var cfg AuthConfig
	if err := raw.Decode(&cfg); err != nil {
		return spiauth.Result{}, err
	}
	audience := strings.TrimSpace(cfg.Audience)
	if audience == "" {
		audience = "yanshi"
	}
	if opts.BusinessLines == nil {
		return spiauth.Result{}, errors.New("no business lines in sources.businesslines, run yanshi keygen for a dev key")
	}
	doc, err := opts.BusinessLines.Load(ctx)
	if errors.Is(err, spiconfig.ErrNotFound) {
		return spiauth.Result{}, errors.New("no business lines in sources.businesslines, run yanshi keygen for a dev key")
	}
	if err != nil {
		return spiauth.Result{}, errors.New("cannot load or validate sources.businesslines configuration")
	}
	clk := funcClock{now: opts.Now}
	snap, err := buildJWTSnapshot(ctx, audience, clk, doc, opts.Offline)
	if err != nil {
		return spiauth.Result{}, err
	}
	prov := &jwtAuthProvider{
		audience: audience,
		clk:      clk,
		prod:     opts.Production,
		offline:  opts.Offline,
		logger:   opts.Logger,
	}
	prov.snap.Store(snap)
	return spiauth.Result{
		Authenticator: prov,
		Directory:     prov,
	}, nil
}

func decodeAuthBusinessLines(doc spiconfig.DocumentSnapshot) ([]auth.BusinessLine, error) {
	entries := doc.Entries
	if len(entries) == 0 && len(doc.Single) > 0 {
		entries = map[string][]byte{"businessline.yaml": doc.Single}
	}
	lines, err := auth.LoadEntries(entries)
	if errors.Is(err, auth.ErrIdentityDomain) {
		return nil, fmt.Errorf("sources.businesslines: %w", auth.ErrIdentityDomain)
	}
	if err != nil {
		return nil, errors.New("cannot load or validate sources.businesslines configuration")
	}
	if len(lines) == 0 {
		return nil, errors.New("no business lines in sources.businesslines, run yanshi keygen for a dev key")
	}
	return lines, nil
}

func buildJWTSnapshot(ctx context.Context, audience string, clk clock.Clock, doc spiconfig.DocumentSnapshot, offline bool) (*jwtAuthSnapshot, error) {
	lines, err := decodeAuthBusinessLines(doc)
	if err != nil {
		return nil, err
	}
	jwtVerifier, err := auth.NewJWT(audience, clk, lines...)
	if err != nil {
		return nil, errors.New("cannot load or validate sources.businesslines configuration")
	}
	if !offline && jwtVerifier.HasJWKS() {
		rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		rerr := jwtVerifier.RefreshJWKS(rctx)
		cancel()
		if rerr != nil {
			return nil, errors.New("initial JWKS refresh failed for sources.businesslines")
		}
	}
	clientAccess, err := auth.NewClientAccess(lines)
	if err != nil {
		return nil, err
	}
	policies := make(map[string]spiauth.TenantPolicy, len(lines))
	fps := make(map[string]string, len(lines))
	for _, bl := range lines {
		policies[bl.Name] = spiauth.TenantPolicy{
			BusinessLine:             bl.Name,
			IdentityDomain:           bl.IdentityDomain,
			Known:                    true,
			AllowClientSessionCreate: !bl.SessionCreationServiceOnly,
			ClientAllowedRoutes:      bl.ClientRoutes.Allow,
		}
		fps[bl.Name] = jwtBusinessLineFingerprint(bl)
	}
	return &jwtAuthSnapshot{
		jwt:          jwtVerifier,
		clientAccess: clientAccess,
		policies:     policies,
		fingerprints: fps,
	}, nil
}

func jwtBusinessLineFingerprint(bl auth.BusinessLine) string {
	type fpPayload struct {
		Name                       string
		Issuer                     string
		IdentityDomain             string
		Keys                       []auth.Key
		JWKSURL                    string
		MaxTTL                     int64
		SessionCreationServiceOnly bool
		ClientRoutes               auth.ClientRouteSettings
	}
	b, _ := json.Marshal(fpPayload{
		Name:                       bl.Name,
		Issuer:                     bl.Issuer,
		IdentityDomain:             bl.IdentityDomain,
		Keys:                       bl.Keys,
		JWKSURL:                    bl.JWKSURL,
		MaxTTL:                     int64(bl.MaxTTL),
		SessionCreationServiceOnly: bl.SessionCreationServiceOnly,
		ClientRoutes:               bl.ClientRoutes,
	})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func (p *jwtAuthProvider) Verify(ctx context.Context, token string) (spiauth.Principal, error) {
	s := p.snap.Load()
	if s == nil || s.jwt == nil {
		return spiauth.Principal{}, spiauth.ErrUnauthenticated
	}
	kp, err := s.jwt.Verify(ctx, token)
	if err != nil {
		return spiauth.Principal{}, spiauth.ErrUnauthenticated
	}
	return auth.PrincipalToSPI(kp), nil
}

func (p *jwtAuthProvider) Lookup(businessLine string) (spiauth.TenantPolicy, bool) {
	s := p.snap.Load()
	if s == nil {
		return spiauth.TenantPolicy{}, false
	}
	tp, ok := s.policies[businessLine]
	return tp, ok
}

func (p *jwtAuthProvider) AllowsSessionCreation(principal spiauth.Principal) bool {
	s := p.snap.Load()
	if s == nil || s.clientAccess == nil {
		return true
	}
	kp, err := auth.PrincipalFromSPI(principal, p.prod)
	if err != nil {
		return false
	}
	return s.clientAccess.AllowsSessionCreation(kp)
}

func (p *jwtAuthProvider) AllowsRoute(principal spiauth.Principal, routeGroup string) bool {
	s := p.snap.Load()
	if s == nil || s.clientAccess == nil {
		return true
	}
	kp, err := auth.PrincipalFromSPI(principal, p.prod)
	if err != nil {
		return false
	}
	return s.clientAccess.AllowsRoute(kp, routeGroup)
}

func (p *jwtAuthProvider) ReloadBusinessLines(ctx context.Context, doc spiconfig.DocumentSnapshot) (map[string]bool, error) {
	next, err := buildJWTSnapshot(ctx, p.audience, p.clk, doc, p.offline)
	if err != nil {
		return nil, err
	}
	prev := p.snap.Swap(next)
	changed := make(map[string]bool)
	if prev != nil {
		for bl, fp := range next.fingerprints {
			if oldFP, ok := prev.fingerprints[bl]; !ok || oldFP != fp {
				changed[bl] = true
			}
		}
		for oldBL := range prev.fingerprints {
			if _, ok := next.fingerprints[oldBL]; !ok {
				changed[oldBL] = true
			}
		}
	}
	p.jwksMu.Lock()
	if p.started {
		p.restartJWKSLocked(next.jwt)
	}
	p.jwksMu.Unlock()
	return changed, nil
}

func (p *jwtAuthProvider) Start(ctx context.Context) error {
	p.jwksMu.Lock()
	defer p.jwksMu.Unlock()
	p.started = true
	p.parentCtx = ctx
	if s := p.snap.Load(); s != nil {
		p.restartJWKSLocked(s.jwt)
	}
	return nil
}

func (p *jwtAuthProvider) Close(context.Context) error {
	p.jwksMu.Lock()
	defer p.jwksMu.Unlock()
	p.started = false
	if p.jwksCancel != nil {
		p.jwksCancel()
		p.jwksCancel = nil
	}
	return nil
}

func (p *jwtAuthProvider) restartJWKSLocked(jv *auth.JWT) {
	if p.jwksCancel != nil {
		p.jwksCancel()
		p.jwksCancel = nil
	}
	if p.offline || jv == nil || !jv.HasJWKS() {
		return
	}
	parent := p.parentCtx
	if parent == nil {
		parent = context.Background()
	}
	var jctx context.Context
	jctx, p.jwksCancel = context.WithCancel(parent)
	jv.StartJWKSRefresh(jctx, auth.DefaultJWKSInterval, func(err error) {
		if p.logger != nil {
			p.logger.Warn("business line jwks refresh failed", "err_code", tracing.ErrorCode(err))
		}
	})
}

// --- Built-in KMS factories (dev-ephemeral, pem-files) ---

func devEphemeralKMSFactory(context.Context, spi.RawConfig, spikms.BuildOptions) (spikms.KeyManager, error) {
	return nil, nil
}

func pemFilesKMSFactory(_ context.Context, raw spi.RawConfig, opts spikms.BuildOptions) (spikms.KeyManager, error) {
	var kc PEMKMSConfig
	if err := raw.Decode(&kc); err != nil {
		return nil, err
	}
	rootDir := strings.TrimSpace(kc.Dir)
	if rootDir == "" {
		return nil, nil
	}
	if !opts.Roles[spi.RoleGateway] && !opts.Roles[spi.RoleWorker] {
		return nil, nil
	}
	resolveSubdir := func(name string) (string, error) {
		sub := filepath.Join(rootDir, name)
		info, err := os.Stat(sub) //nolint:gosec // G703: operator-configured key directory
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return "", nil
			}
			return "", fmt.Errorf("cannot access kms %s key directory", name)
		}
		if !info.IsDir() {
			return "", fmt.Errorf("kms %s path is not a directory", name)
		}
		return sub, nil
	}
	stepDir, err := resolveSubdir("step")
	if err != nil {
		return nil, err
	}
	approvalDir, err := resolveSubdir("approval")
	if err != nil {
		return nil, err
	}
	executionDir, err := resolveSubdir("execution")
	if err != nil {
		return nil, err
	}
	clk := funcClock{now: opts.Now}
	keys, err := loadRoleKeys(stepDir, approvalDir, executionDir, opts.Roles[spi.RoleGateway], opts.Roles[spi.RoleWorker], clk)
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

func isSafeSecretName(name string) bool {
	if name == "" || name == "." || name == ".." {
		return false
	}
	return !strings.ContainsAny(name, ":/\\")
}

func (s *fileEnvSecretStore) Resolve(_ context.Context, ref string) ([]byte, error) {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return nil, spisecrets.ErrInvalid
	}
	if envName, ok := strings.CutPrefix(ref, "env:"); ok {
		envName = strings.TrimSpace(envName)
		if envName == "" {
			return nil, spisecrets.ErrInvalid
		}
		v, exists := os.LookupEnv(envName)
		if !exists || strings.TrimSpace(v) == "" {
			return nil, spisecrets.ErrNotFound
		}
		return []byte(v), nil
	}
	if filePath, ok := strings.CutPrefix(ref, "file:"); ok {
		filePath = strings.TrimSpace(filePath)
		if filePath == "" {
			return nil, spisecrets.ErrInvalid
		}
		b, err := os.ReadFile(filepath.Clean(filePath)) //nolint:gosec // G703: operator-configured secret path
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil, spisecrets.ErrNotFound
			}
			return nil, spisecrets.ErrInvalid
		}
		return b, nil
	}
	name := ref
	if stripped, ok := strings.CutPrefix(ref, "secret:"); ok {
		name = strings.TrimSpace(stripped)
	} else if strings.ContainsRune(ref, ':') {
		return nil, spisecrets.ErrInvalid
	}
	if !isSafeSecretName(name) {
		return nil, spisecrets.ErrInvalid
	}
	if dir := strings.TrimSpace(s.cfg.Dir); dir != "" {
		b, err := os.ReadFile(filepath.Join(filepath.Clean(dir), name)) //nolint:gosec // G703: operator-configured secret directory
		if err == nil {
			return b, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return nil, spisecrets.ErrInvalid
		}
	}
	if v, exists := os.LookupEnv(name); exists && strings.TrimSpace(v) != "" {
		return []byte(v), nil
	}
	return nil, spisecrets.ErrNotFound
}

func (s *fileEnvSecretStore) SessionKeySecret(ctx context.Context) ([]byte, error) {
	if ref := strings.TrimSpace(s.cfg.SessionKey); ref != "" {
		secret, err := s.Resolve(ctx, ref)
		if err != nil {
			return nil, errors.New("cannot resolve secrets.session_key")
		}
		if len(secret) < 32 {
			return nil, errors.New("session key secret must contain at least 32 bytes")
		}
		return secret, nil
	}
	secret, err := s.Resolve(ctx, "env:YANSHI_SESSION_KEY_SECRET")
	if errors.Is(err, spisecrets.ErrNotFound) && strings.TrimSpace(s.cfg.Dir) != "" {
		secret, err = s.Resolve(ctx, "session_key")
	}
	if err != nil && !errors.Is(err, spisecrets.ErrNotFound) {
		return nil, errors.New("cannot resolve session key secret")
	}
	if len(secret) != 0 && len(secret) < 32 {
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

func (s *fileEnvSecretStore) OutboxKeys(ctx context.Context) (spisecrets.OutboxKeyRing, error) {
	var data []byte
	var err error
	switch {
	case strings.TrimSpace(s.cfg.OutboxKeys) != "":
		data, err = s.Resolve(ctx, s.cfg.OutboxKeys)
		if err != nil {
			return spisecrets.OutboxKeyRing{}, errors.New("cannot resolve secrets.outbox_keys")
		}
	case strings.TrimSpace(os.Getenv("YANSHI_OUTBOX_KEYS_FILE")) != "":
		data, err = s.Resolve(ctx, "file:"+strings.TrimSpace(os.Getenv("YANSHI_OUTBOX_KEYS_FILE")))
		if err != nil {
			return spisecrets.OutboxKeyRing{}, errors.New("cannot read YANSHI_OUTBOX_KEYS_FILE")
		}
	case strings.TrimSpace(os.Getenv("YANSHI_OUTBOX_KEYS")) != "":
		data, err = s.Resolve(ctx, "file:"+strings.TrimSpace(os.Getenv("YANSHI_OUTBOX_KEYS")))
		if err != nil {
			return spisecrets.OutboxKeyRing{}, errors.New("cannot read YANSHI_OUTBOX_KEYS")
		}
	case strings.TrimSpace(s.cfg.Dir) != "":
		data, err = s.Resolve(ctx, "outbox_keys")
		if errors.Is(err, spisecrets.ErrNotFound) {
			return spisecrets.OutboxKeyRing{}, nil
		}
		if err != nil {
			return spisecrets.OutboxKeyRing{}, errors.New("cannot read outbox_keys from secrets.dir")
		}
	default:
		return spisecrets.OutboxKeyRing{}, nil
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
	return rl, nil
}
