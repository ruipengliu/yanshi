package server

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/ruipengliu/yanshi/internal/extensions/httpadapter"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/cliflags"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi"
	spiblob "github.com/ruipengliu/yanshi/spi/blob"
	spistorage "github.com/ruipengliu/yanshi/spi/storage"
)

const defaultDoctorTimeout = 10 * time.Second

// DoctorOptions configures `yanshi doctor` execution.
type DoctorOptions struct {
	// Offline skips live storage, blob, JWKS, and adapter endpoint probes,
	// validating only local YAML, preflight invariants, catalogs, and keys.
	Offline bool
	// Timeout bounds all live network and storage probes (defaults to 10s).
	Timeout time.Duration
}

// DoctorCheck represents a single zero-PII diagnostic result.
type DoctorCheck struct {
	Name    string `json:"name"`
	Status  string `json:"status"`
	Summary string `json:"summary"`
	Hint    string `json:"hint,omitempty"`
}

// DoctorReport aggregates all diagnostic checks performed by App.DoctorConfig.
type DoctorReport struct {
	Profile    string        `json:"profile"`
	Production bool          `json:"production"`
	Roles      []string      `json:"roles"`
	Offline    bool          `json:"offline"`
	OK         bool          `json:"ok"`
	Passed     int           `json:"passed"`
	Warnings   int           `json:"warnings"`
	Failed     int           `json:"failed"`
	Skipped    int           `json:"skipped"`
	Checks     []DoctorCheck `json:"checks"`
}

func (r *DoctorReport) add(check DoctorCheck) {
	switch check.Status {
	case spistorage.DiagnosticPass:
		r.Passed++
	case spistorage.DiagnosticWarn:
		r.Warnings++
	case spistorage.DiagnosticFail:
		r.Failed++
	default:
		check.Status = spistorage.DiagnosticSkip
		r.Skipped++
	}
	r.Checks = append(r.Checks, check)
	r.OK = r.Failed == 0
}

// Doctor runs read-only configuration, security, storage, blob, and adapter self-checks.
func (a *App) Doctor(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("doctor", flag.ContinueOnError)
	configPath := cliflags.PrivateString(fs, "config", os.Getenv("YANSHI_CONFIG"), "YAML v1 配置文件路径（留空则检查默认 local Profile）")
	profile := fs.String("profile", "", "覆盖配置中的部署 Profile")
	rolesFlag := fs.String("roles", "", "覆盖待检查的角色，逗号分隔（gateway,worker,janitor 或 all）")
	offline := fs.Bool("offline", false, "仅执行本地静态、目录与密钥检查，跳过数据库/对象存储/远端探测")
	timeout := fs.Duration("timeout", defaultDoctorTimeout, "单次在线诊断总超时时间")
	asJSON := fs.Bool("json", false, "以 JSON 格式输出结构化诊断报告")
	if err := parseFlags(fs, args, a.stdout, a.stderr); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("%w: doctor accepts flags only", ErrInvalidFlags)
	}
	if *timeout <= 0 {
		return fmt.Errorf("%w: -timeout must be positive", ErrInvalidFlags)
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
	runCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	report := a.DoctorConfig(runCtx, cfg, DoctorOptions{
		Offline: *offline,
		Timeout: *timeout,
	})
	if err := writeDoctorReport(a.stdout, report, *asJSON); err != nil {
		return err
	}
	if !report.OK {
		return fmt.Errorf("doctor: %d check(s) failed", report.Failed)
	}
	return nil
}

// DoctorConfig executes non-destructive diagnostics against a resolved YAML v1 Config.
// It never opens listening sockets, applies database migrations, mutates blobs, or
// leaves background goroutines running.
func (a *App) DoctorConfig(ctx context.Context, cfg *Config, opts DoctorOptions) DoctorReport {
	report := DoctorReport{
		Offline: opts.Offline,
		OK:      true,
	}
	if cfg == nil || a == nil || a.reg == nil {
		report.add(DoctorCheck{
			Name:    "config.preflight",
			Status:  spistorage.DiagnosticFail,
			Summary: "server config and registry are required",
		})
		return report
	}

	report.Profile = cfg.Profile
	report.Production = cfg.IsProduction()
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = defaultDoctorTimeout
	}
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	roles, roleErr := ParseRoleSet(cfg.Roles)
	if roleErr == nil {
		roleNames := make([]string, 0, len(roles))
		for r := range roles {
			roleNames = append(roleNames, string(r))
		}
		slices.Sort(roleNames)
		report.Roles = roleNames
	}

	// 1. Fail-closed Preflight invariants.
	if _, err := Preflight(cfg, a.reg); err != nil {
		report.add(DoctorCheck{
			Name:    "config.preflight",
			Status:  spistorage.DiagnosticFail,
			Summary: err.Error(),
		})
		return report
	}
	report.add(DoctorCheck{
		Name:    "config.preflight",
		Status:  spistorage.DiagnosticPass,
		Summary: fmt.Sprintf("profile=%s production=%t roles=%s", cfg.Profile, cfg.IsProduction(), strings.Join(report.Roles, ",")),
	})

	logger := slog.New(slog.DiscardHandler)
	prod := spi.ProductionMode(cfg.IsProduction())
	clk := clock.Real{}
	mgr := &LifecycleManager{}
	defer func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()
		_ = mgr.CloseAll(shutdownCtx)
	}()

	// 2. Catalog sources (targets, businesslines, adapter_catalog).
	cs, err := openCatalogSources(probeCtx, cfg, a.reg)
	if err != nil {
		report.add(DoctorCheck{
			Name:    "sources.catalog",
			Status:  spistorage.DiagnosticFail,
			Summary: err.Error(),
		})
		return report
	}
	targets, _, targetsErr := cs.loadTargets(probeCtx)
	lines, linesErr := cs.loadBusinessLines(probeCtx)
	switch {
	case targetsErr != nil:
		report.add(DoctorCheck{
			Name:    "sources.catalog",
			Status:  spistorage.DiagnosticFail,
			Summary: targetsErr.Error(),
		})
	case linesErr != nil:
		report.add(DoctorCheck{
			Name:    "sources.catalog",
			Status:  spistorage.DiagnosticFail,
			Summary: linesErr.Error(),
		})
	default:
		report.add(DoctorCheck{
			Name:    "sources.catalog",
			Status:  spistorage.DiagnosticPass,
			Summary: fmt.Sprintf("targets=%d businesslines=%d", len(targets.List("")), len(lines)),
		})
	}

	// 3. Gateway secrets & outbox signing key ring.
	if _, _, err := loadGatewaySecrets(probeCtx, a.reg, cfg, roles, logger); err != nil {
		report.add(DoctorCheck{
			Name:    "security.secrets",
			Status:  spistorage.DiagnosticFail,
			Summary: err.Error(),
		})
	} else {
		report.add(DoctorCheck{
			Name:    "security.secrets",
			Status:  spistorage.DiagnosticPass,
			Summary: fmt.Sprintf("provider=%s verified", cfg.Strategies.Secrets.Provider),
		})
	}

	// 4. KMS keys & target/adapter signing coverage.
	kernelKeys, kmsErr := loadRoleKeysFromKMS(probeCtx, a.reg, cfg.Strategies.KMS, roles, prod, clk)
	var extRegs []wiring.AdapterRegistration
	var extClients map[string]*httpadapter.Client
	if kmsErr != nil {
		report.add(DoctorCheck{
			Name:    "security.kms",
			Status:  spistorage.DiagnosticFail,
			Summary: kmsErr.Error(),
		})
	} else if targetsErr == nil {
		if err := validateTargetsAgainstKeys(cfg, roles, targets, kernelKeys); err != nil {
			report.add(DoctorCheck{
				Name:    "security.kms",
				Status:  spistorage.DiagnosticFail,
				Summary: err.Error(),
			})
		} else {
			opts := wiring.Options{Security: wiring.SecurityOptions{KernelKeys: kernelKeys}}
			var adapterErr error
			extRegs, extClients, adapterErr = configureAdapterCatalog(probeCtx, cfg, roles, cs, &opts)
			if adapterErr != nil {
				report.add(DoctorCheck{
					Name:    "security.kms",
					Status:  spistorage.DiagnosticFail,
					Summary: adapterErr.Error(),
				})
			} else {
				report.add(DoctorCheck{
					Name:    "security.kms",
					Status:  spistorage.DiagnosticPass,
					Summary: fmt.Sprintf("provider=%s keys verified", cfg.Strategies.KMS.Provider),
				})
			}
		}
	}

	// 5. Auth strategy & optional JWKS probe.
	if linesErr == nil {
		report.add(a.diagnoseAuth(probeCtx, cfg, prod, clk, lines, mgr, logger, opts.Offline))
	}

	// 6. External policy evaluator construction.
	if eval, err := buildPolicyEvaluator(probeCtx, a.reg, cfg.Strategies.Policy, prod, clk, logger); err != nil {
		report.add(DoctorCheck{
			Name:    "policy.evaluator",
			Status:  spistorage.DiagnosticFail,
			Summary: err.Error(),
		})
	} else {
		mgr.Register("policy", eval)
		prov := cfg.Strategies.Policy.Provider
		if prov == "" {
			prov = "none"
		}
		report.add(DoctorCheck{
			Name:    "policy.evaluator",
			Status:  spistorage.DiagnosticPass,
			Summary: fmt.Sprintf("provider=%s ready", prov),
		})
	}

	// 7. Observability strategies (logging, tracing, metrics).
	if _, err := buildLogger(probeCtx, a.reg, io.Discard, cfg.Strategies.Observability.Logging); err != nil {
		report.add(DoctorCheck{
			Name:    "observability.strategies",
			Status:  spistorage.DiagnosticFail,
			Summary: err.Error(),
		})
	} else {
		obsOpts := wiring.Options{}
		if _, err := prepareObservabilityStrategies(probeCtx, a.reg, cfg, roles, prod, &obsOpts, mgr, logger); err != nil {
			report.add(DoctorCheck{
				Name:    "observability.strategies",
				Status:  spistorage.DiagnosticFail,
				Summary: err.Error(),
			})
		} else {
			report.add(DoctorCheck{
				Name:   "observability.strategies",
				Status: spistorage.DiagnosticPass,
				Summary: fmt.Sprintf("logging=%s tracing=%s metrics=%s",
					cfg.Strategies.Observability.Logging.Provider,
					cfg.Strategies.Observability.Tracing.Provider,
					cfg.Strategies.Observability.Metrics.Provider),
			})
		}
	}

	// 8. Blob storage configuration and optional live probe.
	report.add(a.diagnoseBlob(probeCtx, cfg, mgr, logger, opts.Offline))

	// 9. Storage backend live readiness, durability, migrations, archive ledger, and outbox.
	storageChecks := a.diagnoseStorage(probeCtx, cfg, roles, clk, logger, opts.Offline)
	for _, check := range storageChecks {
		report.add(check)
	}
	if linesErr == nil && roles[spi.RoleJanitor] && hasArchiveRetention(lines) {
		hasBlob := strings.TrimSpace(cfg.Strategies.Blob.Provider) != ""
		hasStorageArchive := true
		for _, chk := range storageChecks {
			if strings.Contains(chk.Name, "archive") && chk.Status == spistorage.DiagnosticSkip {
				hasStorageArchive = false
			}
		}
		if err := validateArchiveRetention(roles, lines, hasBlob && hasStorageArchive, prod); err != nil {
			report.add(DoctorCheck{
				Name:    "retention.archive",
				Status:  spistorage.DiagnosticFail,
				Summary: err.Error(),
				Hint:    "configure a storage backend with archive support and a durable blob store",
			})
		} else if !hasBlob || !hasStorageArchive {
			report.add(DoctorCheck{
				Name:    "retention.archive",
				Status:  spistorage.DiagnosticWarn,
				Summary: "archive retention configured without archive/blob support",
			})
		} else {
			report.add(DoctorCheck{
				Name:    "retention.archive",
				Status:  spistorage.DiagnosticPass,
				Summary: "archive retention policy verified",
			})
		}
	}

	// 10. External effect adapter descriptor verification (worker role + live mode).
	if roles[spi.RoleWorker] && len(cfg.Strategies.Adapters.Endpoints) > 0 {
		report.add(diagnoseExternalAdapters(probeCtx, extRegs, extClients, opts.Offline))
	}

	return report
}

func (a *App) diagnoseAuth(
	ctx context.Context,
	cfg *Config,
	prod spi.ProductionMode,
	clk clock.Clock,
	lines []auth.BusinessLine,
	mgr *LifecycleManager,
	logger *slog.Logger,
	offline bool,
) DoctorCheck {
	prov := cfg.Strategies.Auth.Provider
	// 离线模式对内置 JWT 仅校验本地业务线与密钥配置，不发起远端 JWKS 网络请求。
	if offline && prov == "jwt" {
		if _, registered := a.reg.AuthFactory(prov); !registered {
			_, _, jwtVerifier, _, err := buildAuthenticator(cfg, lines, clk)
			if err != nil {
				return DoctorCheck{Name: "security.auth", Status: spistorage.DiagnosticFail, Summary: err.Error()}
			}
			if _, err := auth.NewClientAccess(lines); err != nil {
				return DoctorCheck{Name: "security.auth", Status: spistorage.DiagnosticFail, Summary: err.Error()}
			}
			summary := "provider=jwt local verification ok"
			if jwtVerifier != nil && jwtVerifier.HasJWKS() {
				summary = "provider=jwt local verification ok (jwks fetch skipped in -offline)"
			}
			return DoctorCheck{Name: "security.auth", Status: spistorage.DiagnosticPass, Summary: summary}
		}
	}
	if _, _, _, _, _, err := prepareAuthStrategy(ctx, a.reg, cfg, prod, clk, lines, mgr, logger); err != nil {
		return DoctorCheck{Name: "security.auth", Status: spistorage.DiagnosticFail, Summary: err.Error()}
	}
	return DoctorCheck{
		Name:    "security.auth",
		Status:  spistorage.DiagnosticPass,
		Summary: fmt.Sprintf("provider=%s verified", prov),
	}
}

func (a *App) diagnoseBlob(ctx context.Context, cfg *Config, mgr *LifecycleManager, logger *slog.Logger, offline bool) DoctorCheck {
	blobs, err := openArtifacts(ctx, a.reg, cfg, logger)
	if err != nil {
		return DoctorCheck{
			Name:    "blob.store",
			Status:  spistorage.DiagnosticFail,
			Summary: err.Error(),
		}
	}
	mgr.Register("blob", blobs)
	prov := cfg.Strategies.Blob.Provider
	if offline {
		return DoctorCheck{
			Name:    "blob.store",
			Status:  spistorage.DiagnosticPass,
			Summary: fmt.Sprintf("provider=%s configured (live probe skipped in -offline)", prov),
		}
	}
	prober, ok := blobs.(spiblob.Prober)
	if !ok {
		return DoctorCheck{
			Name:    "blob.store",
			Status:  spistorage.DiagnosticPass,
			Summary: fmt.Sprintf("provider=%s configured (provider has no read-only probe)", prov),
		}
	}
	if err := prober.Probe(ctx); err != nil {
		return DoctorCheck{
			Name:    "blob.store",
			Status:  spistorage.DiagnosticFail,
			Summary: fmt.Sprintf("provider=%s probe failed: %v", prov, err),
			Hint:    "verify blob endpoint TLS, credentials, and bucket/directory accessibility",
		}
	}
	return DoctorCheck{
		Name:    "blob.store",
		Status:  spistorage.DiagnosticPass,
		Summary: fmt.Sprintf("provider=%s reachable", prov),
	}
}

func (a *App) diagnoseStorage(ctx context.Context, cfg *Config, roles map[spi.Role]bool, clk clock.Clock, logger *slog.Logger, offline bool) []DoctorCheck {
	prov := cfg.Strategies.Storage.Provider
	if offline {
		return []DoctorCheck{{
			Name:    "storage.backend",
			Status:  spistorage.DiagnosticSkip,
			Summary: fmt.Sprintf("provider=%s live storage checks skipped (-offline)", prov),
		}}
	}
	provider, ok := a.reg.StorageProvider(prov)
	if !ok {
		return []DoctorCheck{{
			Name:    "storage.backend",
			Status:  spistorage.DiagnosticFail,
			Summary: fmt.Sprintf("unknown strategies.storage provider %q", prov),
		}}
	}
	if diag, ok := provider.(spistorage.Diagnoser); ok {
		items := diag.Diagnose(ctx, cfg.Strategies.Storage.Config.AsRawConfig(), spistorage.OpenOptions{
			Logger:     logger,
			Now:        clk.Now,
			Production: spi.ProductionMode(cfg.IsProduction()),
		})
		out := make([]DoctorCheck, 0, len(items))
		for _, item := range items {
			out = append(out, DoctorCheck{
				Name:    item.Name,
				Status:  item.Status,
				Summary: item.Summary,
				Hint:    item.Hint,
			})
		}
		return out
	}

	// 回退路径：对未实现 Diagnoser 的第三方存储驱动使用 Open + CheckHealth。
	rt, cleanup, err := openRuntimeStorage(ctx, a.reg, cfg, roles, clk, logger)
	if err != nil {
		return []DoctorCheck{{
			Name:    "storage.backend",
			Status:  spistorage.DiagnosticFail,
			Summary: err.Error(),
		}}
	}
	defer cleanup()
	if checker := rt.backend.Health(); checker != nil {
		rep := checker.CheckHealth(ctx, roles)
		if !rep.Ready {
			msg := "storage backend not ready"
			if rep.Err != nil {
				msg = safeReadinessMessage(rep.Err)
			}
			return []DoctorCheck{{
				Name:    "storage.backend",
				Status:  spistorage.DiagnosticFail,
				Summary: msg,
			}}
		}
	}
	return []DoctorCheck{{
		Name:    "storage.backend",
		Status:  spistorage.DiagnosticPass,
		Summary: fmt.Sprintf("provider=%s ready", prov),
	}}
}

func diagnoseExternalAdapters(ctx context.Context, extRegs []wiring.AdapterRegistration, extClients map[string]*httpadapter.Client, offline bool) DoctorCheck {
	if offline {
		return DoctorCheck{
			Name:    "adapters.endpoints",
			Status:  spistorage.DiagnosticSkip,
			Summary: fmt.Sprintf("%d adapter endpoint(s) skipped (-offline)", len(extClients)),
		}
	}
	byAdapter := make(map[string][]wiring.AdapterRegistration)
	for _, r := range extRegs {
		byAdapter[r.AdapterID] = append(byAdapter[r.AdapterID], r)
	}
	ids := make([]string, 0, len(extClients))
	for id := range extClients {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	checked := 0
	for _, id := range ids {
		regs := byAdapter[id]
		if len(regs) == 0 {
			continue
		}
		descs, err := extClients[id].Descriptors(ctx)
		if err != nil {
			return DoctorCheck{
				Name:    "adapters.endpoints",
				Status:  spistorage.DiagnosticFail,
				Summary: fmt.Sprintf("adapter %q descriptor discovery failed: %v", id, err),
			}
		}
		if err := httpadapter.VerifyCatalog(descs, regs); err != nil {
			return DoctorCheck{
				Name:    "adapters.endpoints",
				Status:  spistorage.DiagnosticFail,
				Summary: fmt.Sprintf("adapter %q catalog verification failed: %v", id, err),
			}
		}
		checked++
	}
	return DoctorCheck{
		Name:    "adapters.endpoints",
		Status:  spistorage.DiagnosticPass,
		Summary: fmt.Sprintf("%d adapter endpoint(s) verified", checked),
	}
}

func writeDoctorReport(out io.Writer, report DoctorReport, asJSON bool) error {
	if out == nil {
		return nil
	}
	if asJSON {
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(report)
	}
	_, err := fmt.Fprintf(out, "yanshi doctor · profile=%s production=%t roles=%s offline=%t\n",
		report.Profile, report.Production, strings.Join(report.Roles, ","), report.Offline)
	if err != nil {
		return err
	}
	for _, c := range report.Checks {
		tag := strings.ToUpper(c.Status)
		if _, err := fmt.Fprintf(out, "  [%-4s] %-32s %s\n", tag, c.Name, c.Summary); err != nil {
			return err
		}
		if c.Hint != "" {
			if _, err := fmt.Fprintf(out, "         hint: %s\n", c.Hint); err != nil {
				return err
			}
		}
	}
	_, err = fmt.Fprintf(out, "summary: %d passed, %d warnings, %d failed, %d skipped\n",
		report.Passed, report.Warnings, report.Failed, report.Skipped)
	return err
}
