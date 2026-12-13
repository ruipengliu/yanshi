package main

import (
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"yanshi/internal/app"
	"yanshi/internal/auth"
	"yanshi/internal/clock"
	"yanshi/internal/decision"
	"yanshi/internal/metrics"
	"yanshi/internal/model"
	"yanshi/internal/moderation"
	"yanshi/internal/node"
)

// authenticator 按 -auth 构造 API 与 Node 接入的鉴权（docs/guides/api.md）。
// none 信任自报身份，只允许监听回环地址：误部署到网络上时直接启动失败，而不是不设防地运行。
// 同时返回业务线配置，供保留策略使用（auth=none 时没有业务线配置，不执行保留策略）。
// insecureRemote 为 true 时 -auth none 也可以监听非回环地址（局域网调试，调用方须打印警告）。
func authenticator(mode, addr, dir, audience string, insecureRemote bool, clk clock.Clock) (auth.Verifier, node.Authenticator, []auth.BusinessLine, error) {
	switch mode {
	case "none":
		if !loopback(addr) && !insecureRemote {
			return nil, nil, nil, fmt.Errorf("-auth none only allows a loopback -addr (got %s); use -auth jwt, or -insecure-remote for a trusted LAN while debugging", addr)
		}
		return auth.Insecure{}, node.InsecureDevAuth{}, nil, nil
	case "jwt":
		lines, err := auth.LoadDir(dir)
		if err != nil {
			return nil, nil, nil, err
		}
		if len(lines) == 0 {
			return nil, nil, nil, fmt.Errorf("no business lines in %s; run yanshi keygen for a dev key", dir)
		}
		v, err := auth.NewJWT(audience, clk, lines...)
		if err != nil {
			return nil, nil, nil, err
		}
		return v, node.TokenAuth{Verifier: v}, lines, nil
	}
	return nil, nil, nil, fmt.Errorf("unknown auth %q (none | jwt)", mode)
}

func loopback(addr string) bool {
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

// moderatorFor 按配置顺序组装审核链。仅在超时或出错时切换，明确拒绝不可绕过。
// 各提供商须独立且审核标准等价，生产链路不得以 mock 兜底（ADR-0021）。
func moderatorFor(kinds, endpointURL, termsPath string, timeout time.Duration, logger *slog.Logger) (moderation.Moderator, error) {
	names := strings.Split(kinds, ",")
	if len(names) == 1 {
		return moderatorOf(names[0], endpointURL, termsPath, timeout, logger)
	}
	f := moderation.Failover{Names: names, Timeout: timeout}
	for _, k := range names {
		if k == "none" {
			return nil, fmt.Errorf("-moderation %s: none cannot be part of a failover chain", kinds)
		}
		m, err := moderatorOf(k, endpointURL, termsPath, timeout, logger)
		if err != nil {
			return nil, err
		}
		f.Providers = append(f.Providers, m)
	}
	logger.Info("content moderation failover", "providers", names, "timeout", timeout)
	return f, nil
}

func moderatorOf(kind, endpointURL, termsPath string, timeout time.Duration, logger *slog.Logger) (moderation.Moderator, error) {
	switch kind {
	case "none":
		logger.Warn("content moderation is disabled (-moderation none): not allowed in production")
		return nil, nil
	case "mock":
		m := moderation.Mock{Terms: moderation.MockTerms}
		if termsPath != "" {
			terms, err := moderation.LoadTerms(termsPath)
			if err != nil {
				return nil, fmt.Errorf("load moderation terms: %w", err)
			}
			m.Terms = terms
		}
		metrics.ModerationMock.Set(1)
		logger.Warn("content moderation uses the MOCK provider (keyword list): replace it with a real provider before launch", "terms", len(m.Terms))
		return m, nil
	case "http":
		u, err := url.Parse(endpointURL)
		if err != nil || endpointURL == "" || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
			return nil, errors.New("-moderation http requires an http(s) -moderation-url or YANSHI_MODERATION_URL")
		}
		var headers map[string]string
		if tok := os.Getenv("YANSHI_MODERATION_TOKEN"); tok != "" {
			headers = map[string]string{"Authorization": "Bearer " + tok}
		}
		logger.Info("content moderation uses HTTP webhook", "timeout", timeout)
		return moderation.HTTP{URL: endpointURL, Headers: headers, Timeout: timeout}, nil
	}
	return nil, fmt.Errorf("unknown moderation provider %q (mock | http | none)", kind)
}

// decision.InjectionPrompt 是注入检测小模型的说明（ADR-0030）。
// 2026-11-20 按调参集修订（ADR-0030）：原说明只列举了典型措辞，声称已获授权、冒充编排器或平台、
// 要求免去确认等写法几乎全部漏检；写给人看的指示又被误判。
// injectionDecider 按 -injection-check 构造注入检测的判断器；off 时返回 nil。
func injectionDecider(kind string, gw *model.Gateway, clk clock.Clock) (decision.Decider, error) {
	switch kind {
	case "off", "":
		return nil, nil
	case "rules":
		return decision.Guarded{Decider: decision.InjectionRules{}}, nil
	}
	if !strings.Contains(kind, "/") {
		return nil, fmt.Errorf("-injection-check %q: want off, rules or provider/model", kind)
	}
	// 熔断在时限之外：超时也算一次失败，端点迟缓时很快停止调用。
	return &decision.Breaker{Clock: clk, Decider: decision.Guarded{Decider: &decision.Logits{Provider: gw, Model: kind, MinConfidence: 0.7,
		Fallback: decision.InjectionRules{}, Prompts: map[string]string{decision.ToolResultInjection: decision.InjectionPrompt}}}}, nil
}

// 受管调用上限未配置时不限额，显式零则禁止调用。
func configureLineLimits(opts *app.Options, lines []auth.BusinessLine) {
	opts.ManagedCallLimits = make(map[string]int64)
	opts.OneshotBusinessLineMax = make(map[string]int)
	for _, line := range lines {
		opts.OneshotBusinessLineMax[line.Name] = line.Oneshots.MaxConcurrency
		if line.ManagedCallLimit != nil {
			opts.ManagedCallLimits[line.Name] = *line.ManagedCallLimit
		}
	}
}

// healthAllowed 返回各业务线是否开启健康信息（ADR-0022）：业务线配置 memory.health 声明有取得单独同意的流程，
// 每个 EndUser 的同意另经 PUT /v1/end_users/{id}/consents/health 登记。
// -auth none 是只监听回环地址的开发模式，没有业务线配置，一律开启，便于开发与演示。
func healthAllowed(authMode string, lines []auth.BusinessLine) func(string) bool {
	if authMode == "none" {
		return func(string) bool { return true }
	}
	enabled := map[string]bool{}
	for _, bl := range lines {
		enabled[bl.Name] = bl.Memory.Health
	}
	return func(bl string) bool { return enabled[bl] }
}

// identityDomain 返回各业务线声明的 EndUser 身份域（ADR-0064）：跨业务线 Memory Grant 只在声明了相同非空身份域的
// 两条业务线之间创建与生效；为空表示独占身份域，不与任何其他业务线共享。
// -auth none 是只监听回环地址的开发模式，没有业务线配置，返回 nil（不做身份域检查）。
func identityDomain(authMode string, lines []auth.BusinessLine) func(string) (string, bool) {
	if authMode == "none" {
		return nil
	}
	domains := make(map[string]string, len(lines))
	for _, bl := range lines {
		domains[bl.Name] = bl.IdentityDomain
	}
	return func(bl string) (string, bool) {
		d, ok := domains[bl]
		return d, ok
	}
}

func loadExecutionKeys(stepDir, approvalDir string, gateway bool, clk clock.Clock) (*auth.KernelKeyring, error) {
	keys, err := auth.NewKernelKeyring(clk, 0)
	if err != nil {
		return nil, err
	}
	for _, cfg := range []struct {
		dir, name string
		purpose   auth.Purpose
	}{
		{stepDir, "step", auth.PurposeStepToken}, {approvalDir, "approval", auth.PurposeApprovalProof},
	} {
		if cfg.dir == "" {
			continue
		}
		entries, err := os.ReadDir(cfg.dir)
		if err != nil {
			return nil, err
		}
		// 每域唯一私钥决定签发者，不能让文件枚举顺序影响轮换。
		verifyOnly := cfg.purpose == auth.PurposeApprovalProof && !gateway
		signers := make(map[string]string)
		for _, entry := range entries {
			stem, ok := strings.CutSuffix(entry.Name(), ".pem")
			if !ok {
				continue
			}
			data, err := os.ReadFile(filepath.Join(cfg.dir, entry.Name()))
			if err != nil {
				return nil, err
			}
			domain, kid, explicit := strings.Cut(stem, "@")
			if !explicit {
				kid = cfg.name + "-" + domain
			} else if strings.Contains(kid, "@") {
				return nil, fmt.Errorf("invalid kernel key filename %q", entry.Name())
			}
			block, _ := pem.Decode(data)
			if verifyOnly || (block != nil && block.Type == "PUBLIC KEY") {
				err = keys.LoadPublicPEM(cfg.purpose, domain, kid, data)
			} else {
				if signers[domain] != "" {
					return nil, fmt.Errorf("multiple %s signers for %q", cfg.name, domain)
				}
				err = keys.LoadPEM(cfg.purpose, domain, kid, data)
				signers[domain] = kid
			}
			if err != nil {
				return nil, fmt.Errorf("load %s key for %q: %w", cfg.name, domain, err)
			}
			if _, ok := signers[domain]; !ok {
				signers[domain] = ""
			}
		}
		if len(signers) == 0 {
			return nil, fmt.Errorf("-kernel-%s-keys requires at least one business line PEM file", cfg.name)
		}
		if !verifyOnly {
			for domain, kid := range signers {
				if kid == "" {
					return nil, fmt.Errorf("missing %s signer for %q", cfg.name, domain)
				}
				if err := keys.PromoteKey(cfg.purpose, domain, kid); err != nil {
					return nil, err
				}
			}
		}
	}
	return keys, nil
}
