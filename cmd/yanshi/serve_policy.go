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

	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
)

// authenticator 按 -auth 构造 API 与 Node 接入的鉴权。
// none 信任自报身份，只允许监听回环地址。
func authenticator(mode, addr, dir, audience string, insecureRemote bool, clk clock.Clock) (auth.Verifier, node.Authenticator, []auth.BusinessLine, error) {
	switch mode {
	case "none":
		if !loopback(addr) && !insecureRemote {
			return nil, nil, nil, errors.New("-auth none requires a loopback -addr, use -auth jwt for remote access")
		}
		return auth.Insecure{}, node.InsecureDevAuth{}, nil, nil
	case "jwt":
		lines, err := auth.LoadDir(dir)
		if errors.Is(err, auth.ErrIdentityDomain) {
			return nil, nil, nil, fmt.Errorf("-businesslines: %w", auth.ErrIdentityDomain)
		}
		if err != nil {
			return nil, nil, nil, errors.New("cannot load or validate -businesslines configuration")
		}
		if len(lines) == 0 {
			return nil, nil, nil, errors.New("no business lines in -businesslines directory, run yanshi keygen for a dev key")
		}
		v, err := auth.NewJWT(audience, clk, lines...)
		if err != nil {
			return nil, nil, nil, errors.New("cannot load or validate -businesslines configuration")
		}
		return v, node.TokenAuth{Verifier: v}, lines, nil
	}
	return nil, nil, nil, errors.New("unknown -auth (none | jwt)")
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

var errUnknownModeration = errors.New("unknown -moderation provider (mock | http | none)")

// moderatorFor 按配置顺序组装审核链。仅在超时或出错时切换，明确拒绝不可绕过。
func moderatorFor(kinds, endpointURLs, termsPath string, timeout time.Duration, logger *slog.Logger) (moderation.Moderator, error) {
	names := splitTrimmed(kinds)
	if len(names) == 0 {
		return nil, errUnknownModeration
	}
	urls := splitTrimmed(endpointURLs)
	httpCount := 0
	for _, k := range names {
		if k == "http" {
			httpCount++
		}
	}
	if httpCount == 1 && len(names) == 1 && len(urls) > 1 {
		f := moderation.Failover{Timeout: timeout}
		for i, u := range urls {
			m, err := httpModerator(u, timeout, logger)
			if err != nil {
				return nil, err
			}
			f.Names = append(f.Names, fmt.Sprintf("http-%d", i+1))
			f.Providers = append(f.Providers, m)
		}
		logger.Info("content moderation failover", "providers", f.Names, "timeout", timeout)
		return f, nil
	}
	if httpCount > 1 && len(urls) > 1 && len(urls) != httpCount {
		return nil, errors.New("-moderation-url count must be 1 or match the number of http providers in -moderation")
	}
	if len(names) == 1 {
		u := ""
		if len(urls) == 1 {
			u = urls[0]
		}
		return moderatorOf(names[0], u, termsPath, timeout, logger)
	}
	f := moderation.Failover{Names: names, Timeout: timeout}
	urlIdx := 0
	for _, k := range names {
		if k == "none" {
			return nil, errors.New("-moderation cannot include none in a failover chain")
		}
		u := ""
		if k == "http" && len(urls) > 0 {
			if len(urls) == 1 {
				u = urls[0]
			} else {
				u = urls[urlIdx]
				urlIdx++
			}
		}
		m, err := moderatorOf(k, u, termsPath, timeout, logger)
		if err != nil {
			return nil, err
		}
		f.Providers = append(f.Providers, m)
	}
	logger.Info("content moderation failover", "providers", names, "timeout", timeout)
	return f, nil
}

func httpModerator(endpointURL string, timeout time.Duration, logger *slog.Logger) (moderation.Moderator, error) {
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
				return nil, errors.New("cannot load -moderation-terms")
			}
			m.Terms = terms
		}
		metrics.ModerationMock.Set(1)
		logger.Warn("content moderation uses the MOCK provider (keyword list): replace it with a real provider before launch", "terms", len(m.Terms))
		return m, nil
	case "http":
		return httpModerator(endpointURL, timeout, logger)
	}
	return nil, errUnknownModeration
}

// configureLineLimits 将业务线级受管调用上限写入纯 L0 wiring.Options。
func configureLineLimits(opts *wiring.Options, lines []auth.BusinessLine) {
	opts.Limits.ManagedCallLimits = make(map[string]int64)
	for _, line := range lines {
		if line.ManagedCallLimit != nil {
			opts.Limits.ManagedCallLimits[line.Name] = *line.ManagedCallLimit
		}
	}
}

// consentEnabled 返回各业务线是否开启某类单独同意校验（-auth none 默认全开以方便本地开发）。
func consentEnabled(authMode string, lines []auth.BusinessLine) func(string, consent.Kind) bool {
	if authMode == "none" {
		return func(string, consent.Kind) bool { return true }
	}
	allowed := make(map[string]map[consent.Kind]bool, len(lines))
	for _, bl := range lines {
		m := make(map[consent.Kind]bool, len(bl.Consents))
		for _, k := range bl.Consents {
			if strings.TrimSpace(k) != "" {
				m[consent.Kind(k)] = true
			}
		}
		allowed[bl.Name] = m
	}
	return func(bl string, kind consent.Kind) bool {
		return allowed[bl][kind]
	}
}

// identityDomain 返回各业务线声明的 EndUser 身份域。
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
			return nil, fmt.Errorf("cannot read -kernel-%s-keys directory", cfg.name)
		}
		signers := make(map[string]string)
		for _, entry := range entries {
			stem, ok := strings.CutSuffix(entry.Name(), ".pem")
			if !ok {
				continue
			}
			data, err := os.ReadFile(filepath.Join(cfg.dir, entry.Name()))
			if err != nil {
				return nil, fmt.Errorf("cannot read a PEM file in -kernel-%s-keys", cfg.name)
			}
			domain, kid, explicit := strings.Cut(stem, "@")
			if !explicit {
				kid = cfg.name + "-" + domain
			} else if strings.Contains(kid, "@") {
				return nil, fmt.Errorf("invalid key filename in -kernel-%s-keys", cfg.name)
			}
			block, _ := pem.Decode(data)
			if cfg.verifyOnly || (block != nil && block.Type == "PUBLIC KEY") {
				err = keys.LoadPublicPEM(cfg.purpose, domain, kid, data)
			} else {
				if signers[domain] != "" {
					return nil, fmt.Errorf("multiple signers for the same domain in -kernel-%s-keys", cfg.name)
				}
				err = keys.LoadPEM(cfg.purpose, domain, kid, data)
				signers[domain] = kid
			}
			if err != nil {
				return nil, fmt.Errorf("invalid PEM or key role in -kernel-%s-keys", cfg.name)
			}
			if _, ok := signers[domain]; !ok {
				signers[domain] = ""
			}
		}
		if len(signers) == 0 {
			return nil, fmt.Errorf("-kernel-%s-keys requires at least one business line PEM file", cfg.name)
		}
		if !cfg.verifyOnly {
			for domain, kid := range signers {
				if kid == "" {
					return nil, fmt.Errorf("missing signer in -kernel-%s-keys", cfg.name)
				}
				if err := keys.PromoteKey(cfg.purpose, domain, kid); err != nil {
					return nil, err
				}
			}
		}
	}
	return keys, nil
}
