package wiring

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

// defaultTargetHTTPClient 在未显式传入 HTTPClient 时供全部远端执行目标共享 keep-alive 连接池。
var defaultTargetHTTPClient = &http.Client{
	Transport: &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		MaxIdleConns:          256,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	},
	// 禁止自动跟随重定向，防止携带决策签名或内部请求头跳转至未授权目标。
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

// targetDirectory 将领域中性的 target.Registry 适配给 L0 服务、能力目录与 Worker，零业务/agentview 依赖。
type targetDirectory struct {
	reg       target.Registry
	http      *http.Client
	clock     clock.Clock
	logger    *slog.Logger
	mandatory v2.MandatoryValidator
}

func (d targetDirectory) AllowsTarget(businessLine, targetID string) bool {
	return d.reg != nil && d.reg.Allows(businessLine, targetID)
}

func (d targetDirectory) SelectTarget(businessLine, targetID, version string) (*v2.TargetRef, error) {
	if d.reg == nil {
		return nil, target.ErrNotFound
	}
	if version == "" {
		var err error
		version, err = d.reg.DefaultVersion(businessLine, targetID)
		if err != nil {
			return nil, err
		}
	}
	t, err := d.reg.Resolve(businessLine, targetID, version)
	if err != nil {
		return nil, err
	}
	if t.Retired {
		return nil, target.ErrNotFound
	}
	return &v2.TargetRef{TargetId: t.ID, Version: t.Version}, nil
}

func (d targetDirectory) Resolve(businessLine string, ref *v2.TargetRef) (*target.Target, error) {
	if d.reg == nil || ref == nil {
		return nil, target.ErrNotFound
	}
	return d.reg.Resolve(businessLine, ref.GetTargetId(), ref.GetVersion())
}

func (d targetDirectory) Agents(businessLine, _ string) []capability.AgentInfo {
	if d.reg == nil {
		return nil
	}
	seen := make(map[string]bool)
	var out []capability.AgentInfo
	for _, t := range d.reg.List(businessLine) {
		if seen[t.ID] {
			continue
		}
		seen[t.ID] = true
		out = append(out, capability.AgentInfo{
			Name:        t.ID,
			Description: fmt.Sprintf("Execution target %s (%s)", t.ID, t.Version),
			Timeout:     t.Delegation.Timeout,
		})
	}
	return out
}

func (d targetDirectory) AllowedRealtimeModels(businessLine string, ref *v2.TargetRef) []string {
	if businessLine == "" || d.reg == nil || ref == nil {
		return nil
	}
	t, err := d.reg.Resolve(businessLine, ref.GetTargetId(), ref.GetVersion())
	if err != nil {
		return nil
	}
	return slices.Clone(t.AllowedRealtimeModels)
}

func (d targetDirectory) ExecutionLoop(businessLine, name, version string) (runtime.ExecutionLoop, bool, error) {
	if version == "" {
		return nil, false, fmt.Errorf("%w: target %s/%s requires a pinned version", target.ErrInvalid, businessLine, name)
	}
	if d.reg == nil {
		return nil, false, nil
	}
	t, err := d.reg.Resolve(businessLine, name, version)
	if err != nil {
		return nil, false, nil
	}
	if t.Decider.URL == "" {
		return nil, false, fmt.Errorf("%w: target %s/%s has no decider.url", target.ErrInvalid, businessLine, name)
	}
	tier := t.Decider.GuaranteeTier
	if tier == "" {
		tier = decider.TierL0Mediated
	}
	profile := decider.StandardProfile(tier)
	if len(t.RequiredMandatoryKinds) > 0 {
		if d.mandatory == nil {
			return nil, false, fmt.Errorf("%w: target %s/%s requires a mandatory validator", target.ErrInvalid, businessLine, name)
		}
		profile.Mandatory = slices.Clone(t.RequiredMandatoryKinds)
	}
	httpClient := d.http
	if httpClient == nil {
		httpClient = defaultTargetHTTPClient
	}
	var headers map[string]string
	if len(t.Decider.Headers) > 0 {
		headers = maps.Clone(t.Decider.Headers)
	}
	return &targetLoopClient{
		target: t,
		client: decider.Client{
			URL:           t.Decider.URL,
			NegotiatePath: t.Decider.NegotiatePath,
			DecidePath:    t.Decider.DecidePath,
			Headers:       headers,
			HTTP:          httpClient,
			Profile:       profile,
			Mandatory:     d.mandatory,
			Clock:         d.clock,
			Audit: func(ctx context.Context, a decider.Audit) {
				if d.logger != nil {
					d.logger.InfoContext(ctx, "kernel remote execution decision",
						"business_line", t.BusinessLine, "target", t.ID, "version", t.Version,
						"session", a.SessionID, "execution", a.ExecID,
						"guarantee_tier", a.GuaranteeTier, decider.UnmanagedEffects, a.UnmanagedSideEffectsPossible)
				}
			},
		},
	}, true, nil
}

type targetLoopClient struct {
	target *target.Target
	client decider.Client
}

func (c *targetLoopClient) Decide(ctx context.Context, req *v2.DecideRequest) (*v2.Proposal, error) {
	return c.client.HandleDecide(ctx, req)
}

func (c *targetLoopClient) DecideStream(ctx context.Context, req *v2.DecideRequest, onDelta func(decider.DraftDelta)) (*v2.Proposal, error) {
	return c.client.HandleDecideStream(ctx, req, onDelta)
}

func (c *targetLoopClient) Timeout() time.Duration {
	return c.target.Decider.Timeout
}

func (c *targetLoopClient) MaxBarrierRetries() int {
	if c.target.Decider.MaxBarrierRetries <= 0 {
		return 3
	}
	return c.target.Decider.MaxBarrierRetries
}

func (c *targetLoopClient) Debounce() time.Duration {
	return c.target.Decider.Debounce
}
