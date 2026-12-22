package kernel

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agentview"
	"yanshi/internal/capability"
	"yanshi/internal/decider"
	"yanshi/internal/runtime"
	"yanshi/internal/target"
)

// targetDirectory 将领域中性的 target.Registry 适配给 L0 服务、能力目录与 Worker，
// 使纯 L0 内核完全脱离 internal/agent/agentdef。
type targetDirectory struct {
	reg    target.Registry
	http   *http.Client
	logger *slog.Logger
}

func (d targetDirectory) AllowsAgent(businessLine, name string) bool {
	return d.reg != nil && d.reg.Allows(businessLine, name)
}

func (d targetDirectory) Select(name, version, _ string) (*v1.AgentRef, error) {
	if d.reg == nil {
		return nil, target.ErrNotFound
	}
	for _, t := range d.reg.List("") {
		if t.ID != name {
			continue
		}
		if version != "" {
			if t.Version == version {
				return &v1.AgentRef{Name: t.ID, Version: t.Version}, nil
			}
			continue
		}
		if t.Default {
			return &v1.AgentRef{Name: t.ID, Version: t.Version}, nil
		}
	}
	for _, t := range d.reg.List("") {
		if t.ID == name && (version == "" || t.Version == version) {
			return &v1.AgentRef{Name: t.ID, Version: t.Version}, nil
		}
	}
	return nil, fmt.Errorf("%w: target %s@%s", target.ErrNotFound, name, version)
}

func (d targetDirectory) Replacement(*v1.AgentRef) (*v1.AgentRef, bool) { return nil, false }

func (d targetDirectory) Pinned(ref *v1.AgentRef) (*agentview.Definition, error) {
	t, err := d.lookupByRef(ref)
	if err != nil {
		return nil, err
	}
	return targetToDefinition(t), nil
}

func (d targetDirectory) lookupByRef(ref *v1.AgentRef) (*target.Target, error) {
	if d.reg == nil || ref == nil || ref.GetName() == "" {
		return nil, target.ErrNotFound
	}
	for _, t := range d.reg.List("") {
		if t.ID == ref.GetName() && (ref.GetVersion() == "" || t.Version == ref.GetVersion()) {
			return t, nil
		}
	}
	return nil, fmt.Errorf("%w: %s@%s", target.ErrNotFound, ref.GetName(), ref.GetVersion())
}

func (d targetDirectory) resolve(businessLine string, ref *v1.AgentRef) (*target.Target, error) {
	if d.reg == nil || ref == nil {
		return nil, target.ErrNotFound
	}
	return d.reg.Resolve(businessLine, ref.GetName(), ref.GetVersion())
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

func (d targetDirectory) allowedRealtimeModels(ref *v1.AgentRef) []string {
	t, err := d.lookupByRef(ref)
	if err != nil || t == nil {
		return nil
	}
	return slices.Clone(t.AllowedRealtimeModels)
}

func (d targetDirectory) ExecutionLoop(businessLine, name string) (runtime.ExecutionLoop, bool, error) {
	if d.reg == nil {
		return nil, false, nil
	}
	t, err := d.reg.Resolve(businessLine, name, "")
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
		profile.Mandatory = slices.Clone(t.RequiredMandatoryKinds)
	}
	return &targetLoopClient{
		target: t,
		client: decider.Client{
			URL:           t.Decider.URL,
			NegotiatePath: t.Decider.NegotiatePath,
			DecidePath:    t.Decider.DecidePath,
			Headers:       maps.Clone(t.Decider.Headers),
			HTTP:          d.http,
			Profile:       profile,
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

func targetToDefinition(t *target.Target) *agentview.Definition {
	def := &agentview.Definition{
		Name:         t.ID,
		Version:      t.Version,
		Capabilities: slices.Clone(t.Capabilities),
		MaxTurns:     int(t.MaxRevisions),
		Delegation: agentview.DelegationConfig{
			Timeout:         t.Delegation.Timeout,
			MaxDepth:        t.Delegation.MaxDepth,
			MaxFanout:       t.Delegation.MaxFanout,
			BackgroundAfter: t.Delegation.BackgroundAfter,
		},
	}
	if t.Decider.URL != "" {
		def.Loop = &agentview.LoopRef{
			Server: t.ID,
			Models: slices.Clone(t.AllowedModels),
		}
	}
	return def
}

type targetLoopClient struct {
	target *target.Target
	client decider.Client
}

func (c *targetLoopClient) Decide(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
	return c.client.HandleDecide(ctx, req)
}

func (c *targetLoopClient) DecideStream(ctx context.Context, req *v1.DecideRequest, onDelta func(decider.DraftDelta)) (*v1.Proposal, error) {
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
