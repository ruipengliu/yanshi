package app

import (
	"context"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/callorch"
	"yanshi/internal/agent/oneshot"
	"yanshi/internal/agent/readaloud"
	"yanshi/internal/agent/stdloop"
	"yanshi/internal/call"
	"yanshi/internal/call/calltask"
	"yanshi/internal/modelgw"
	"yanshi/internal/oneshotapi"
	"yanshi/internal/session"
	"yanshi/internal/speech"
)

func (c *Core) initModelGateway() {
	stores, opts := &c.Stores, &c.opts
	c.ModelGateway = &modelgw.Gateway{
		Model: opts.Model, Speech: opts.Speech, ASRModel: opts.ASRModel, TTSModel: opts.TTSModel, Realtime: opts.Realtime,
		Clock: opts.Clock, IDs: opts.IDs("use"), Meter: opts.Meter, Quotas: opts.Quotas,
		Deletions: stores.Deletions, RemoteMax: opts.LoopModelMax, Streams: stores.ModelStreams,
	}
	// 启用故障注入时，空的审核后端也可能被包装为非 nil；新合成入口仍须拒绝。
	if opts.Moderator != nil {
		c.ModelGateway.Moderator = c.Service.Moderator
	}
	orchestrator := opts.CallOrchestrator
	if orchestrator == nil {
		orchestrator = callorch.Orchestrator{Agents: opts.Agents}
	}
	c.Service.RecoverCallTools = func(ctx context.Context, st *session.State, streamID string) (bool, error) {
		return calltask.Recover(ctx, c.Service, st, streamID, orchestrator)
	}
	selector := opts.SpeechSelector
	if selector == nil {
		selector = readaloud.Policy{}
	}
	c.Speech = &speech.Service{DeliveredText: stdloop.DeliveredText, Gateway: c.ModelGateway, Selector: selector, Logger: opts.Logger}
	c.Calls = &call.Manager{Service: c.Service, Gateway: c.ModelGateway, Orchestrator: orchestrator,
		AllowedRealtimeModels: realtimeModelBounds(opts.Agents), Feed: c.FeedSource(), Logger: opts.Logger}
	if opts.Oneshots != nil {
		maxCalls, wait, deadline := opts.OneshotMax, opts.OneshotWait, opts.OneshotDeadline
		if maxCalls == 0 {
			maxCalls = oneshot.DefaultMax
		}
		if opts.OneshotMax == 0 && wait == 0 {
			wait = oneshot.DefaultWait
		}
		if deadline == 0 {
			deadline = oneshot.DefaultDeadline
		}
		issuer := &modelgw.OperationIssuer{
			Gateway: c.ModelGateway, Moderator: c.Service.Moderator, Auth: opts.OperationAuth, Access: opts.DefinitionAccess, SelectVersion: opts.Oneshots.SelectVersion,
			Policies: oneshotPolicies(opts.Oneshots), Max: maxCalls, BusinessLineMax: opts.OneshotBusinessLineMax, Wait: wait, TTL: deadline,
		}
		processor := (&oneshot.Service{Lookup: opts.Oneshots.Get}).Call
		c.Oneshots = oneshotapi.CallerFunc(func(ctx context.Context, req oneshotapi.Request) (*oneshotapi.Result, error) {
			return issuer.Run(ctx, req, processor)
		})
	}
}

// realtimeModelBounds 按固定版本复制模型引用，Call 准入与 L1 读取的可写定义隔离。
func realtimeModelBounds(registry *agentdef.Registry) func(*v1.AgentRef) []string {
	models := make(map[[2]string]string)
	if registry != nil {
		for _, def := range registry.All() {
			models[[2]string{def.Name, def.Version}] = def.Call.Model
		}
	}
	return func(ref *v1.AgentRef) []string {
		model := models[[2]string{ref.GetName(), ref.GetVersion()}]
		if model == "" {
			return nil
		}
		return []string{model}
	}
}

// oneshotPolicies 由受信装配从旧 YAML 的已校验元数据生成网关策略，沿用各版本的模型与工作类别。
func oneshotPolicies(registry *oneshot.Registry) map[string]map[string]modelgw.OperationPolicy {
	policies := make(map[string]map[string]modelgw.OperationPolicy)
	for _, def := range registry.All() {
		if policies[def.Name] == nil {
			policies[def.Name] = make(map[string]modelgw.OperationPolicy)
		}
		maxCalls := 1
		if def.HasSchema() {
			maxCalls = 2
		}
		policies[def.Name][def.Version] = modelgw.OperationPolicy{
			AllowedModels: []string{def.Model}, Concurrency: def.Concurrency, MaxCalls: maxCalls, WorkClass: def.WorkClass,
			MaxInputChars: def.Input.MaxChars, MaxOutputTokens: def.MaxOutputTokens, ReviewJSON: def.HasSchema(), SystemDigests: def.SystemDigests(),
		}
	}
	return policies
}
