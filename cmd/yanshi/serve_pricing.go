package main

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"time"

	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/oneshot"
	"yanshi/internal/auth"
	"yanshi/internal/clock"
	"yanshi/internal/commandconfig"
	"yanshi/internal/extloop"
	"yanshi/internal/usage"
)

// loadPricing 加载价格表并汇总各业务线的配额（ADR-0019）。任一业务线配置了配额时，
// 所有 AgentDef（含外部循环经内核端点可用的模型）与单次调用声明引用的模型、所有登记的外部循环都必须有价格。
// 自定义提供商的模型即使没有业务线配额也须定价。
func loadPricing(path string, lines []auth.BusinessLine, agents *agentdef.Registry, loops []extloop.Server, logger *slog.Logger, providers commandconfig.Providers, injectionModel string, registries ...*oneshot.Registry) (*usage.PriceList, map[string]usage.Limits, error) {
	prices, err := usage.LoadPriceList(path)
	if errors.Is(err, os.ErrNotExist) {
		prices, err = nil, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("load price list: %w", err)
	}
	if prices != nil {
		prices.CustomModelBase = providers.CustomModelBase
	}
	limits := map[string]usage.Limits{}
	for _, bl := range lines {
		if bl.Quota.Enabled() {
			limits[bl.Name] = bl.Quota
		}
	}
	var missing []string
	checkPrice := func(ref string) {
		if ref != "" && !prices.Has(ref) && !slices.Contains(missing, ref) {
			missing = append(missing, ref)
		}
	}
	for _, d := range agents.All() {
		models := []string{d.Model, d.Context.SummaryModel, d.Call.Model}
		if d.Loop != nil {
			models = append(models, d.Loop.Models...) // 经内核模型端点的调用（ADR-0063 第 4 条）
		}
		for _, m := range models {
			checkPrice(m)
		}
	}
	// 外部循环按步计价（ADR-0062 Consequences），键是登记的 "<业务线>/<名称>"。
	for _, s := range loops {
		if k := s.BusinessLine + "/" + s.Name; !prices.HasLoop(k) {
			missing = append(missing, "loop "+k)
		}
	}
	for _, registry := range registries {
		for _, d := range registry.All() {
			checkPrice(d.Model)
		}
	}
	if providers.HasCustomModel(injectionModel) {
		checkPrice(injectionModel)
	}
	if len(missing) > 0 {
		if len(limits) > 0 {
			return nil, nil, fmt.Errorf("quotas are configured but %s has no price for %v", path, missing)
		}
		var custom []string
		for _, ref := range missing {
			if providers.HasCustomModel(ref) {
				custom = append(custom, ref)
			}
		}
		if len(custom) > 0 {
			return nil, nil, fmt.Errorf("%s has no price for custom provider models %v", path, custom)
		}
		logger.Warn("models without price: usage is recorded at zero cost", "models", missing)
	}
	return prices, limits, nil
}

func (b *storage) metering(prices *usage.PriceList, limits map[string]usage.Limits, logger *slog.Logger) (*usage.Meter, *usage.Quotas) {
	if len(limits) == 0 {
		return &usage.Meter{Store: b.Usage, Prices: prices, Deletions: b.Deletions, Logger: logger}, nil
	}
	// 配额检查读缓存的已用金额（5 秒）；计量经同一个缓存写入，本进程的花费立即计入（usage.SpentCache）。
	spent := usage.NewSpentCache(b.Usage, 5*time.Second, clock.Real{})
	return &usage.Meter{Store: spent, Prices: prices, Deletions: b.Deletions, Logger: logger}, &usage.Quotas{Store: spent, Limits: limits}
}
