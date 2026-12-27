package main

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"time"

	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

// missingPrices 在内部保留缺价清单，命令行只报告配置项、范围与数量。
type missingPrices struct {
	models []string
	quota  bool
	noFile bool
}

func (e *missingPrices) Error() string {
	source := "-pricing"
	if e.noFile {
		source = "no -pricing file configured"
	}
	if e.quota {
		return fmt.Sprintf("quotas are configured but %s has no price for %d models", source, len(e.models))
	}
	return fmt.Sprintf("%s has no price for %d custom provider models", source, len(e.models))
}

// loadPricing 加载价格表并汇总各业务线配额。
// 任一业务线配置了配额时，所有已登记 Target（含退役在途版本）引用的模型与实时模型都必须定价；
// 自定义提供商的模型即使没有业务线配额也须定价。
func loadPricing(path string, lines []auth.BusinessLine, targets *target.MemRegistry, logger *slog.Logger, providers cli.Providers) (*usage.PriceList, map[string]usage.Limits, error) {
	var (
		prices *usage.PriceList
		err    error
	)
	if path != "" {
		prices, err = usage.LoadPriceList(path)
		if errors.Is(err, os.ErrNotExist) {
			prices, err = nil, nil
		}
		if err != nil {
			return nil, nil, errors.New("cannot load -pricing, check file permissions and price definitions")
		}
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
			return nil, nil, &missingPrices{models: missing, quota: true, noFile: path == ""}
		}
		var custom []string
		for _, ref := range missing {
			if providers.HasCustomModel(ref) {
				custom = append(custom, ref)
			}
		}
		if len(custom) > 0 {
			return nil, nil, &missingPrices{models: custom, noFile: path == ""}
		}
		logger.Warn("models without price: usage is recorded at zero cost", "model_count", len(missing))
	}
	return prices, limits, nil
}

func (b *storage) metering(prices *usage.PriceList, limits map[string]usage.Limits, logger *slog.Logger) (*usage.Meter, *usage.Quotas) {
	if len(limits) == 0 {
		return &usage.Meter{Store: b.Usage, Prices: prices, Deletions: b.Deletions, Logger: logger}, nil
	}
	spent := usage.NewSpentCache(b.Usage, 5*time.Second, clock.Real{})
	return &usage.Meter{Store: spent, Prices: prices, Deletions: b.Deletions, Logger: logger}, &usage.Quotas{Store: spent, Limits: limits}
}
