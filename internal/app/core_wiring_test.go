package app_test

import (
	"slices"
	"testing"

	"yanshi/internal/app"
	"yanshi/internal/clock"
	"yanshi/internal/ids"
	"yanshi/internal/lifecycle"
	"yanshi/internal/usage"
	"yanshi/internal/workqueue"
)

func TestCoreSharedAuthorities(t *testing.T) {
	clk := clock.Real{}
	stores := app.Memory(clk)
	quotas := &usage.Quotas{}
	c := app.NewCore(stores, app.Options{Clock: clk, Quotas: quotas, IDs: ids.Sequential})
	worker := c.WorkerConfig("test", workqueue.Pool{}, nil)
	if c.Service.Policy == nil || c.Memory.Disclosure != c.Service.Policy || c.Delegator.Policy != c.Service.Policy || worker.Policy != c.Service.Policy {
		t.Error("写入、记忆、委托和 Worker 必须使用同一披露策略")
	}
	if c.Service.Tiers == nil || c.Service.Tiers != quotas.Tiers || worker.Quotas != quotas || c.ModelGateway.Quotas != quotas {
		t.Error("计量入口没有共用同一档位缓存与配额")
	}
	if worker.ModelGateway != c.ModelGateway || c.Calls.Gateway != c.ModelGateway || c.Speech.Gateway != c.ModelGateway {
		t.Error("模型与语音入口没有共用网关")
	}
	if c.Service.Store != c.Store || worker.Store != c.Store || c.Hub.Store != c.Store || c.Service.ExecutionTransaction == nil {
		t.Error("会话与执行装配不完整")
	}
	if !slices.Equal(holderNames(c.Service.EndUserData()), holderNames(c.Janitor("janitor", nil, nil, 0).EndUserData)) {
		t.Error("注销和复扫使用了不同的清理登记")
	}
	if got := holderNames(c.Service.EndUserData()); !slices.Equal(got, []string{"tiers", "consents", "revocations", "budgets", "nodes", "memory", "usage", "push"}) {
		t.Fatalf("注销清理顺序发生变化 %v", got)
	}
}

func holderNames(holders []lifecycle.EndUserHolder) []string {
	var out []string
	for _, holder := range holders {
		out = append(out, holder.Name)
	}
	return out
}
