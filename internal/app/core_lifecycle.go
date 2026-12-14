package app

import (
	"context"
	"time"

	"yanshi/internal/janitor"
	"yanshi/internal/lifecycle"
	"yanshi/internal/sandbox"
	"yanshi/internal/workqueue"
)

// 注册顺序同时供首次注销和宽限期结束时的复扫使用。执行时从 Core 读取当前存储。
func (c *Core) registerEndUserData() {
	if c.Service.Tiers != nil {
		c.EndUserData = append(c.EndUserData, lifecycle.EndUserHolder{Name: "tiers", Delete: func(ctx context.Context, bl, eu string) error {
			if c.Service.Tiers == nil {
				return nil
			}
			return c.Service.Tiers.Delete(ctx, bl, eu)
		}, Invalidate: func(bl, eu string) {
			if cache, ok := c.Service.Tiers.(interface{ Invalidate(string, string) }); ok {
				cache.Invalidate(bl, eu)
			}
		}})
	}
	if c.Service.Consents != nil {
		c.EndUserData = append(c.EndUserData, lifecycle.EndUserHolder{Name: "consents", Delete: func(ctx context.Context, bl, eu string) error {
			if c.Service.Consents == nil {
				return nil
			}
			return c.Service.Consents.DeleteEndUser(ctx, bl, eu)
		}, Invalidate: func(bl, eu string) {
			if cache, ok := c.Service.Consents.(interface{ Invalidate(string, string) }); ok {
				cache.Invalidate(bl, eu)
			}
		}})
	}
	if c.Stores.Revocations != nil {
		c.EndUserData = append(c.EndUserData, lifecycle.EndUserHolder{Name: "revocations", Delete: func(ctx context.Context, bl, eu string) error {
			if c.Service.Revocations == nil {
				return nil
			}
			return c.Service.Revocations.DeleteEndUser(ctx, bl, eu)
		}})
	}
	if c.Stores.Budgets != nil {
		c.EndUserData = append(c.EndUserData, lifecycle.EndUserHolder{Name: "budgets", Delete: func(ctx context.Context, bl, eu string) error {
			if c.Service.Budgets == nil {
				return nil
			}
			return c.Service.Budgets.DeleteEndUser(ctx, bl, eu)
		}})
	}

	c.EndUserData = append(c.EndUserData,
		lifecycle.EndUserHolder{Name: "nodes", Delete: func(ctx context.Context, bl, eu string) error {
			if c.Hub.Dir == nil {
				return nil
			}
			return c.Hub.DeleteEndUser(ctx, bl, eu)
		}},
		lifecycle.EndUserHolder{Name: "memory", Delete: c.Memory.Authority.DeleteEndUser},
		lifecycle.EndUserHolder{Name: "usage", Delete: func(ctx context.Context, bl, eu string) error {
			if c.Stores.Usage == nil {
				return nil
			}
			// 结算保留匿名用量（ADR-0019）。
			return c.Stores.Usage.DeleteEndUser(ctx, bl, eu)
		}},
		lifecycle.EndUserHolder{Name: "push", Delete: func(ctx context.Context, bl, eu string) error {
			if c.Stores.Push == nil {
				return nil
			}
			return c.Stores.Push.DeleteEndUser(ctx, bl, eu)
		}},
	)
	c.Service.EndUserData = func() []lifecycle.EndUserHolder { return c.EndUserData }
}

// Janitor 返回 Janitor：回收已关闭与已删除 Session 的资源，执行各业务线的保留策略（ADR-0015）。
// provider 为 nil 表示本进程没有沙箱，工作区无需销毁。
func (c *Core) Janitor(id string, provider sandbox.Provider, retention map[string]lifecycle.Retention, usageRetention time.Duration) *janitor.Janitor {
	workspaces := sandbox.Workspaces{Queue: c.Stores.SandboxQueue, Provider: provider, Activity: c.Stores.Activity}
	return &janitor.Janitor{
		ContinueIndependent: c.Stores.shards != nil && !c.Stores.shards.deterministic,
		ID:                  id, Queue: c.Stores.JanitorQueue, Outbox: c.Stores.Outbox, Service: c.Service, Store: c.Store, Data: SessionData(c.Stores, workspaces, c.Artifacts), Artifacts: c.Artifacts,
		Workspaces: workspaces, Inbox: c.Stores.Inbox, Nodes: c.Stores.Dir, Ledger: c.Stores.Ledger,
		Queues: map[string]workqueue.Queue{"sessions": c.Stores.Queue, "sandboxes": c.Stores.SandboxQueue, "janitor": c.Stores.JanitorQueue},
		Index:  c.Stores.Index, Deletions: c.Stores.Deletions, Retention: retention, Clock: c.opts.Clock, Logger: c.opts.Logger,
		LeaseTTL: c.opts.LeaseTTL, Usage: c.Stores.Usage, UsageRetention: usageRetention, Presence: c.Stores.Presence,
		EndUserGrace: c.opts.EndUserGrace, EndUserData: c.EndUserData,
		ReapModelStreams: c.ModelGateway.ReapStreams,
	}
}
