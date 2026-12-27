package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/notify"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

func (cfg *serveConfig) configureAdmission(kernel *wiring.Kernel, clk clock.Clock) error {
	svc, b := kernel.Service, kernel.Stores
	// 经 HTTP 的输入注明最近在前台使用的设备（设备歧义消解）；经 Connection 的由网关注明。
	svc.RecentDevice = (&notify.RecentDevices{Registry: b.Push, TTL: 30 * time.Second, Clock: clk}).Label

	svc.MaxReadyPerClass = scaleClusterLimit(cfg.admissionMaxReady, cfg.admissionClusterMaxReady, kernel.Stores.ShardCount())
	svc.MaxActivePerUser = scaleClusterLimit(cfg.admissionMaxActivePerUser, cfg.admissionClusterMaxActivePerUser, kernel.Stores.ShardCount())
	if cfg.admissionMaxWait > 0 {
		st, ok := b.Queue.(workqueue.Stats)
		if !ok {
			return fmt.Errorf("-admission-max-wait: the %s work queue does not report its backlog", cfg.storageKind)
		}
		svc.Admission = &service.QueueAdmission{Stats: st, MaxWait: cfg.admissionMaxWait, ResumeWait: cfg.admissionResumeWait, Clock: clk}
	}
	return nil
}

func scaleClusterLimit(perShard, cluster, shards int) int {
	if perShard > 0 {
		return perShard
	}
	if cluster <= 0 {
		return 0
	}
	n := max(1, shards)
	return (cluster + n - 1) / n
}

func (cfg *serveConfig) startWorkers(ctx context.Context, wg *sync.WaitGroup, kernel *wiring.Kernel, proc string) {
	if !cfg.roles["worker"] {
		return
	}
	idle, interactiveIdle := &workqueue.IdleGate{}, &workqueue.IdleGate{}
	if s, ok := kernel.Stores.Queue.(workqueue.Signaler); ok {
		ready := workqueue.Fanout(ctx, s.Ready(), 2)
		idle.Ready, interactiveIdle.Ready = ready[0], ready[1]
	}
	for i := range cfg.workers {
		pool, gate := workqueue.Pool{BusinessLines: cfg.workerLines}, idle
		if i < cfg.interactiveWorkers {
			pool.MinPriority, gate = workqueue.Interactive, interactiveIdle
		}
		wcfg := kernel.WorkerConfig(fmt.Sprintf("%s-worker-%d", proc, i), pool, gate)
		wcfg.ExecutionBackoff = 100 * time.Millisecond
		w := runtime.New(wcfg)
		wg.Go(func() { w.Run(ctx) })
	}
	if kernel.Stores.Effects != nil {
		wg.Go(func() { kernel.RunReconciler(ctx, time.Second, 16) })
	}
}

func (setup *runtimeSetup) startMaintenance(ctx context.Context, wg *sync.WaitGroup, cfg *serveConfig, kernel *wiring.Kernel, proc string, provider sandbox.Provider) {
	if provider != nil && cfg.roles["sandbox"] {
		sbxIdle := &workqueue.IdleGate{}
		if s, ok := kernel.Stores.SandboxQueue.(workqueue.Signaler); ok {
			sbxIdle.Ready = s.Ready()
		}
		for i := range cfg.controllers {
			c := kernel.ControllerConfig(fmt.Sprintf("%s-sandbox-%d", proc, i), provider, sbxIdle)
			wg.Go(func() { c.Run(ctx) })
		}
	}
	if provider != nil {
		setup.opts.Observability.Logger.Info("sandbox enabled", cfg.sbx.Describe()...)
	}

	if cfg.roles["janitor"] {
		retention := map[string]lifecycle.Retention{}
		for _, bl := range setup.lines {
			retention[bl.Name] = bl.Retention
		}
		jan := kernel.Janitor(proc+"-janitor", provider, retention, cfg.usageRetention)
		wg.Go(func() { jan.Run(ctx) })
	}
}
