package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	"yanshi/internal/app"
	"yanshi/internal/clock"
	"yanshi/internal/lifecycle"
	"yanshi/internal/notify"
	"yanshi/internal/runtime"
	"yanshi/internal/sandbox"
	"yanshi/internal/service"
	"yanshi/internal/workqueue"
)

func (cfg *serveConfig) configureAdmission(core *app.Core, clk clock.Clock) error {
	svc, b := core.Service, core.Stores
	// 经 HTTP 的输入注明最近在前台使用的设备（设备歧义消解，ADR-0030）；经 Connection 的由网关注明。
	svc.RecentDevice = (&notify.RecentDevices{Registry: b.Push, TTL: 30 * time.Second, Clock: clk}).Label

	if cfg.admissionMaxWait > 0 {
		st, ok := b.Queue.(workqueue.Stats)
		if !ok {
			return fmt.Errorf("-admission-max-wait: the %s work queue does not report its backlog", cfg.storageKind)
		}
		resume := cfg.admissionResumeWait
		if resume <= 0 {
			resume = cfg.admissionMaxWait / 2
		}
		svc.Admission = &service.QueueAdmission{Stats: st, MaxWait: cfg.admissionMaxWait, ResumeWait: resume, Clock: clk}
	}
	return nil
}

func (cfg *serveConfig) startWorkers(ctx context.Context, wg *sync.WaitGroup, core *app.Core, proc string) {
	if !cfg.roles["worker"] {
		return
	}
	// 本进程同一池的 Worker 共享空闲门控：空闲时只有一个 Worker 轮询队列，入队信号到达时立即认领。
	// 交互 Worker 与其余 Worker 各用一个门控（workqueue.Fanout）。
	idle, interactiveIdle := &workqueue.IdleGate{}, &workqueue.IdleGate{}
	if s, ok := core.Stores.Queue.(workqueue.Signaler); ok {
		ready := workqueue.Fanout(ctx, s.Ready(), 2)
		idle.Ready, interactiveIdle.Ready = ready[0], ready[1]
	}
	for i := range cfg.workers {
		// 前 interactiveWorkers 个只认领交互工作：长任务移交给其余 Worker（ADR-0029）。
		pool, gate := workqueue.Pool{BusinessLines: cfg.workerLines}, idle
		if i < cfg.interactiveWorkers {
			pool.MinPriority, gate = workqueue.Interactive, interactiveIdle
		}
		wcfg := core.WorkerConfig(fmt.Sprintf("%s-worker-%d", proc, i), pool, gate)
		wcfg.ExecutionBackoff = 100 * time.Millisecond
		w := runtime.New(wcfg)
		wg.Go(func() { w.Run(ctx) })
	}
	if core.Stores.Effects != nil {
		wg.Go(func() { core.RunReconciler(ctx, time.Second, 16) })
	}
}

func (setup *runtimeSetup) startMaintenance(ctx context.Context, wg *sync.WaitGroup, cfg *serveConfig, core *app.Core, proc string, provider sandbox.Provider) {
	if provider != nil && cfg.roles["sandbox"] {
		sbxIdle := &workqueue.IdleGate{}
		if s, ok := core.Stores.SandboxQueue.(workqueue.Signaler); ok {
			sbxIdle.Ready = s.Ready()
		}
		for i := range cfg.controllers {
			c := core.ControllerConfig(fmt.Sprintf("%s-sandbox-%d", proc, i), provider, sbxIdle)
			wg.Go(func() { c.Run(ctx) })
		}
	}
	if provider != nil {
		setup.opts.Logger.Info("sandbox enabled", cfg.sbx.Describe()...)
	}

	// Janitor 回收已关闭与已删除 Session 的资源，并执行各业务线的保留策略（ADR-0015）。
	if cfg.roles["janitor"] {
		retention := map[string]lifecycle.Retention{}
		for _, bl := range setup.lines {
			retention[bl.Name] = bl.Retention
		}
		jan := core.Janitor(proc+"-janitor", provider, retention, cfg.usageRetention)
		wg.Go(func() { jan.Run(ctx) })
	}
}
