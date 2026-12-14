package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/oneshot"
	"yanshi/internal/agent/release"
)

// 启动和热更新使用同一组发布文件，避免配置切换到另一个目录。
type serveDefinitions struct {
	agents                    *agentdef.Registry
	shots                     *oneshot.Registry
	agentFiles, shotFiles     release.Files
	agentsLoaded, shotsLoaded [][]byte
}

func loadServeDefinitions(cfg *serveConfig, providerMax int) (*serveDefinitions, error) {
	agents, agentFiles, err := agentdef.LoadDirs(strings.Split(cfg.agentDirs, ","))
	if err != nil {
		return nil, fmt.Errorf("load agents: %w", err)
	}
	// 发布配置（ADR-0020）：启动时必须合法；运行中定期重新加载，回滚无需重启。
	rel, releasesLoaded, err := agentFiles.Load()
	if err != nil {
		return nil, fmt.Errorf("load releases: %w", err)
	}
	agents.SetReleases(rel)
	if cfg.benchUnreserved && (os.Getenv("YANSHI_BENCH_TTFT") != "1" || cfg.storageKind != "memory") {
		return nil, fmt.Errorf("bench-oneshot-unreserved requires YANSHI_BENCH_TTFT=1 and memory storage")
	}
	shotDirs := strings.Split(cfg.oneshotDirs, ",")
	if len(shotDirs) == 1 {
		info, statErr := os.Stat(shotDirs[0])
		switch {
		case errors.Is(statErr, os.ErrNotExist):
			shotDirs = nil
		case statErr != nil:
			return nil, statErr
		case !info.IsDir():
			return nil, fmt.Errorf("oneshots path must be a directory")
		}
	}
	shots, shotFiles, err := oneshot.LoadDirs(shotDirs)
	if err != nil {
		return nil, fmt.Errorf("load oneshots: %w", err)
	}
	shotDefs := shots.All()
	if len(shotDefs) > 0 {
		// 没有声明时不装配单次调用，也不让未使用的限额阻止 Run 服务启动。
		if cfg.benchUnreserved {
			// 对照只放开启动处的保留量校验；Service 的三层上限与 Guard 优先级照常执行。
			for _, def := range shotDefs {
				if !strings.HasPrefix(def.Model, "bench/") {
					return nil, fmt.Errorf("bench-oneshot-unreserved only accepts bench models")
				}
			}
			providerMax = 0
		}
		if err := oneshot.ValidateLimits(cfg.oneshotMax, providerMax, cfg.oneshotWait, cfg.oneshotDeadline); err != nil {
			return nil, err
		}
	}
	var shotsLoaded [][]byte
	if len(shotDefs) > 0 || len(shotDirs) > 1 {
		releases, loaded, err := shotFiles.Load()
		if err != nil {
			return nil, fmt.Errorf("load oneshot releases: %w", err)
		}
		shots.SetReleases(releases)
		shotsLoaded = loaded
	}
	if len(shotDefs) == 0 {
		shots = nil
	}

	return &serveDefinitions{
		agents: agents, shots: shots, agentFiles: agentFiles, shotFiles: shotFiles,
		agentsLoaded: releasesLoaded, shotsLoaded: shotsLoaded,
	}, nil
}

func (d *serveDefinitions) watch(ctx context.Context, wg *sync.WaitGroup, logger *slog.Logger) {
	if d.shots != nil {
		wg.Go(func() { d.shotFiles.Watch(ctx, d.shotsLoaded, 10*time.Second, logger, d.shots.SetReleases) })
	}
	wg.Go(func() { d.agentFiles.Watch(ctx, d.agentsLoaded, 10*time.Second, logger, d.agents.SetReleases) })
}
