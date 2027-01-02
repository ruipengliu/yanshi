package builtins

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/ruipengliu/yanshi/internal/kernel/live/pglive"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/server"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/eventbus"
	"github.com/ruipengliu/yanshi/spi/livebus"
)

func memoryEventBusFactory(_ context.Context, _ spi.RawConfig, _ eventbus.OpenOptions) (eventbus.Bus, error) {
	return eventbus.NewMemBus(), nil
}

// pgListenEventBusFactory signals that PostgreSQL's own LISTEN/NOTIFY EventBus
// attached to the storage backend should be used.
func pgListenEventBusFactory(_ context.Context, _ spi.RawConfig, _ eventbus.OpenOptions) (eventbus.Bus, error) {
	return nil, nil
}

func memoryLiveBusFactory(_ context.Context, _ spi.RawConfig, opts livebus.BuildOptions) (livebus.Bus, error) {
	return opts.Local, nil
}

func pgLiveBusFactory(ctx context.Context, raw spi.RawConfig, opts livebus.BuildOptions) (livebus.Bus, error) {
	var cfg PGLiveBusConfig
	if err := raw.Decode(&cfg); err != nil {
		return nil, err
	}
	if strings.TrimSpace(cfg.DSN) == "" && strings.TrimSpace(cfg.ListenDSN) == "" && opts.OpenFromStorage != nil {
		return opts.OpenFromStorage(ctx, opts.Local, cfg.Shards)
	}
	dsn, err := server.ResolveCredential(ctx, opts.Secrets, cfg.DSN, "env:YANSHI_PG_DSN")
	if err != nil {
		return nil, fmt.Errorf("pglive resolve dsn: %w", err)
	}
	listenDSN, err := server.ResolveCredential(ctx, opts.Secrets, cfg.ListenDSN, "env:YANSHI_PG_LISTEN_DSN")
	if err != nil {
		return nil, fmt.Errorf("pglive resolve listen_dsn: %w", err)
	}
	if dsn == "" {
		if bool(opts.Production) {
			return nil, errors.New("production pg-live requires dsn in config or YANSHI_PG_DSN")
		}
		dsn = DevPGDSN
	}
	pool, err := pg.Open(ctx, dsn, "")
	if err != nil {
		return nil, fmt.Errorf("pglive connect postgres: %w", err)
	}
	listenPool := pool
	if listenDSN != "" && listenDSN != dsn {
		listenPool, err = pg.OpenDirect(ctx, listenDSN)
		if err != nil {
			pool.Close()
			return nil, fmt.Errorf("pglive connect postgres (listen): %w", err)
		}
	}
	bus, err := pglive.New(ctx, pglive.Config{
		Pool:       pool,
		ListenPool: listenPool,
		Local:      opts.Local,
		Shards:     cfg.Shards,
		Logger:     opts.Logger,
		ClosePools: true,
	})
	if err != nil {
		pool.Close()
		if listenPool != pool {
			listenPool.Close()
		}
		return nil, err
	}
	return bus, nil
}
