package builtins

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/ruipengliu/yanshi/internal/kernel/live/pglive"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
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

func memoryLiveBusFactory(_ context.Context, _ spi.RawConfig, opts livebus.BuildOptions) (livebus.BuildResult, error) {
	return livebus.BuildResult{Bus: opts.Local}, nil
}

func pgLiveBusFactory(ctx context.Context, raw spi.RawConfig, opts livebus.BuildOptions) (livebus.BuildResult, error) {
	var cfg PGLiveBusConfig
	if err := raw.Decode(&cfg); err != nil {
		return livebus.BuildResult{}, err
	}
	dsn := cmp.Or(strings.TrimSpace(cfg.DSN), strings.TrimSpace(os.Getenv("YANSHI_PG_DSN")))
	listenDSN := cmp.Or(strings.TrimSpace(cfg.ListenDSN), strings.TrimSpace(os.Getenv("YANSHI_PG_LISTEN_DSN")))
	if dsn == "" {
		if bool(opts.Production) {
			return livebus.BuildResult{}, errors.New("production pg-live requires dsn in config or YANSHI_PG_DSN")
		}
		dsn = DevPGDSN
	}
	pool, err := pg.Open(ctx, dsn, "")
	if err != nil {
		return livebus.BuildResult{}, fmt.Errorf("pglive connect postgres: %w", err)
	}
	listenPool := pool
	if listenDSN != "" && listenDSN != dsn {
		listenPool, err = pg.OpenDirect(ctx, listenDSN)
		if err != nil {
			pool.Close()
			return livebus.BuildResult{}, fmt.Errorf("pglive connect postgres (listen): %w", err)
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
		return livebus.BuildResult{}, err
	}
	return livebus.BuildResult{
		Bus:   bus,
		Close: bus.Close,
	}, nil
}
