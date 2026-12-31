package builtins

import (
	"context"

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
