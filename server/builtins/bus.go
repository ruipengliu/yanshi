package builtins

import (
	"context"
	"os"
	"strings"

	"github.com/ruipengliu/yanshi/internal/kernel/live/peer"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/eventbus"
	"github.com/ruipengliu/yanshi/spi/livebus"
)

// PeerHTTPLiveBusConfig configures the built-in peer-http multiplexed livebus.
type PeerHTTPLiveBusConfig struct {
	TokenEnv string `yaml:"token_env"`
}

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

func peerHTTPLiveBusFactory(_ context.Context, raw spi.RawConfig, opts livebus.BuildOptions) (livebus.BuildResult, error) {
	var cfg PeerHTTPLiveBusConfig
	if err := raw.Decode(&cfg); err != nil {
		return livebus.BuildResult{}, err
	}
	token := opts.PeerToken
	if envName := strings.TrimSpace(cfg.TokenEnv); envName != "" {
		if v := os.Getenv(envName); v != "" {
			token = v
		}
	}
	if opts.SelfEndpoint == "" {
		// Peer listener disabled (e.g. runtime.peer_addr=off): fall back cleanly to local bus.
		return livebus.BuildResult{Bus: opts.Local}, nil
	}
	bus := &peer.Bus{
		Local:  opts.Local,
		Log:    opts.Log,
		Self:   opts.SelfEndpoint,
		Token:  token,
		Logger: opts.Logger,
	}
	return livebus.BuildResult{
		Bus:         bus,
		PeerPath:    peer.Path,
		PeerHandler: peer.Handler{Local: opts.Local, Token: token},
	}, nil
}
