package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"

	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/extensions/httpadapter"
	"github.com/ruipengliu/yanshi/internal/extensions/mcp/mcpcap"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	spiconfig "github.com/ruipengliu/yanshi/spi/config"
)

// catalogSources holds opened spi/config.ByteSource instances for every
// declarative configuration and catalog resource.
type catalogSources struct {
	targets        spiconfig.ByteSource
	businessLines  spiconfig.ByteSource
	shards         spiconfig.ByteSource
	pricing        spiconfig.ByteSource
	providers      spiconfig.ByteSource
	adapterCatalog spiconfig.ByteSource
	mcp            spiconfig.ByteSource
}

func openCatalogSources(ctx context.Context, cfg *Config, reg *Registry) (*catalogSources, error) {
	open := func(label string, spec SourceSpec) (spiconfig.ByteSource, error) {
		if strings.TrimSpace(spec.Provider) == "" || spec.Config.IsZero() {
			return nil, nil
		}
		factory, ok := reg.ConfigSource(spec.Provider)
		if !ok {
			return nil, fmt.Errorf("unknown config source provider %q for sources.%s", spec.Provider, label)
		}
		src, err := factory(ctx, spec.Config.AsRawConfig())
		if err != nil {
			return nil, fmt.Errorf("sources.%s (%s): %w", label, spec.Provider, err)
		}
		return src, nil
	}
	var err error
	cs := &catalogSources{}
	if cs.targets, err = open("targets", cfg.Sources.Targets); err != nil {
		return nil, err
	}
	if cs.businessLines, err = open("businesslines", cfg.Sources.BusinessLines); err != nil {
		return nil, err
	}
	if cs.shards, err = open("shards", cfg.Sources.Shards); err != nil {
		return nil, err
	}
	if cs.pricing, err = open("pricing", cfg.Sources.Pricing); err != nil {
		return nil, err
	}
	if cs.providers, err = open("providers", cfg.Sources.Providers); err != nil {
		return nil, err
	}
	if cs.adapterCatalog, err = open("adapter_catalog", cfg.Sources.AdapterCatalog); err != nil {
		return nil, err
	}
	if cs.mcp, err = open("mcp", cfg.Sources.MCP); err != nil {
		return nil, err
	}
	return cs, nil
}

func (cs *catalogSources) loadTargets(ctx context.Context) (*target.MemRegistry, bool, error) {
	if cs == nil || cs.targets == nil {
		reg, err := target.NewRegistry()
		return reg, false, err
	}
	doc, err := cs.targets.Load(ctx)
	if errors.Is(err, spiconfig.ErrNotFound) {
		reg, rerr := target.NewRegistry()
		return reg, false, rerr
	}
	if err != nil {
		return nil, false, errors.New("load targets failed, check sources.targets configuration")
	}
	reg, err := decodeTargetSnapshot(doc)
	if err != nil {
		return nil, false, errors.New("load targets failed, check sources.targets definitions")
	}
	return reg, true, nil
}

func decodeTargetSnapshot(doc spiconfig.DocumentSnapshot) (*target.MemRegistry, error) {
	entries := doc.Entries
	if len(entries) == 0 && len(doc.Single) > 0 {
		entries = map[string][]byte{"targets.yaml": doc.Single}
	}
	return target.LoadEntries(entries)
}

func (cs *catalogSources) loadBusinessLines(ctx context.Context) ([]auth.BusinessLine, error) {
	if cs == nil || cs.businessLines == nil {
		return nil, nil
	}
	doc, err := cs.businessLines.Load(ctx)
	if errors.Is(err, spiconfig.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.New("cannot load or validate sources.businesslines configuration")
	}
	return decodeBusinessLinesSnapshot(doc)
}

func decodeBusinessLinesSnapshot(doc spiconfig.DocumentSnapshot) ([]auth.BusinessLine, error) {
	entries := doc.Entries
	if len(entries) == 0 && len(doc.Single) > 0 {
		entries = map[string][]byte{"businessline.yaml": doc.Single}
	}
	lines, err := auth.LoadEntries(entries)
	if errors.Is(err, auth.ErrIdentityDomain) {
		return nil, fmt.Errorf("sources.businesslines: %w", auth.ErrIdentityDomain)
	}
	if err != nil {
		return nil, errors.New("cannot load or validate sources.businesslines configuration")
	}
	return lines, nil
}

func (cs *catalogSources) loadProviders(ctx context.Context) (cli.Providers, error) {
	if cs == nil || cs.providers == nil {
		return cli.Providers{}, nil
	}
	doc, err := cs.providers.Load(ctx)
	if errors.Is(err, spiconfig.ErrNotFound) {
		return cli.Providers{}, nil
	}
	if err != nil {
		return cli.Providers{}, errors.New("cannot load sources.providers, check provider definitions and credentials")
	}
	p, err := cli.ParseProviders(doc.Single)
	if err != nil {
		return cli.Providers{}, errors.New("cannot load sources.providers, check provider definitions and credentials")
	}
	return p, nil
}

func (cs *catalogSources) loadPricingBytes(ctx context.Context) ([]byte, bool, error) {
	if cs == nil || cs.pricing == nil {
		return nil, false, nil
	}
	doc, err := cs.pricing.Load(ctx)
	if errors.Is(err, spiconfig.ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, errors.New("cannot load sources.pricing, check permissions and price definitions")
	}
	return doc.Single, true, nil
}

func (cs *catalogSources) loadAdapterCatalog(ctx context.Context, extClients map[string]*httpadapter.Client) (*wiring.StaticAdapterCatalog, []wiring.AdapterRegistration, error) {
	if cs == nil || cs.adapterCatalog == nil {
		return nil, nil, nil
	}
	doc, err := cs.adapterCatalog.Load(ctx)
	if errors.Is(err, spiconfig.ErrNotFound) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, errors.New("cannot read sources.adapter_catalog")
	}
	return parseAdapterCatalogBytes(doc.Single, extClients)
}

func (cs *catalogSources) loadMCPServers(ctx context.Context) ([]mcpcap.Server, error) {
	if cs == nil || cs.mcp == nil {
		return nil, nil
	}
	doc, err := cs.mcp.Load(ctx)
	if errors.Is(err, spiconfig.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load MCP servers: %w", err)
	}
	entries := doc.Entries
	if len(entries) == 0 && len(doc.Single) > 0 {
		entries = map[string][]byte{"mcp.yaml": doc.Single}
	}
	return mcpcap.LoadEntries(entries)
}

// startWatchers launches fail-closed background watch loops for all five
// hot-reloadable configuration domains: targets, shards, businesslines,
// pricing, and providers.
func (cs *catalogSources) startWatchers(
	ctx context.Context,
	wg *sync.WaitGroup,
	onTargets func(spiconfig.DocumentSnapshot) error,
	onShards func(spiconfig.DocumentSnapshot) error,
	onBusinessLines func(spiconfig.DocumentSnapshot) error,
	onPricing func(spiconfig.DocumentSnapshot) error,
	onProviders func(spiconfig.DocumentSnapshot) error,
	logger *slog.Logger,
) {
	watch := func(name string, src spiconfig.ByteSource, fn func(spiconfig.DocumentSnapshot) error) {
		if src == nil || fn == nil {
			return
		}
		wg.Go(func() {
			err := src.Watch(ctx, func(doc spiconfig.DocumentSnapshot) error {
				if err := fn(doc); err != nil {
					metrics.ReleaseReloadErrors.WithLabelValues().Inc()
					if logger != nil {
						logger.Warn("config source reload rejected", "source", name, "err_code", tracing.ErrorCode(err))
					}
					return err
				}
				return nil
			})
			if err != nil && ctx.Err() == nil && logger != nil {
				logger.Warn("config source watch stopped", "source", name, "err_code", tracing.ErrorCode(err))
			}
		})
	}
	watch("targets", cs.targets, onTargets)
	watch("shards", cs.shards, onShards)
	watch("businesslines", cs.businessLines, onBusinessLines)
	watch("pricing", cs.pricing, onPricing)
	watch("providers", cs.providers, onProviders)
}
