package cli

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/model"
)

// ConfigureModelLimits 区分未设置与显式 0，让部署可以关闭最低份额而保留默认推导。
func ConfigureModelLimits(l model.Limits, minBackgroundSet bool) (model.Limits, error) {
	if !minBackgroundSet {
		l.MinBackground = 0
		if l.MaxConcurrency > 0 {
			l.MinBackground = l.MaxConcurrency / 8
			if l.MaxConcurrency%8 != 0 {
				l.MinBackground++
			}
		}
	}
	return l, l.Validate()
}

// ModelLimits 合并全局默认值、YAML 与 -model-limit，最后推导后台最低份额。
func (p Providers) ModelLimits(defaults model.Limits, minBackgroundSet bool, specs []string) (map[string]model.Limits, error) {
	guarded := p.GuardedNames()
	limits := make(map[string]model.Limits)
	providerMinSet := make(map[string]bool)
	for _, entry := range p.entries {
		l := defaults
		if entry.Concurrency != nil {
			l.MaxConcurrency = *entry.Concurrency
		}
		if entry.MinBackground != nil {
			l.MinBackground = *entry.MinBackground
			providerMinSet[entry.Name] = true
		}
		if entry.RPS != nil {
			l.RPS = *entry.RPS
		}
		if entry.Timeout != nil {
			l.Timeout = *entry.Timeout
		}
		limits[entry.Name] = l
	}
	for _, spec := range specs {
		name, fields, ok := strings.Cut(spec, ":")
		if !ok {
			return nil, fmt.Errorf("-model-limit %q: want provider:key=value[,key=value...]", spec)
		}
		if !slices.Contains(guarded, name) {
			return nil, fmt.Errorf("-model-limit: unknown guarded provider %q (%s)", name, strings.Join(guarded, " | "))
		}
		l, exists := limits[name]
		if !exists {
			l = defaults
		}
		for _, field := range strings.Split(fields, ",") {
			key, value, ok := strings.Cut(field, "=")
			if !ok || value == "" {
				return nil, fmt.Errorf("-model-limit %s: want key=value, got %q", name, field)
			}
			var err error
			switch key {
			case "concurrency":
				l.MaxConcurrency, err = strconv.Atoi(value)
				if err != nil || l.MaxConcurrency < 0 {
					return nil, fmt.Errorf("-model-limit %s: concurrency must be a non-negative integer, got %q", name, value)
				}
			case "min-background":
				l.MinBackground, err = strconv.Atoi(value)
				if err != nil {
					return nil, fmt.Errorf("-model-limit %s: min-background must be an integer, got %q", name, value)
				}
				providerMinSet[name] = true
			case "rps":
				l.RPS, err = strconv.ParseFloat(value, 64)
				if err != nil || l.RPS < 0 || math.IsNaN(l.RPS) || math.IsInf(l.RPS, 0) {
					return nil, fmt.Errorf("-model-limit %s: rps must be a finite non-negative number, got %q", name, value)
				}
			case "breaker-threshold":
				l.BreakerThreshold, err = strconv.Atoi(value)
				if err != nil || l.BreakerThreshold < 0 {
					return nil, fmt.Errorf("-model-limit %s: breaker-threshold must be a non-negative integer, got %q", name, value)
				}
			case "breaker-cooldown":
				l.BreakerCooldown, err = time.ParseDuration(value)
				if err != nil || l.BreakerCooldown < 0 {
					return nil, fmt.Errorf("-model-limit %s: breaker-cooldown must be a non-negative duration, got %q", name, value)
				}
			default:
				return nil, fmt.Errorf("-model-limit %s: unknown key %q", name, key)
			}
		}
		limits[name] = l
	}
	for _, name := range guarded {
		if l, ok := limits[name]; ok {
			// 合并完同一提供商的所有参数后，才按最终并发推导默认份额。
			resolved, err := ConfigureModelLimits(l, minBackgroundSet || providerMinSet[name])
			if err != nil {
				if !slices.Contains(builtinGuardedProviders, name) {
					return nil, fmt.Errorf("%s: provider %q limits: %w", p.path, name, err)
				}
				return nil, fmt.Errorf("-model-limit %s: %w", name, err)
			}
			limits[name] = resolved
		}
	}
	return limits, nil
}
