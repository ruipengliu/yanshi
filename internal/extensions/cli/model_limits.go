package cli

import (
	"errors"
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
			return nil, errors.New("-model-limit expects provider:key=value[,key=value...]")
		}
		if !slices.Contains(guarded, name) {
			return nil, errors.New("-model-limit: unknown guarded provider, check -providers")
		}
		l, exists := limits[name]
		if !exists {
			l = defaults
		}
		for _, field := range strings.Split(fields, ",") {
			key, value, ok := strings.Cut(field, "=")
			if !ok || value == "" {
				return nil, errors.New("-model-limit: want key=value")
			}
			var err error
			switch key {
			case "concurrency":
				l.MaxConcurrency, err = strconv.Atoi(value)
				if err != nil || l.MaxConcurrency < 0 {
					return nil, errors.New("-model-limit: concurrency must be a non-negative integer")
				}
			case "min-background":
				l.MinBackground, err = strconv.Atoi(value)
				if err != nil {
					return nil, errors.New("-model-limit: min-background must be an integer")
				}
				providerMinSet[name] = true
			case "rps":
				l.RPS, err = strconv.ParseFloat(value, 64)
				if err != nil || l.RPS < 0 || math.IsNaN(l.RPS) || math.IsInf(l.RPS, 0) {
					return nil, errors.New("-model-limit: rps must be a finite non-negative number")
				}
			case "breaker-threshold":
				l.BreakerThreshold, err = strconv.Atoi(value)
				if err != nil || l.BreakerThreshold < 0 {
					return nil, errors.New("-model-limit: breaker-threshold must be a non-negative integer")
				}
			case "breaker-cooldown":
				l.BreakerCooldown, err = time.ParseDuration(value)
				if err != nil || l.BreakerCooldown < 0 {
					return nil, errors.New("-model-limit: breaker-cooldown must be a non-negative duration")
				}
			default:
				return nil, errors.New("-model-limit: unknown key")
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
					return nil, fmt.Errorf("-model-limit or -providers: %w", err)
				}
				return nil, fmt.Errorf("-model-limit: %w", err)
			}
			limits[name] = resolved
		}
	}
	return limits, nil
}
