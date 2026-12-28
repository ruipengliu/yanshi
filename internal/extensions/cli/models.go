// Package cli 提供生产与离线命令共用的提供商和启动参数。
package cli

import (
	"fmt"
	"log/slog"
	"maps"
	"os"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/faults"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/model/anthropic"
	"github.com/ruipengliu/yanshi/internal/platform/model/bench"
	"github.com/ruipengliu/yanshi/internal/platform/model/echo"
	"github.com/ruipengliu/yanshi/internal/platform/model/gemini"
	"github.com/ruipengliu/yanshi/internal/platform/model/ollama"
	"github.com/ruipengliu/yanshi/internal/platform/model/openai"
	"github.com/ruipengliu/yanshi/internal/platform/model/openaicompat"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
	openairt "github.com/ruipengliu/yanshi/internal/platform/realtime/openai"
)

// DefaultModelLimits 是调用真实模型提供商的默认约束（model.Limits）：每次调用 10 分钟时限，含排队与重试的总时限
// 15 分钟，暂时性失败重试 2 次；不限并发与速率。提供商有账号级的并发或速率上限时，用 serve -model-concurrency /
// -model-rps 配置。后台 Run 最低份额默认 ceil(MaxConcurrency/8)，不限并发时为 0；
// 只在释放时回填，不抢占、不限制后台上限。并发为 1 时须显式 -model-min-background=0。
var DefaultModelLimits = model.Limits{Timeout: 10 * time.Minute, Deadline: 15 * time.Minute, Retries: 2, Backoff: time.Second,
	MaxBackoff: 30 * time.Second}

// Gateway 按环境变量和 YAML 配置模型供应商；真实提供商与 bench 经 model.Guard 施加 limits（每个提供商各自计数）：
//
//	echo       始终可用
//	bench      始终可用：压测用的脚本化延迟
//	openai     OPENAI_API_KEY（可选 OPENAI_BASE_URL）
//	anthropic  ANTHROPIC_API_KEY（可选 ANTHROPIC_BASE_URL）
//	gemini     GEMINI_API_KEY（可选 GEMINI_BASE_URL）
//	ollama     OLLAMA_HOST（本地免密钥，可选 OLLAMA_API_KEY）
//	local      YANSHI_LOCAL_BASE_URL（可选 YANSHI_LOCAL_API_KEY），私有化 OpenAI 兼容推理服务
//
// injector 非 nil 时（serve -faults）每个提供商都包上故障注入；真实提供商的注入点在 Guard 之内，注入的错误同样经过退避重试。
func (p Providers) Gateway(logger *slog.Logger, defaults model.Limits, providerLimits map[string]model.Limits, injector *faults.Injector) *model.Gateway {
	wrap := func(p model.Provider) model.Provider {
		if injector == nil {
			return p
		}
		return faults.Model{Next: p, Injector: injector}
	}
	gw := model.NewGateway()
	registerGuard := func(name string, p model.Provider) model.Limits {
		limits, ok := providerLimits[name]
		if !ok {
			limits = defaults
		}
		gw.Register(name, &model.Guard{Name: name, Provider: wrap(p), Limits: limits})
		return limits
	}
	gw.Register("echo", wrap(echo.Provider{}))
	registerGuard("bench", bench.Provider{})
	if key := os.Getenv("ANTHROPIC_API_KEY"); key != "" {
		base := EnvOr("ANTHROPIC_BASE_URL", anthropic.DefaultBaseURL)
		limits := registerGuard("anthropic", anthropic.New(key, base))
		logger.Info("model provider configured", "provider", "anthropic", "has_base_url", base != "",
			"max_concurrency", limits.MaxConcurrency, "min_background", limits.MinBackground, "rps", limits.RPS, "timeout", limits.Timeout)
	}
	if key := os.Getenv("GEMINI_API_KEY"); key != "" {
		base := EnvOr("GEMINI_BASE_URL", gemini.DefaultBaseURL)
		limits := registerGuard("gemini", gemini.New(key, base))
		logger.Info("model provider configured", "provider", "gemini", "has_base_url", base != "",
			"max_concurrency", limits.MaxConcurrency, "min_background", limits.MinBackground, "rps", limits.RPS, "timeout", limits.Timeout)
	}
	for _, e := range p.OpenAIEndpoints() {
		limits := registerGuard(e.Name, &openaicompat.Provider{
			BaseURL: e.Base, APIKey: e.key, Headers: e.headers, EffortSuffixes: e.effortSuffixes,
		})
		logger.Info("model provider configured", "provider", e.Name, "has_base_url", e.Base != "",
			"max_concurrency", limits.MaxConcurrency, "min_background", limits.MinBackground, "rps", limits.RPS, "timeout", limits.Timeout)
	}
	return gw
}

type OpenAIEndpoint struct {
	Name, Base, key         string
	headers, effortSuffixes map[string]string
}

// OpenAIEndpoints 返回已配置的 OpenAI 兼容提供商；评测据此记录所用提供商的 base URL（报告的来源）。
func (p Providers) OpenAIEndpoints() []OpenAIEndpoint {
	var out []OpenAIEndpoint
	if key := os.Getenv("OPENAI_API_KEY"); key != "" {
		out = append(out, OpenAIEndpoint{Name: "openai", Base: EnvOr("OPENAI_BASE_URL", openai.DefaultBaseURL), key: key})
	}
	if host := os.Getenv("OLLAMA_HOST"); host != "" {
		out = append(out, OpenAIEndpoint{Name: "ollama", Base: ollama.NormalizeBaseURL(host), key: os.Getenv("OLLAMA_API_KEY")})
	}
	if base := os.Getenv("YANSHI_LOCAL_BASE_URL"); base != "" {
		out = append(out, OpenAIEndpoint{Name: "local", Base: base, key: os.Getenv("YANSHI_LOCAL_API_KEY")})
	}
	for _, e := range p.entries {
		out = append(out, OpenAIEndpoint{Name: e.Name, Base: e.BaseURL, key: e.key, headers: e.Headers, effortSuffixes: e.EffortSuffixes})
	}
	return out
}

func (p Providers) Speech(asrRef, ttsRef, ttsVoice string) (*openaicompat.SpeechProvider, error) {
	if asrRef == "" && ttsRef == "" {
		return nil, nil
	}
	eps := p.OpenAIEndpoints()
	find := func(ref string) (OpenAIEndpoint, string, error) {
		prov, mod, err := model.SplitRef(ref)
		if err != nil {
			return OpenAIEndpoint{}, "", err
		}
		for _, e := range eps {
			if e.Name == prov {
				return e, mod, nil
			}
		}
		return OpenAIEndpoint{}, "", fmt.Errorf("unknown speech provider %q", prov)
	}
	sp := &openaicompat.SpeechProvider{
		TTSVoice: ttsVoice,
		Guard: &model.Guard{
			Name: "speech",
			Limits: model.Limits{
				Timeout:          60 * time.Second,
				MaxConcurrency:   32,
				Retries:          2,
				Backoff:          200 * time.Millisecond,
				MaxBackoff:       2 * time.Second,
				BreakerThreshold: 5,
				BreakerCooldown:  30 * time.Second,
			},
		},
	}
	if asrRef != "" {
		ep, mod, err := find(asrRef)
		if err != nil {
			return nil, err
		}
		sp.ASRBaseURL, sp.ASRAPIKey, sp.ASRHeaders, sp.ASRModel = ep.Base, ep.key, ep.headers, mod
	}
	if ttsRef != "" {
		ep, mod, err := find(ttsRef)
		if err != nil {
			return nil, err
		}
		sp.TTSBaseURL, sp.TTSAPIKey, sp.TTSHeaders, sp.TTSModel = ep.Base, ep.key, ep.headers, mod
	}
	return sp, nil
}

// RealtimeGateway 按环境变量与 -providers 声明装配实时语音提供商；均未配置时不注册任何提供商。
func (p Providers) RealtimeGateway(logger *slog.Logger) *realtime.Gateway {
	gw := realtime.NewGateway()
	key := os.Getenv("OPENAI_API_KEY")
	endpoint := os.Getenv("YANSHI_REALTIME_OPENAI_URL")
	if key != "" || endpoint != "" {
		if endpoint == "" {
			endpoint = openairt.DefaultURL
		}
		gw.Register("openai", openairt.New(endpoint, key))
		if logger != nil {
			logger.Info("realtime provider configured", "provider", "openai", "has_url", endpoint != "")
		}
	}
	for _, e := range p.entries {
		if e.RealtimeURL == "" {
			continue
		}
		gw.Register(e.Name, &openairt.Provider{
			URL:     e.RealtimeURL,
			APIKey:  e.key,
			Headers: maps.Clone(e.Headers),
		})
		if logger != nil {
			logger.Info("realtime provider configured", "provider", e.Name, "has_url", true)
		}
	}
	return gw
}

// RealtimeGateway 按环境变量装配实时语音提供商；相关环境变量均未设置时不注册任何提供商。
func RealtimeGateway(logger *slog.Logger) *realtime.Gateway {
	return (Providers{}).RealtimeGateway(logger)
}

func EnvOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
