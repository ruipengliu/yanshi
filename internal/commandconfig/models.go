// Package commandconfig 提供生产与离线命令共用的提供商和启动参数。
package commandconfig

import (
	"log/slog"
	"net/url"
	"os"
	"time"

	"yanshi/internal/faults"
	"yanshi/internal/model"
	"yanshi/internal/model/bench"
	"yanshi/internal/model/echo"
	"yanshi/internal/model/openaicompat"
	"yanshi/internal/model/script"
	"yanshi/internal/realtime"
	"yanshi/internal/realtime/volc"
)

// DefaultModelLimits 是调用真实模型提供商的默认约束（model.Limits）：每次调用 10 分钟时限，含排队与重试的总时限
// 15 分钟，暂时性失败重试 2 次；不限并发与速率。提供商有账号级的并发或速率上限时，用 serve -model-concurrency /
// -model-rps 配置。后台 Run 最低份额默认 ceil(MaxConcurrency/8)，不限并发时为 0；
// 只在释放时回填，不抢占、不限制后台上限。并发为 1 时须显式 -model-min-background=0。
var DefaultModelLimits = model.Limits{Timeout: 10 * time.Minute, Deadline: 15 * time.Minute, Retries: 2, Backoff: time.Second,
	MaxBackoff: 30 * time.Second}

// Gateway 按环境变量和 YAML 配置模型供应商；真实提供商与 bench 经 model.Guard 施加 limits（每个提供商各自计数）：
//
//	echo   始终可用
//	bench  始终可用：压测用的脚本化延迟
//	script 始终可用：按输入中的命令调用工具（调试控制台与测试，internal/model/script）
//	ark       ARK_API_KEY（可选 ARK_BASE_URL）
//	tokenhub  TOKENHUB_API_KEY（可选 TOKENHUB_BASE_URL），腾讯云 TokenHub 的 OpenAI 兼容接口
//	local  YANSHI_LOCAL_BASE_URL（可选 YANSHI_LOCAL_API_KEY），私有化 OpenAI 兼容推理服务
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
	gw.Register("script", wrap(script.Provider{}))
	for _, e := range p.OpenAIEndpoints() {
		limits := registerGuard(e.Name, &openaicompat.Provider{
			BaseURL: e.Base, APIKey: e.key, Headers: e.headers, EffortSuffixes: e.effortSuffixes, ProtectEndpoint: e.custom,
		})
		base := e.Base
		if e.custom {
			base = e.ReportBaseURL()
		}
		logger.Info("model provider configured", "provider", e.Name, "base_url", base,
			"max_concurrency", limits.MaxConcurrency, "min_background", limits.MinBackground, "rps", limits.RPS, "timeout", limits.Timeout)
	}
	return gw
}

type OpenAIEndpoint struct {
	Name, Base, key         string
	headers, effortSuffixes map[string]string
	custom                  bool
}

// ReportBaseURL 去掉可能包含凭据的 URL 部分，供日志与评测报告使用。
func (e OpenAIEndpoint) ReportBaseURL() string {
	if e.custom {
		return openaicompat.RedactEndpointURL(e.Base)
	}
	if u, err := url.Parse(e.Base); err == nil {
		u.User, u.RawQuery = nil, ""
		return u.String()
	}
	return e.Base
}

// OpenAIEndpoints 返回已配置的 OpenAI 兼容提供商；评测据此记录所用提供商的 base URL（报告的来源）。
func (p Providers) OpenAIEndpoints() []OpenAIEndpoint {
	var out []OpenAIEndpoint
	if key := os.Getenv("ARK_API_KEY"); key != "" {
		out = append(out, OpenAIEndpoint{Name: "ark", Base: EnvOr("ARK_BASE_URL", openaicompat.ArkBaseURL), key: key})
	}
	if key := os.Getenv("TOKENHUB_API_KEY"); key != "" {
		out = append(out, OpenAIEndpoint{Name: "tokenhub", Base: EnvOr("TOKENHUB_BASE_URL", openaicompat.TokenHubBaseURL), key: key})
	}
	if base := os.Getenv("YANSHI_LOCAL_BASE_URL"); base != "" {
		out = append(out, OpenAIEndpoint{Name: "local", Base: base, key: os.Getenv("YANSHI_LOCAL_API_KEY")})
	}
	for _, e := range p.entries {
		out = append(out, OpenAIEndpoint{Name: e.Name, Base: e.BaseURL, key: e.key, headers: e.Headers, effortSuffixes: e.EffortSuffixes, custom: true})
	}
	return out
}

const volcRealtimeProviderName = "volc"

func RealtimeGateway(logger *slog.Logger) *realtime.Gateway {
	gw := realtime.NewGateway()
	if key := os.Getenv("VOLC_SPEECH_API_KEY"); key != "" {
		gw.Register(volcRealtimeProviderName, &volc.Provider{APIKey: key, URL: os.Getenv("VOLC_SPEECH_URL"), Logger: logger})
		logger.Info("realtime provider configured", "provider", volcRealtimeProviderName)
	}
	return gw
}

func EnvOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
