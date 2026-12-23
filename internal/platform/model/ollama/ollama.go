// Package ollama 提供本地免密钥 Ollama 推理服务适配器（兼容 OpenAI /v1 接口）。
package ollama

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/model/openaicompat"
)

// DefaultHost 是 Ollama 本地服务默认监听地址。
const DefaultHost = "http://127.0.0.1:11434"

// Provider 封装 Ollama OpenAI 兼容接口，默认无需 API Key。
type Provider struct {
	Host         string
	APIKey       string
	Headers      map[string]string
	Client       *http.Client
	StallTimeout time.Duration
}

var (
	_ model.Provider = (*Provider)(nil)
	_ model.Embedder = (*Provider)(nil)
)

// NormalizeBaseURL 将 OLLAMA_HOST 规整为带 /v1 后缀的基础 URL。
func NormalizeBaseURL(host string) string {
	h := strings.TrimRight(strings.TrimSpace(host), "/")
	if h == "" {
		h = DefaultHost
	}
	if !strings.HasPrefix(h, "http://") && !strings.HasPrefix(h, "https://") {
		h = "http://" + h
	}
	if !strings.HasSuffix(h, "/v1") {
		h += "/v1"
	}
	return h
}

// New 构造 Ollama Provider；host 为空时使用 DefaultHost。
func New(host, apiKey string) *Provider {
	return &Provider{Host: host, APIKey: apiKey}
}

func (p *Provider) compat() *openaicompat.Provider {
	return &openaicompat.Provider{
		BaseURL:      NormalizeBaseURL(p.Host),
		APIKey:       p.APIKey,
		Headers:      p.Headers,
		Client:       p.Client,
		StallTimeout: p.StallTimeout,
	}
}

// Generate 发起流式 Chat Completions 请求；已输出增量后提供商层不会重试。
func (p *Provider) Generate(ctx context.Context, req *model.Request, onDelta func(model.Delta)) (*model.Response, error) {
	return p.compat().Generate(ctx, req, onDelta)
}

// Embed 调用 Ollama /v1/embeddings 接口。
func (p *Provider) Embed(ctx context.Context, modelID string, texts []string) ([][]float32, error) {
	return p.compat().Embed(ctx, modelID, texts)
}
