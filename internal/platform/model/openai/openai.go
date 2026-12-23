// Package openai 提供基于 OpenAI Chat Completions API 的默认模型适配器。
package openai

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/model/openaicompat"
)

// DefaultBaseURL 是 OpenAI 官方 API 的默认基础地址。
const DefaultBaseURL = "https://api.openai.com/v1"

// Provider 封装 OpenAI Chat Completions 与 Embeddings 接口，复用 openaicompat 的流式与工具调用实现。
type Provider struct {
	BaseURL      string
	APIKey       string
	Headers      map[string]string
	Client       *http.Client
	StallTimeout time.Duration
}

var (
	_ model.Provider = (*Provider)(nil)
	_ model.Embedder = (*Provider)(nil)
)

// New 构造 OpenAI Provider；baseURL 为空时使用 DefaultBaseURL。
func New(apiKey, baseURL string) *Provider {
	base := strings.TrimSpace(baseURL)
	if base == "" {
		base = DefaultBaseURL
	}
	return &Provider{BaseURL: base, APIKey: apiKey}
}

func (p *Provider) compat() *openaicompat.Provider {
	base := strings.TrimSpace(p.BaseURL)
	if base == "" {
		base = DefaultBaseURL
	}
	return &openaicompat.Provider{
		BaseURL:      base,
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

// Embed 调用 OpenAI /embeddings 接口。
func (p *Provider) Embed(ctx context.Context, modelID string, texts []string) ([][]float32, error) {
	return p.compat().Embed(ctx, modelID, texts)
}
