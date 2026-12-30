// Package model defines the public model-gateway, speech, pricing, and quota
// SPIs for Yanshi. Company-cloud deployments can replace model routing,
// authentication, rate limiting, and billing with a unified enterprise LLM gateway.
package model

import (
	"context"
	"encoding/json"
	"log/slog"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/spi"
)

// Role identifies the speaker of a chat message.
type Role string

const (
	RoleUser      Role = "user"
	RoleAssistant Role = "assistant"
	RoleTool      Role = "tool"
)

// ToolCall represents a model-emitted tool invocation.
type ToolCall struct {
	CallID        string `json:"call_id,omitempty"`
	Capability    string `json:"capability,omitempty"`
	ArgumentsJSON string `json:"arguments_json,omitempty"`
}

// Message is a single turn in a model prompt.
type Message struct {
	Role       Role
	Content    []*v2.ContentBlock
	ToolCalls  []*ToolCall
	ToolCallID string
}

// ToolSpec describes a callable tool's JSON schema.
type ToolSpec struct {
	Name        string
	Description string
	InputSchema json.RawMessage
}

// Request carries a chat-completion inference request.
type Request struct {
	Tenant         spi.TenantContext
	Model          string
	System         string
	Messages       []Message
	Tools          []ToolSpec
	MaxTokens      int
	TopLogprobs    int
	Temperature    *float64
	TopP           *float64
	Stop           []string
	ToolChoice     json.RawMessage
	ResponseFormat json.RawMessage
	Seed           *int64
}

// Response carries the final model output and usage accounting.
type Response struct {
	Content      []*v2.ContentBlock
	ToolCalls    []*ToolCall
	Usage        *v2.Usage
	Model        string
	Logprobs     []map[string]float64
	Reasoning    string
	FinishReason string
}

// Delta carries a single streaming text or reasoning chunk.
type Delta struct {
	Text      string
	Reasoning string
}

// Provider executes streaming or non-streaming LLM inference.
type Provider interface {
	Generate(ctx context.Context, req *Request, onDelta func(Delta)) (*Response, error)
}

// SpeechProvider abstracts ASR transcription and TTS synthesis.
type SpeechProvider interface {
	Transcribe(ctx context.Context, audio []byte, mimeType, language string) (string, error)
	Synthesize(ctx context.Context, text, voice, format string) ([]byte, string, error)
}

// PricingSource computes micro-unit cost for model usage under a tenant context.
type PricingSource interface {
	ModelCost(tenant spi.TenantContext, model string, u *v2.Usage) (int64, bool)
}

// QuotaStore enforces per-tenant spend or usage quotas.
type QuotaStore interface {
	CheckQuota(ctx context.Context, tenant spi.TenantContext) error
}

// BuildOptions passes runtime context to a Model Factory.
type BuildOptions struct {
	Production spi.ProductionMode
	Logger     *slog.Logger
}

// Result bundles model-gateway capabilities returned by a Factory.
type Result struct {
	Provider Provider
	Speech   SpeechProvider
	Pricing  PricingSource
	Quotas   QuotaStore
	Close    func(context.Context) error
}

// Factory constructs a model-gateway strategy from YAML v2 strategies.model configuration.
type Factory func(ctx context.Context, cfg spi.RawConfig, opts BuildOptions) (Result, error)
