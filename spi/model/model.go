// Package model defines the public LLM inference, neutral usage-reporting, and
// external quota-checking SPIs for Yanshi.
//
// Company-cloud deployments can plug in a unified enterprise LLM gateway along
// with external QuotaChecker and UsageReporter callbacks, bypassing Yanshi's
// built-in local PriceList and Tier tables completely.
package model

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/spi"
)

// ErrQuotaExceeded indicates an external QuotaChecker rejected the request
// because the tenant exhausted its spend or usage allowance (mapped to HTTP 429).
var ErrQuotaExceeded = spi.NewError("quota_exceeded", "model: tenant quota exceeded", nil)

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

// UsageRecord carries raw vendor-neutral metering facts emitted after model,
// sandbox, realtime call, or loop invocations (no local currency conversion
// or PriceList required).
type UsageRecord struct {
	ID                string
	IdempotencyKey    string
	Tenant            spi.TenantContext
	Kind              string // "model" | "sandbox" | "call" | "speech" | "loop"
	Model             string
	TargetID          string
	InputTokens       uint64
	CachedInputTokens uint64
	OutputTokens      uint64
	SandboxMillis     uint64
	At                time.Time
}

// UsageReporter forwards raw metering facts to an external billing or metering
// platform without requiring local PriceList or Usage tables.
type UsageReporter interface {
	ReportUsage(ctx context.Context, rec UsageRecord) error
}

// QuotaChecker performs pre-admission tenant quota checks against an external
// billing or quota service. Returning ErrQuotaExceeded maps to HTTP 429; any
// other non-nil error fails closed.
type QuotaChecker interface {
	CheckQuota(ctx context.Context, tenant spi.TenantContext) error
}

// BuildOptions passes runtime context to a Model Factory.
type BuildOptions struct {
	Production spi.ProductionMode
	Logger     *slog.Logger
}

// Result bundles model-gateway capabilities returned by a Factory.
type Result struct {
	Provider      Provider
	UsageReporter UsageReporter
	Quotas        QuotaChecker
	Close         func(context.Context) error
}

// Factory constructs a model-gateway strategy from YAML v2 strategies.model configuration.
type Factory func(ctx context.Context, cfg spi.RawConfig, opts BuildOptions) (Result, error)
