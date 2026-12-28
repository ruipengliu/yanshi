// Package anthropic 提供零第三方 SDK 的 Anthropic Messages API 流式与工具调用适配器。
package anthropic

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

const (
	// DefaultBaseURL 是 Anthropic Messages API 默认基础地址。
	DefaultBaseURL = "https://api.anthropic.com"
	// APIVersion 是默认请求的 anthropic-version 协议头版本。
	APIVersion = "2023-06-01"

	defaultMaxTokens = 4096
)

// Provider 调用 Anthropic /v1/messages 流式接口；已发出增量后绝不在提供商层重试。
type Provider struct {
	BaseURL      string
	APIKey       string
	Version      string
	Headers      map[string]string
	Client       *http.Client
	StallTimeout time.Duration
}

var _ model.Provider = (*Provider)(nil)

// New 构造 Anthropic Provider；baseURL 为空时使用 DefaultBaseURL。
func New(apiKey, baseURL string) *Provider {
	base := strings.TrimSpace(baseURL)
	if base == "" {
		base = DefaultBaseURL
	}
	return &Provider{BaseURL: base, APIKey: apiKey, Version: APIVersion}
}

type wireRequest struct {
	Model         string          `json:"model"`
	MaxTokens     int             `json:"max_tokens"`
	System        string          `json:"system,omitempty"`
	Messages      []wireMessage   `json:"messages"`
	Tools         []wireTool      `json:"tools,omitempty"`
	ToolChoice    *wireToolChoice `json:"tool_choice,omitempty"`
	Temperature   *float64        `json:"temperature,omitempty"`
	TopP          *float64        `json:"top_p,omitempty"`
	StopSequences []string        `json:"stop_sequences,omitempty"`
	Stream        bool            `json:"stream"`
}

type wireToolChoice struct {
	Type string `json:"type"`
	Name string `json:"name,omitempty"`
}

type wireMessage struct {
	Role    string      `json:"role"`
	Content []wireBlock `json:"content"`
}

type wireBlock struct {
	Type      string      `json:"type"`
	Text      string      `json:"text,omitempty"`
	Source    *wireSource `json:"source,omitempty"`
	ID        string      `json:"id,omitempty"`
	Name      string      `json:"name,omitempty"`
	Input     any         `json:"input,omitempty"`
	ToolUseID string      `json:"tool_use_id,omitempty"`
	Content   string      `json:"content,omitempty"`
}

type wireSource struct {
	Type      string `json:"type"`
	MediaType string `json:"media_type"`
	Data      string `json:"data"`
}

type wireTool struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	InputSchema json.RawMessage `json:"input_schema"`
}

func buildToolChoice(raw json.RawMessage) *wireToolChoice {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return nil
	}
	var mode string
	if json.Unmarshal(raw, &mode) == nil {
		switch mode {
		case "auto":
			return &wireToolChoice{Type: "auto"}
		case "required":
			return &wireToolChoice{Type: "any"}
		case "none":
			return &wireToolChoice{Type: "none"}
		}
		return nil
	}
	var obj struct {
		Type     string `json:"type"`
		Function struct {
			Name string `json:"name"`
		} `json:"function"`
	}
	if json.Unmarshal(raw, &obj) == nil && obj.Type == "function" && obj.Function.Name != "" {
		return &wireToolChoice{Type: "tool", Name: obj.Function.Name}
	}
	return nil
}

func encodeRequest(req *model.Request) ([]byte, error) {
	maxTokens := req.MaxTokens
	if maxTokens <= 0 {
		maxTokens = defaultMaxTokens
	}
	w := wireRequest{
		Model:         req.Model,
		MaxTokens:     maxTokens,
		System:        req.System,
		ToolChoice:    buildToolChoice(req.ToolChoice),
		Temperature:   req.Temperature,
		TopP:          req.TopP,
		StopSequences: req.Stop,
		Stream:        true,
	}
	for _, m := range req.Messages {
		switch m.Role {
		case model.RoleTool:
			blk := wireBlock{
				Type:      "tool_result",
				ToolUseID: m.ToolCallID,
				Content:   model.Text(m.Content),
			}
			// Anthropic 要求连续 tool_result 归并在同一个 user 消息内。
			if n := len(w.Messages); n > 0 && w.Messages[n-1].Role == "user" && len(w.Messages[n-1].Content) > 0 && w.Messages[n-1].Content[0].Type == "tool_result" {
				w.Messages[n-1].Content = append(w.Messages[n-1].Content, blk)
			} else {
				w.Messages = append(w.Messages, wireMessage{Role: "user", Content: []wireBlock{blk}})
			}
		case model.RoleAssistant:
			blocks := contentBlocks(m.Content, false)
			for _, tc := range m.ToolCalls {
				var input any = map[string]any{}
				if raw := strings.TrimSpace(tc.GetArgumentsJson()); raw != "" {
					_ = json.Unmarshal([]byte(raw), &input)
				}
				blocks = append(blocks, wireBlock{
					Type:  "tool_use",
					ID:    tc.GetCallId(),
					Name:  tc.GetCapability(),
					Input: input,
				})
			}
			if len(blocks) > 0 {
				w.Messages = append(w.Messages, wireMessage{Role: "assistant", Content: blocks})
			}
		default:
			blocks := contentBlocks(m.Content, true)
			if len(blocks) > 0 {
				w.Messages = append(w.Messages, wireMessage{Role: "user", Content: blocks})
			}
		}
	}
	for _, t := range req.Tools {
		schema := t.InputSchema
		if len(schema) == 0 {
			schema = json.RawMessage(`{"type":"object"}`)
		}
		w.Tools = append(w.Tools, wireTool{
			Name:        t.Name,
			Description: t.Description,
			InputSchema: schema,
		})
	}
	return json.Marshal(w)
}

func contentBlocks(blocks []*v2.ContentBlock, allowMedia bool) []wireBlock {
	var out []wireBlock
	for _, b := range blocks {
		switch k := b.GetKind().(type) {
		case *v2.ContentBlock_Text:
			if t := k.Text.GetText(); t != "" {
				out = append(out, wireBlock{Type: "text", Text: t})
			}
		case *v2.ContentBlock_UiContext:
			if t := model.UIContextText(k.UiContext); t != "" {
				out = append(out, wireBlock{Type: "text", Text: t})
			}
		case *v2.ContentBlock_Media:
			mime := k.Media.GetMimeType()
			data := k.Media.GetData()
			switch {
			case allowMedia && strings.HasPrefix(mime, "image/") && len(data) > 0:
				out = append(out, wireBlock{
					Type: "image",
					Source: &wireSource{
						Type:      "base64",
						MediaType: mime,
						Data:      base64.StdEncoding.EncodeToString(data),
					},
				})
			case allowMedia && mime == "application/pdf" && len(data) > 0:
				out = append(out, wireBlock{
					Type: "document",
					Source: &wireSource{
						Type:      "base64",
						MediaType: mime,
						Data:      base64.StdEncoding.EncodeToString(data),
					},
				})
			case allowMedia && mime == "text/plain" && len(data) > 0:
				out = append(out, wireBlock{
					Type: "document",
					Source: &wireSource{
						Type:      "text",
						MediaType: mime,
						Data:      string(data),
					},
				})
			default:
				out = append(out, wireBlock{Type: "text", Text: model.DescribeMedia(k.Media)})
			}
		}
	}
	return out
}

type stallReader struct {
	r io.Reader
	t *time.Timer
	d time.Duration
}

func (s *stallReader) Read(b []byte) (int, error) {
	n, err := s.r.Read(b)
	if n > 0 {
		s.t.Reset(s.d)
	}
	return n, err
}

// Generate 发起 Anthropic 流式推理请求，逐段回调 onDelta。
func (p *Provider) Generate(ctx context.Context, req *model.Request, onDelta func(model.Delta)) (*model.Response, error) {
	body, err := encodeRequest(req)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	base := strings.TrimRight(strings.TrimSpace(p.BaseURL), "/")
	if base == "" {
		base = DefaultBaseURL
	}
	headers := make(http.Header)
	for k, v := range p.Headers {
		headers.Set(k, v)
	}
	headers.Set("Content-Type", "application/json")
	headers.Set("Accept", "text/event-stream")
	ver := p.Version
	if ver == "" {
		ver = APIVersion
	}
	headers.Set("anthropic-version", ver)
	if p.APIKey != "" {
		headers.Set("x-api-key", p.APIKey)
	}
	tracing.InjectHTTP(ctx, headers)
	endpoint := model.HTTPEndpoint{BaseURL: base, Client: p.Client}
	resp, err := endpoint.Post(ctx, "/v1/messages", req.Model, headers, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		var perr error = &model.ProviderError{
			Model:      req.Model,
			Status:     resp.StatusCode,
			Code:       model.ErrorCode(b),
			RequestID:  model.SafeCode(resp.Header.Get("request-id")),
			RetryAfter: model.RetryAfter(resp.Header, time.Now()),
		}
		if resp.StatusCode == http.StatusBadRequest && isContextOverflow(string(b)) {
			perr = fmt.Errorf("%w: %w", model.ErrContextOverflow, perr)
		}
		return nil, perr
	}
	stall := p.StallTimeout
	if stall <= 0 {
		stall = 2 * time.Minute
	}
	timer := time.AfterFunc(stall, func() { cancel(model.ErrStalled) })
	defer timer.Stop()
	out, err := decodeStream(&stallReader{r: resp.Body, t: timer, d: stall}, req.Model, onDelta)
	if err != nil && errors.Is(context.Cause(ctx), model.ErrStalled) {
		return nil, fmt.Errorf("model %s: %w (no data for %s)", req.Model, model.ErrStalled, stall)
	}
	return out, err
}

func decodeStream(r io.Reader, modelID string, onDelta func(model.Delta)) (*model.Response, error) {
	out := &model.Response{Model: modelID, Usage: &v2.Usage{}}
	var text, reasoning strings.Builder
	calls := map[int]*model.ToolCall{}
	callArgs := map[int]*strings.Builder{}
	sawStop := false
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := sc.Text()
		data, ok := strings.CutPrefix(line, "data:")
		if !ok {
			continue
		}
		data = strings.TrimSpace(data)
		if data == "" {
			continue
		}
		var ev streamEvent
		if err := json.Unmarshal([]byte(data), &ev); err != nil {
			return nil, fmt.Errorf("model %s: bad stream event: %w", modelID, err)
		}
		switch ev.Type {
		case "error":
			var perr error = &model.ProviderError{Model: modelID, Code: model.ErrorCode([]byte(data))}
			if ev.Error != nil && isContextOverflow(ev.Error.Message) {
				perr = fmt.Errorf("%w: %w", model.ErrContextOverflow, perr)
			}
			return nil, perr
		case "message_start":
			if ev.Message != nil {
				if ev.Message.Model != "" {
					out.Model = ev.Message.Model
				}
				if u := ev.Message.Usage; u != nil {
					// Anthropic 将未命中、命中与写入缓存的输入分开上报，总输入须三者相加，避免低估计费。
					out.Usage.InputTokens = u.InputTokens + u.CacheReadInputTokens + u.CacheCreationInputTokens
					out.Usage.CachedInputTokens = u.CacheReadInputTokens
				}
			}
		case "content_block_start":
			if ev.ContentBlock != nil && ev.ContentBlock.Type == "tool_use" {
				calls[ev.Index] = &model.ToolCall{
					CallId:     ev.ContentBlock.ID,
					Capability: ev.ContentBlock.Name,
				}
				callArgs[ev.Index] = &strings.Builder{}
			}
		case "content_block_delta":
			if ev.Delta == nil {
				continue
			}
			switch ev.Delta.Type {
			case "text_delta":
				if ev.Delta.Text != "" {
					text.WriteString(ev.Delta.Text)
					if onDelta != nil {
						onDelta(model.Delta{Text: ev.Delta.Text})
					}
				}
			case "thinking_delta":
				if ev.Delta.Thinking != "" {
					reasoning.WriteString(ev.Delta.Thinking)
					if onDelta != nil {
						onDelta(model.Delta{Reasoning: ev.Delta.Thinking})
					}
				}
			case "input_json_delta":
				if b := callArgs[ev.Index]; b != nil {
					b.WriteString(ev.Delta.PartialJSON)
				}
			}
		case "message_delta":
			if ev.Delta != nil && ev.Delta.StopReason != "" {
				out.FinishReason = ev.Delta.StopReason
			}
			if ev.Usage != nil {
				if ev.Usage.OutputTokens > 0 {
					out.Usage.OutputTokens = ev.Usage.OutputTokens
				}
				if totalIn := ev.Usage.InputTokens + ev.Usage.CacheReadInputTokens + ev.Usage.CacheCreationInputTokens; totalIn > 0 && out.Usage.InputTokens == 0 {
					out.Usage.InputTokens = totalIn
					out.Usage.CachedInputTokens = ev.Usage.CacheReadInputTokens
				}
			}
		case "message_stop":
			sawStop = true
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("model %s: read stream: %w", modelID, err)
	}
	if !sawStop && out.FinishReason == "" {
		return nil, fmt.Errorf("model %s: %w: stream ended before completion", modelID, io.ErrUnexpectedEOF)
	}
	if text.Len() > 0 {
		out.Content = model.TextBlocks(text.String())
	}
	out.Reasoning = strings.ToValidUTF8(reasoning.String(), "\uFFFD")
	idxs := make([]int, 0, len(calls))
	for idx := range calls {
		idxs = append(idxs, idx)
	}
	sort.Ints(idxs)
	for _, idx := range idxs {
		tc := calls[idx]
		raw := "{}"
		if b := callArgs[idx]; b != nil && strings.TrimSpace(b.String()) != "" {
			raw = b.String()
		}
		tc.ArgumentsJson = raw
		out.ToolCalls = append(out.ToolCalls, tc)
	}
	return out, nil
}

type streamEvent struct {
	Type    string `json:"type"`
	Index   int    `json:"index"`
	Message *struct {
		Model string      `json:"model"`
		Usage *eventUsage `json:"usage"`
	} `json:"message"`
	ContentBlock *struct {
		Type string `json:"type"`
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"content_block"`
	Delta *struct {
		Type        string `json:"type"`
		Text        string `json:"text"`
		Thinking    string `json:"thinking"`
		PartialJSON string `json:"partial_json"`
		StopReason  string `json:"stop_reason"`
	} `json:"delta"`
	Usage *eventUsage `json:"usage"`
	Error *struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	} `json:"error"`
}

type eventUsage struct {
	InputTokens              uint64 `json:"input_tokens"`
	OutputTokens             uint64 `json:"output_tokens"`
	CacheReadInputTokens     uint64 `json:"cache_read_input_tokens"`
	CacheCreationInputTokens uint64 `json:"cache_creation_input_tokens"`
}

func isContextOverflow(body string) bool {
	b := strings.ToLower(body)
	return strings.Contains(b, "prompt is too long") || strings.Contains(b, "context length") || strings.Contains(b, "too many tokens")
}
