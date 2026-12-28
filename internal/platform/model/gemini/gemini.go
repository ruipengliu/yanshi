// Package gemini 提供零第三方 SDK 的 Google Gemini streamGenerateContent SSE 适配器。
package gemini

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

const (
	// DefaultBaseURL 是 Google Gemini Developer API 的默认基础地址。
	DefaultBaseURL         = "https://generativelanguage.googleapis.com/v1beta"
	maxThoughtSigs         = 4096
	skipThoughtSigSentinel = "skip_thought_signature_validator"
)

// Provider 调用 Gemini streamGenerateContent SSE 接口；已输出增量后绝不在提供商层重试。
type Provider struct {
	BaseURL      string
	APIKey       string
	Headers      map[string]string
	Client       *http.Client
	StallTimeout time.Duration

	sigMu       sync.Mutex
	thoughtSigs map[string]string
	sigOrder    []string
}

var _ model.Provider = (*Provider)(nil)

// New 构造 Gemini Provider；baseURL 为空时使用 DefaultBaseURL。
func New(apiKey, baseURL string) *Provider {
	base := strings.TrimSpace(baseURL)
	if base == "" {
		base = DefaultBaseURL
	}
	return &Provider{BaseURL: base, APIKey: apiKey}
}

func (p *Provider) recordThoughtSig(callID, sig string) {
	if p == nil || callID == "" || sig == "" {
		return
	}
	p.sigMu.Lock()
	defer p.sigMu.Unlock()
	if p.thoughtSigs == nil {
		p.thoughtSigs = make(map[string]string)
	}
	if _, exists := p.thoughtSigs[callID]; !exists {
		p.sigOrder = append(p.sigOrder, callID)
		for len(p.sigOrder) > maxThoughtSigs {
			oldest := p.sigOrder[0]
			p.sigOrder = p.sigOrder[1:]
			delete(p.thoughtSigs, oldest)
		}
	}
	p.thoughtSigs[callID] = sig
}

func (p *Provider) lookupThoughtSig(callID string) string {
	if p == nil || callID == "" {
		return ""
	}
	p.sigMu.Lock()
	defer p.sigMu.Unlock()
	return p.thoughtSigs[callID]
}

func newCallID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return "call_" + hex.EncodeToString(b[:])
}

type wireRequest struct {
	SystemInstruction *wireContent    `json:"systemInstruction,omitempty"`
	Contents          []wireContent   `json:"contents"`
	Tools             []wireTool      `json:"tools,omitempty"`
	ToolConfig        *wireToolConfig `json:"toolConfig,omitempty"`
	GenerationConfig  *wireGenCfg     `json:"generationConfig,omitempty"`
}

type wireToolConfig struct {
	FunctionCallingConfig *wireFuncCallingConfig `json:"functionCallingConfig,omitempty"`
}

type wireFuncCallingConfig struct {
	Mode                 string   `json:"mode,omitempty"`
	AllowedFunctionNames []string `json:"allowedFunctionNames,omitempty"`
}

type wireGenCfg struct {
	MaxOutputTokens    int             `json:"maxOutputTokens,omitempty"`
	Temperature        *float64        `json:"temperature,omitempty"`
	TopP               *float64        `json:"topP,omitempty"`
	StopSequences      []string        `json:"stopSequences,omitempty"`
	Seed               *int64          `json:"seed,omitempty"`
	ResponseMIMEType   string          `json:"responseMimeType,omitempty"`
	ResponseJSONSchema json.RawMessage `json:"responseJsonSchema,omitempty"`
}

type wireContent struct {
	Role  string     `json:"role,omitempty"`
	Parts []wirePart `json:"parts"`
}

type wirePart struct {
	Text             string            `json:"text,omitempty"`
	Thought          bool              `json:"thought,omitempty"`
	ThoughtSignature string            `json:"thoughtSignature,omitempty"`
	InlineData       *wireBlob         `json:"inlineData,omitempty"`
	FileData         *wireFileData     `json:"fileData,omitempty"`
	FunctionCall     *wireFuncCall     `json:"functionCall,omitempty"`
	FunctionResponse *wireFuncResponse `json:"functionResponse,omitempty"`
}

type wireBlob struct {
	MimeType string `json:"mimeType"`
	Data     string `json:"data"`
}

type wireFileData struct {
	MimeType string `json:"mimeType,omitempty"`
	FileURI  string `json:"fileUri"`
}

type wireFuncCall struct {
	ID   string         `json:"id,omitempty"`
	Name string         `json:"name"`
	Args map[string]any `json:"args,omitempty"`
}

type wireFuncResponse struct {
	ID       string         `json:"id,omitempty"`
	Name     string         `json:"name"`
	Response map[string]any `json:"response"`
}

type wireTool struct {
	FunctionDeclarations []wireFuncDecl `json:"functionDeclarations"`
}

type wireFuncDecl struct {
	Name                 string          `json:"name"`
	Description          string          `json:"description,omitempty"`
	ParametersJSONSchema json.RawMessage `json:"parametersJsonSchema,omitempty"`
}

func buildGenCfg(req *model.Request) *wireGenCfg {
	cfg := &wireGenCfg{
		MaxOutputTokens: req.MaxTokens,
		Temperature:     req.Temperature,
		TopP:            req.TopP,
		StopSequences:   req.Stop,
		Seed:            req.Seed,
	}
	has := req.MaxTokens > 0 || req.Temperature != nil || req.TopP != nil || len(req.Stop) > 0 || req.Seed != nil
	if raw := bytes.TrimSpace(req.ResponseFormat); len(raw) > 0 && !bytes.Equal(raw, []byte("null")) {
		var rf struct {
			Type       string `json:"type"`
			JSONSchema struct {
				Schema json.RawMessage `json:"schema"`
			} `json:"json_schema"`
		}
		if json.Unmarshal(raw, &rf) == nil {
			switch rf.Type {
			case "json_object":
				cfg.ResponseMIMEType = "application/json"
				has = true
			case "json_schema":
				cfg.ResponseMIMEType = "application/json"
				if schema := bytes.TrimSpace(rf.JSONSchema.Schema); len(schema) > 0 && !bytes.Equal(schema, []byte("null")) {
					cfg.ResponseJSONSchema = schema
				}
				has = true
			}
		}
	}
	if !has {
		return nil
	}
	return cfg
}

func buildToolConfig(raw json.RawMessage) *wireToolConfig {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return nil
	}
	var mode string
	if json.Unmarshal(raw, &mode) == nil {
		switch mode {
		case "none":
			return &wireToolConfig{FunctionCallingConfig: &wireFuncCallingConfig{Mode: "NONE"}}
		case "auto":
			return &wireToolConfig{FunctionCallingConfig: &wireFuncCallingConfig{Mode: "AUTO"}}
		case "required":
			return &wireToolConfig{FunctionCallingConfig: &wireFuncCallingConfig{Mode: "ANY"}}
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
		return &wireToolConfig{FunctionCallingConfig: &wireFuncCallingConfig{
			Mode:                 "ANY",
			AllowedFunctionNames: []string{obj.Function.Name},
		}}
	}
	return nil
}

func (p *Provider) encodeRequest(req *model.Request) ([]byte, error) {
	w := wireRequest{}
	if req.System != "" {
		w.SystemInstruction = &wireContent{Parts: []wirePart{{Text: req.System}}}
	}
	w.GenerationConfig = buildGenCfg(req)
	w.ToolConfig = buildToolConfig(req.ToolChoice)
	callNames := map[string]string{}
	for _, m := range req.Messages {
		switch m.Role {
		case model.RoleAssistant:
			parts := contentParts(m.Content, false)
			for i, tc := range m.ToolCalls {
				callNames[tc.GetCallId()] = tc.GetCapability()
				args := map[string]any{}
				if raw := strings.TrimSpace(tc.GetArgumentsJson()); raw != "" {
					_ = json.Unmarshal([]byte(raw), &args)
				}
				sig := p.lookupThoughtSig(tc.GetCallId())
				if sig == "" && i == 0 {
					// 跨实例或缓存淘汰后缺少原始签名时，仅在首个函数调用附带占位哨兵，避免 HTTP 400。
					sig = skipThoughtSigSentinel
				}
				parts = append(parts, wirePart{
					ThoughtSignature: sig,
					FunctionCall:     &wireFuncCall{ID: tc.GetCallId(), Name: tc.GetCapability(), Args: args},
				})
			}
			if len(parts) > 0 {
				w.Contents = append(w.Contents, wireContent{Role: "model", Parts: parts})
			}
		case model.RoleTool:
			name := callNames[m.ToolCallID]
			if name == "" {
				name = m.ToolCallID
			}
			w.Contents = append(w.Contents, wireContent{
				Role: "user",
				Parts: []wirePart{{
					FunctionResponse: &wireFuncResponse{
						ID:       m.ToolCallID,
						Name:     name,
						Response: map[string]any{"output": model.Text(m.Content)},
					},
				}},
			})
		default:
			parts := contentParts(m.Content, true)
			if len(parts) > 0 {
				w.Contents = append(w.Contents, wireContent{Role: "user", Parts: parts})
			}
		}
	}
	if len(req.Tools) > 0 {
		decls := make([]wireFuncDecl, 0, len(req.Tools))
		for _, t := range req.Tools {
			decls = append(decls, wireFuncDecl{
				Name:                 t.Name,
				Description:          t.Description,
				ParametersJSONSchema: t.InputSchema,
			})
		}
		w.Tools = []wireTool{{FunctionDeclarations: decls}}
	}
	return json.Marshal(w)
}

func supportsInlineMedia(mime string) bool {
	return strings.HasPrefix(mime, "image/") || strings.HasPrefix(mime, "audio/") || mime == "application/pdf"
}

func contentParts(blocks []*v2.ContentBlock, allowMedia bool) []wirePart {
	var out []wirePart
	for _, b := range blocks {
		switch k := b.GetKind().(type) {
		case *v2.ContentBlock_Text:
			if t := k.Text.GetText(); t != "" {
				out = append(out, wirePart{Text: t})
			}
		case *v2.ContentBlock_UiContext:
			if t := model.UIContextText(k.UiContext); t != "" {
				out = append(out, wirePart{Text: t})
			}
		case *v2.ContentBlock_Media:
			mime := k.Media.GetMimeType()
			if allowMedia && supportsInlineMedia(mime) && len(k.Media.GetData()) > 0 {
				out = append(out, wirePart{
					InlineData: &wireBlob{
						MimeType: mime,
						Data:     base64.StdEncoding.EncodeToString(k.Media.GetData()),
					},
				})
			} else if allowMedia && strings.HasPrefix(mime, "audio/") && (strings.HasPrefix(k.Media.GetUri(), "https://") || strings.HasPrefix(k.Media.GetUri(), "http://")) {
				out = append(out, wirePart{
					FileData: &wireFileData{MimeType: mime, FileURI: k.Media.GetUri()},
				})
			} else {
				out = append(out, wirePart{Text: model.DescribeMedia(k.Media)})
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

// Generate 发起 Gemini streamGenerateContent SSE 请求，逐段回调 onDelta。
func (p *Provider) Generate(ctx context.Context, req *model.Request, onDelta func(model.Delta)) (*model.Response, error) {
	body, err := p.encodeRequest(req)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	base := strings.TrimRight(strings.TrimSpace(p.BaseURL), "/")
	if base == "" {
		base = DefaultBaseURL
	}
	path := "/models/" + url.PathEscape(req.Model) + ":streamGenerateContent?alt=sse"
	headers := make(http.Header)
	for k, v := range p.Headers {
		headers.Set(k, v)
	}
	headers.Set("Content-Type", "application/json")
	headers.Set("Accept", "text/event-stream")
	if p.APIKey != "" {
		headers.Set("x-goog-api-key", p.APIKey)
	}
	tracing.InjectHTTP(ctx, headers)
	endpoint := model.HTTPEndpoint{BaseURL: base, Client: p.Client}
	resp, err := endpoint.Post(ctx, path, req.Model, headers, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		reqID := resp.Header.Get("x-goog-request-id")
		if reqID == "" {
			reqID = resp.Header.Get("X-Request-Id")
		}
		var perr error = &model.ProviderError{
			Model:      req.Model,
			Status:     resp.StatusCode,
			Code:       model.ErrorCode(b),
			RequestID:  model.SafeCode(reqID),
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
	out, err := p.decodeStream(&stallReader{r: resp.Body, t: timer, d: stall}, req.Model, onDelta)
	if err != nil && errors.Is(context.Cause(ctx), model.ErrStalled) {
		return nil, fmt.Errorf("model %s: %w (no data for %s)", req.Model, model.ErrStalled, stall)
	}
	return out, err
}

func (p *Provider) decodeStream(r io.Reader, modelID string, onDelta func(model.Delta)) (*model.Response, error) {
	out := &model.Response{Model: modelID, Usage: &v2.Usage{}}
	var text, reasoning strings.Builder
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		data, ok := strings.CutPrefix(sc.Text(), "data:")
		if !ok {
			continue
		}
		data = strings.TrimSpace(data)
		if data == "" || data == "[DONE]" {
			continue
		}
		var chunk streamChunk
		if err := json.Unmarshal([]byte(data), &chunk); err != nil {
			return nil, fmt.Errorf("model %s: bad stream chunk: %w", modelID, err)
		}
		if chunk.Error != nil {
			var perr error = &model.ProviderError{Model: modelID, Code: model.ErrorCode([]byte(data))}
			if isContextOverflow(chunk.Error.Message) {
				perr = fmt.Errorf("%w: %w", model.ErrContextOverflow, perr)
			}
			return nil, perr
		}
		if chunk.ModelVersion != "" {
			out.Model = chunk.ModelVersion
		}
		if u := chunk.UsageMetadata; u != nil {
			// Gemini 的 thoughtsTokenCount 按输出计费且独立于 candidatesTokenCount，须合并入 OutputTokens。
			out.Usage = &v2.Usage{
				InputTokens:       u.PromptTokenCount,
				OutputTokens:      u.CandidatesTokenCount + u.ThoughtsTokenCount,
				CachedInputTokens: u.CachedContentTokenCount,
				ReasoningTokens:   u.ThoughtsTokenCount,
			}
		}
		for _, cand := range chunk.Candidates {
			if cand.FinishReason != "" {
				out.FinishReason = strings.ToLower(cand.FinishReason)
			}
			if cand.Content == nil {
				continue
			}
			for _, part := range cand.Content.Parts {
				if part.FunctionCall != nil {
					id := part.FunctionCall.ID
					if id == "" {
						id = newCallID()
					}
					if part.ThoughtSignature != "" {
						p.recordThoughtSig(id, part.ThoughtSignature)
					}
					argsBytes := []byte("{}")
					if len(part.FunctionCall.Args) > 0 {
						if b, err := json.Marshal(part.FunctionCall.Args); err == nil {
							argsBytes = b
						}
					}
					out.ToolCalls = append(out.ToolCalls, &model.ToolCall{
						CallId:        id,
						Capability:    part.FunctionCall.Name,
						ArgumentsJson: string(argsBytes),
					})
					continue
				}
				if part.Text == "" {
					continue
				}
				if part.Thought {
					reasoning.WriteString(part.Text)
					if onDelta != nil {
						onDelta(model.Delta{Reasoning: part.Text})
					}
				} else {
					text.WriteString(part.Text)
					if onDelta != nil {
						onDelta(model.Delta{Text: part.Text})
					}
				}
			}
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("model %s: read stream: %w", modelID, err)
	}
	if out.FinishReason == "" {
		return nil, fmt.Errorf("model %s: %w: stream ended without finishReason", modelID, io.ErrUnexpectedEOF)
	}
	if text.Len() > 0 {
		out.Content = model.TextBlocks(text.String())
	}
	out.Reasoning = strings.ToValidUTF8(reasoning.String(), "\uFFFD")
	return out, nil
}

type streamChunk struct {
	ModelVersion string `json:"modelVersion"`
	Candidates   []struct {
		Content      *wireContent `json:"content"`
		FinishReason string       `json:"finishReason"`
	} `json:"candidates"`
	UsageMetadata *struct {
		PromptTokenCount        uint64 `json:"promptTokenCount"`
		CandidatesTokenCount    uint64 `json:"candidatesTokenCount"`
		CachedContentTokenCount uint64 `json:"cachedContentTokenCount"`
		ThoughtsTokenCount      uint64 `json:"thoughtsTokenCount"`
	} `json:"usageMetadata"`
	Error *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Status  string `json:"status"`
	} `json:"error"`
}

func isContextOverflow(body string) bool {
	b := strings.ToLower(body)
	return strings.Contains(b, "token count exceeds") || strings.Contains(b, "maximum context") || strings.Contains(b, "context length")
}
