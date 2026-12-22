package extloop

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/ids"
	"yanshi/internal/model"
	"yanshi/internal/modelgw"
	"yanshi/internal/tracing"
	"yanshi/internal/usage"
)

// EndpointPath 是模型端点的路径。外部服务把 base URL 配成 <yanshi>/v1/loop，OpenAI 兼容的客户端在其后接
// /chat/completions。它不经 yanshi 的令牌中间件：只接受步令牌（ADR-0063 第 2 条）。
const EndpointPath = "/v1/loop/chat/completions"

// maxEndpointRequest 是一次请求的上限：上下文视图与每步请求相同（含内联的图片与音频）。
const maxEndpointRequest = 32 << 20

// ModelBasePath 是使用 v2 步令牌的模型 HTTP 入口前缀。
const ModelBasePath = "/v1/model"

const DefaultEndpointMax = modelgw.DefaultRemoteMax

// ExecutionModelGrant 是通过 v2 令牌验签与执行状态检查后授权的模型范围。
type ExecutionModelGrant struct {
	SessionID, ExecID, RunID, BusinessLine, EndUser string
	ExecEpoch                                       uint64
	Agent                                           *v1.AgentRef
	ExpiresAt                                       time.Time
	AllowedModels, AllowedSpeech                    []string
}

// Endpoint 提供旧步令牌的兼容路由，并复用 Chat Completions 编解码供 v2 路由使用。
type Endpoint struct {
	Tracer             *tracing.Tracer
	Keys               KeyLookup
	AuthorizeExecution func(context.Context, string) (ExecutionModelGrant, error)
	Agents             modelgw.LoopAgents
	Access             modelgw.LoopAccess
	Gateway            *modelgw.Gateway
	// Now 用于验证旧步令牌。评测时独立于计量时钟。
	Now     func() time.Time
	IDs     ids.Generator
	Logger  *slog.Logger
	OnUsage func(c *StepClaims, model string, u *v1.Usage)
}

// ExecutionGrant 只接受 Ed25519 步令牌，签名与执行绑定由 L0 裁决。
func (e *Endpoint) ExecutionGrant(ctx context.Context, token string) (ExecutionModelGrant, error) {
	if e.AuthorizeExecution == nil {
		return ExecutionModelGrant{}, ErrStepToken
	}
	parsed, _, err := jwt.NewParser().ParseUnverified(token, jwt.MapClaims{})
	if err != nil || parsed.Method != jwt.SigningMethodEdDSA {
		return ExecutionModelGrant{}, ErrStepToken
	}
	return e.AuthorizeExecution(ctx, token)
}

func (g ExecutionModelGrant) Admission() modelgw.Admission {
	key := g.RunID
	if key == "" {
		key = g.ExecID
	}
	return modelgw.Admission{
		Scope: usage.Scope{SessionID: g.SessionID, BusinessLine: g.BusinessLine, EndUser: g.EndUser},
		Agent: g.Agent.GetName() + "@" + g.Agent.GetVersion(), AllowedModels: g.AllowedModels, ExpiresAt: g.ExpiresAt,
		StepKey: fmt.Sprintf("%s/execution/%d", g.ExecID, g.ExecEpoch),
		Stream:  modelgw.Stream{Key: key, SessionID: g.SessionID, ExecID: g.ExecID, Epoch: g.ExecEpoch},
	}
}

func (e *Endpoint) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	e.serveChat(w, r, false)
}

func (e *Endpoint) ServeExecutionChat(w http.ResponseWriter, r *http.Request) {
	e.serveChat(w, r, true)
}

// StreamGenerationHeader 携带调用方分配的代次。缺省时通过断开请求取消。
const StreamGenerationHeader = "X-Yanshi-Stream-Generation"

func StreamGeneration(r *http.Request) (uint64, error) {
	if value := r.Header.Get(StreamGenerationHeader); value != "" {
		n, err := strconv.ParseUint(value, 10, 64)
		if err != nil || n == 0 {
			return 0, ErrStepToken
		}
		return n, nil
	}
	return 0, nil
}

func (e *Endpoint) serveChat(w http.ResponseWriter, r *http.Request, nativeOnly bool) {
	ctx := r.Context()
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || e.Gateway == nil || (e.Keys == nil && e.AuthorizeExecution == nil) {
		writeError(w, http.StatusUnauthorized, "invalid_api_key", "a step token is required")
		return
	}
	now := e.Now
	if now == nil {
		now = time.Now
	}
	var c *StepClaims
	var err error
	if !nativeOnly && e.Keys != nil {
		c, err = VerifyStep(token, e.Keys, now())
	}
	var admission modelgw.Admission
	native := c == nil && e.AuthorizeExecution != nil
	if native {
		var grant ExecutionModelGrant
		grant, err = e.ExecutionGrant(ctx, token)
		if err == nil {
			admission = grant.Admission()
			c = &StepClaims{SessionID: grant.SessionID, RunID: grant.ExecID, BusinessLine: grant.BusinessLine,
				EndUser: grant.EndUser, AgentName: grant.Agent.GetName(), AgentVersion: grant.Agent.GetVersion(),
				RegisteredClaims: jwt.RegisteredClaims{ExpiresAt: jwt.NewNumericDate(grant.ExpiresAt)}}
		}
	}
	if err != nil || c == nil {
		writeError(w, http.StatusUnauthorized, "invalid_api_key", "invalid or expired step token")
		return
	}
	if !native {
		// 旧令牌的时限已由验签和下方的请求 deadline 执行，独立于网关计量时钟。
		admission = modelgw.Admission{
			Scope: usage.Scope{SessionID: c.SessionID, BusinessLine: c.BusinessLine, EndUser: c.EndUser},
			Agent: c.AgentName + "@" + c.AgentVersion, Background: c.Background,
			StepKey: fmt.Sprintf("%s/%d/%d", c.RunID, c.Attempt, c.Turn),
		}
	}
	if nativeOnly {
		generation, err := StreamGeneration(r)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", "invalid stream generation")
			return
		}
		admission.Stream.Generation = generation
	}
	if e.OnUsage != nil {
		admission.OnUsage = func(ref string, u *v1.Usage) { e.OnUsage(c, ref, u) }
	}
	span := e.Tracer.Start(tracing.LoopModel, tracing.Session(c.SessionID), tracing.Run(c.RunID), tracing.Attempt(c.Attempt),
		tracing.Count(tracing.Turn, int(c.Turn)))
	outcome := tracing.Error
	defer func() { span.End(outcome) }()
	ctx, cancel := context.WithDeadline(span.Context(ctx), c.ExpiresAt.Time)
	defer cancel()
	_ = http.NewResponseController(w).SetReadDeadline(c.ExpiresAt.Time)
	admission, err = e.Gateway.Preflight(ctx, admission)
	if err != nil {
		if errors.Is(err, modelgw.ErrDeleted) {
			writeError(w, http.StatusNotFound, "session_deleted", "the session has been deleted")
		} else {
			e.log(ctx, "loop endpoint: deletion check failed", c, err)
			writeError(w, http.StatusServiceUnavailable, "unavailable", "deletion check failed")
		}
		return
	}
	var req chatRequest
	body, err := io.ReadAll(io.LimitReader(r.Body, maxEndpointRequest+1))
	if err != nil || len(body) > maxEndpointRequest || json.Unmarshal(body, &req) != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "unreadable or too large request body")
		return
	}
	denied := "the model is outside the execution grant"
	if !native {
		ref := &v1.AgentRef{Name: c.AgentName, Version: c.AgentVersion}
		admission.AllowedModels, err = modelgw.LoopModels(e.Agents, e.Access, c.BusinessLine, c.Loop, ref)
		if err != nil {
			writeError(w, http.StatusBadRequest, "model_not_allowed", err.Error())
			return
		}
		denied = "the model is not in the agent's loop.models"
	}
	if err := admission.CheckModel(req.Model); err != nil {
		writeError(w, http.StatusBadRequest, "model_not_allowed", denied)
		return
	}
	in, err := req.decode()
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	out := &responder{w: w, model: req.Model, stream: req.Stream,
		usage: req.StreamOptions != nil && req.StreamOptions.IncludeUsage}
	identify := sync.OnceFunc(func() {
		out.id, out.created = "chatcmpl-"+e.IDs(), e.Gateway.Now().Unix()
	})
	var onDelta func(model.Delta)
	if req.Stream {
		onDelta = func(d model.Delta) {
			identify()
			out.delta(d)
		}
	}
	resp, callErr := e.Gateway.Generate(ctx, admission, in, onDelta)
	switch {
	case errors.Is(callErr, modelgw.ErrQuotaCheck):
		writeError(w, http.StatusServiceUnavailable, "unavailable", "quota check failed")
	case errors.Is(callErr, usage.ErrExceeded):
		writeError(w, http.StatusTooManyRequests, "quota_exceeded", "the quota is exhausted; do not retry within this step")
	case errors.Is(callErr, modelgw.ErrSlots):
		outcome = model.TraceOutcome(callErr)
		status, code := modelStatus(ctx, callErr)
		writeError(w, status, code, "the loop endpoint is busy")
	case errors.Is(callErr, modelgw.ErrDeleted):
		out.fail(http.StatusNotFound, "session_deleted")
	case errors.Is(callErr, modelgw.ErrDeletionCheck):
		e.log(ctx, "loop endpoint: deletion check failed", c, callErr)
		out.fail(http.StatusServiceUnavailable, "unavailable")
	case nativeOnly && errors.Is(callErr, context.Canceled):
		outcome = tracing.Canceled
		out.fail(http.StatusGatewayTimeout, "timeout")
	case callErr != nil || resp == nil:
		if callErr != nil {
			outcome = model.TraceOutcome(callErr)
		}
		e.log(ctx, "loop endpoint: model call failed", c, callErr)
		status, code := modelStatus(ctx, callErr)
		out.fail(status, code)
	default:
		identify()
		out.finish(resp)
		outcome = tracing.OK
	}
}

func (e *Endpoint) log(ctx context.Context, msg string, c *StepClaims, err error) {
	if e.Logger != nil {
		e.Logger.WarnContext(ctx, msg, "session", c.SessionID, "run", c.RunID, "err", err)
	}
}

// modelStatus 把调用错误映射为外部服务看得懂的状态与错误码，不带提供商的错误原文（可能回显内容）。
func modelStatus(ctx context.Context, err error) (int, string) {
	switch {
	case errors.Is(err, model.ErrContextOverflow):
		return http.StatusBadRequest, "context_length_exceeded"
	case errors.Is(err, modelgw.ErrStreamControl):
		return http.StatusServiceUnavailable, "unavailable"
	case errors.Is(err, model.ErrBusy):
		return http.StatusServiceUnavailable, "busy"
	case ctx.Err() != nil, errors.Is(err, model.ErrTimeout), errors.Is(err, context.DeadlineExceeded), errors.Is(err, modelgw.ErrExpired):
		return http.StatusGatewayTimeout, "timeout"
	}
	var pe *model.ProviderError
	if errors.As(err, &pe) && pe.Status == http.StatusTooManyRequests {
		return http.StatusTooManyRequests, "rate_limit_exceeded"
	}
	return http.StatusBadGateway, "provider_error"
}

// chatRequest 是 Chat Completions 请求中端点认得的字段；其余（temperature 等采样参数）忽略，由 AgentDef 与提供商决定。
type chatRequest struct {
	Model         string        `json:"model"`
	Messages      []chatMessage `json:"messages"`
	Tools         []chatTool    `json:"tools"`
	Stream        bool          `json:"stream"`
	StreamOptions *struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
	MaxTokens           int `json:"max_tokens"`
	MaxCompletionTokens int `json:"max_completion_tokens"`
	N                   int `json:"n"`
}

type chatMessage struct {
	Role       string          `json:"role"`
	Content    json.RawMessage `json:"content"`
	ToolCalls  []chatToolCall  `json:"tool_calls"`
	ToolCallID string          `json:"tool_call_id"`
}

type chatPart struct {
	Type     string `json:"type"`
	Text     string `json:"text"`
	ImageURL *struct {
		URL string `json:"url"`
	} `json:"image_url"`
	InputAudio *struct {
		Data   string `json:"data"`
		Format string `json:"format"`
	} `json:"input_audio"`
}

type chatToolCall struct {
	Index    *int   `json:"index,omitempty"`
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type chatTool struct {
	Type     string `json:"type"`
	Function struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		Parameters  json.RawMessage `json:"parameters"`
	} `json:"function"`
}

// decode 把请求转成网关的请求。错误信息只描述结构，不引用内容（错误会回给外部服务，也可能进入日志）。
func (r *chatRequest) decode() (*model.Request, error) {
	if r.N > 1 {
		return nil, errors.New("n > 1 is not supported")
	}
	out := &model.Request{Model: r.Model, MaxTokens: r.MaxCompletionTokens}
	if out.MaxTokens == 0 {
		out.MaxTokens = r.MaxTokens
	}
	var system []string
	for i, m := range r.Messages {
		blocks, err := contentBlocks(m.Content, m.Role == "user")
		if err != nil {
			return nil, fmt.Errorf("messages[%d]: %w", i, err)
		}
		switch m.Role {
		case "system", "developer":
			system = append(system, model.Text(blocks))
		case "user":
			out.Messages = append(out.Messages, model.Message{Role: model.RoleUser, Content: blocks})
		case "assistant":
			msg := model.Message{Role: model.RoleAssistant, Content: blocks}
			for _, c := range m.ToolCalls {
				msg.ToolCalls = append(msg.ToolCalls, &v1.ToolCall{CallId: c.ID, Capability: c.Function.Name, ArgumentsJson: c.Function.Arguments})
			}
			out.Messages = append(out.Messages, msg)
		case "tool":
			if m.ToolCallID == "" {
				return nil, fmt.Errorf("messages[%d]: tool_call_id is required", i)
			}
			out.Messages = append(out.Messages, model.Message{Role: model.RoleTool, Content: blocks, ToolCallID: m.ToolCallID})
		default:
			return nil, fmt.Errorf("messages[%d]: unsupported role", i)
		}
	}
	out.System = strings.Join(system, "\n\n")
	for i, t := range r.Tools {
		if t.Type != "function" || t.Function.Name == "" {
			return nil, fmt.Errorf("tools[%d]: only named function tools are supported", i)
		}
		out.Tools = append(out.Tools, model.ToolSpec{Name: t.Function.Name, Description: t.Function.Description, InputSchema: t.Function.Parameters})
	}
	return out, nil
}

// contentBlocks 解析消息内容：字符串，或 text、image_url、input_audio 片段。媒体只在用户消息中、且只接受内联数据
// （data: URL 与 base64）：内核不替外部服务转发远程地址（ADR-0001），每步请求中的媒体本来就是内联的。
func contentBlocks(raw json.RawMessage, allowMedia bool) ([]*v1.ContentBlock, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var text string
	if json.Unmarshal(raw, &text) == nil {
		return model.TextBlocks(text), nil
	}
	var parts []chatPart
	if json.Unmarshal(raw, &parts) != nil {
		return nil, errors.New("content must be a string or an array of parts")
	}
	var out []*v1.ContentBlock
	for _, p := range parts {
		switch {
		case p.Type == "text":
			out = append(out, model.TextBlocks(p.Text)...)
		case p.Type == "image_url" && allowMedia && p.ImageURL != nil:
			mt, data, ok := dataURL(p.ImageURL.URL)
			if !ok || !imageTypes[mt] {
				return nil, errors.New("image_url must be a base64 data: URL of a png, jpeg, webp or gif image")
			}
			out = append(out, &v1.ContentBlock{Kind: &v1.ContentBlock_Media{Media: &v1.Media{MimeType: mt, Data: data}}})
		case p.Type == "input_audio" && allowMedia && p.InputAudio != nil:
			data, err := base64.StdEncoding.DecodeString(p.InputAudio.Data)
			mt := audioTypes[p.InputAudio.Format]
			if err != nil || mt == "" {
				return nil, errors.New("input_audio must carry base64 data in wav, mp3 or m4a")
			}
			out = append(out, &v1.ContentBlock{Kind: &v1.ContentBlock_Media{Media: &v1.Media{MimeType: mt, Data: data}}})
		default:
			return nil, errors.New("unsupported content part")
		}
	}
	return out, nil
}

// 媒体类型只收提供商接口支持的（与 internal/model/openaicompat 发出的一致）。
var (
	imageTypes = map[string]bool{"image/png": true, "image/jpeg": true, "image/webp": true, "image/gif": true}
	audioTypes = map[string]string{"wav": "audio/wav", "mp3": "audio/mpeg", "m4a": "audio/mp4"}
)

func dataURL(u string) (mimeType string, data []byte, ok bool) {
	rest, ok := strings.CutPrefix(u, "data:")
	if !ok {
		return "", nil, false
	}
	meta, enc, ok := strings.Cut(rest, ",")
	mimeType, isBase64 := strings.CutSuffix(meta, ";base64")
	if !ok || !isBase64 {
		return "", nil, false
	}
	data, err := base64.StdEncoding.DecodeString(enc)
	return mimeType, data, err == nil
}

// responder 写回答：非流式为一个 chat.completion，流式为 SSE 的 chat.completion.chunk，以 [DONE] 结束。
type responder struct {
	w       http.ResponseWriter
	model   string
	id      string
	created int64
	stream  bool
	usage   bool
	started bool
	// text 与 reasoning 是已经以增量发出的内容：提供商不流式输出（或只输出了一部分）时，结束前补发其余部分。
	text, reasoning string
}

type outMessage struct {
	Role             string         `json:"role,omitempty"`
	Content          *string        `json:"content,omitempty"`
	ReasoningContent string         `json:"reasoning_content,omitempty"`
	ToolCalls        []chatToolCall `json:"tool_calls,omitempty"`
}

type outChoice struct {
	Index        int         `json:"index"`
	Message      *outMessage `json:"message,omitempty"`
	Delta        *outMessage `json:"delta,omitempty"`
	FinishReason *string     `json:"finish_reason"`
}

type outUsage struct {
	PromptTokens        uint64 `json:"prompt_tokens"`
	CompletionTokens    uint64 `json:"completion_tokens"`
	TotalTokens         uint64 `json:"total_tokens"`
	PromptTokensDetails struct {
		CachedTokens uint64 `json:"cached_tokens"`
	} `json:"prompt_tokens_details"`
}

type outResponse struct {
	ID      string      `json:"id"`
	Object  string      `json:"object"`
	Created int64       `json:"created"`
	Model   string      `json:"model"`
	Choices []outChoice `json:"choices"`
	Usage   *outUsage   `json:"usage,omitempty"`
}

func (o *responder) chunk(choices []outChoice, u *outUsage) {
	if !o.started {
		o.started = true
		o.w.Header().Set("Content-Type", "text/event-stream")
		o.w.Header().Set("Cache-Control", "no-cache")
		o.w.WriteHeader(http.StatusOK)
	}
	b, _ := json.Marshal(outResponse{ID: o.id, Object: "chat.completion.chunk", Created: o.created, Model: o.model, Choices: choices, Usage: u})
	fmt.Fprintf(o.w, "data: %s\n\n", b)
	if f, ok := o.w.(http.Flusher); ok {
		f.Flush()
	}
}

func (o *responder) delta(d model.Delta) {
	o.text += d.Text
	o.reasoning += d.Reasoning
	m := &outMessage{ReasoningContent: d.Reasoning}
	if !o.started {
		m.Role = "assistant"
	}
	if d.Text != "" {
		m.Content = &d.Text
	}
	o.chunk([]outChoice{{Delta: m}}, nil)
}

func (o *responder) finish(resp *model.Response) {
	reason := resp.FinishReason
	if reason == "" {
		reason = "stop"
		if len(resp.ToolCalls) > 0 {
			reason = "tool_calls"
		}
	}
	var calls []chatToolCall
	for i, c := range resp.ToolCalls {
		tc := chatToolCall{ID: c.GetCallId(), Type: "function"}
		tc.Function.Name, tc.Function.Arguments = c.GetCapability(), c.GetArgumentsJson()
		if o.stream {
			tc.Index = &i
		}
		calls = append(calls, tc)
	}
	u := &outUsage{PromptTokens: resp.Usage.GetInputTokens(), CompletionTokens: resp.Usage.GetOutputTokens(),
		TotalTokens: resp.Usage.GetInputTokens() + resp.Usage.GetOutputTokens()}
	u.PromptTokensDetails.CachedTokens = resp.Usage.GetCachedInputTokens()
	if !o.stream {
		m := &outMessage{Role: "assistant", ReasoningContent: resp.Reasoning, ToolCalls: calls}
		if text := model.Text(resp.Content); text != "" || len(calls) == 0 {
			m.Content = &text
		}
		o.w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(o.w).Encode(outResponse{ID: o.id, Object: "chat.completion", Created: o.created, Model: o.model,
			Choices: []outChoice{{Message: m, FinishReason: &reason}}, Usage: u})
		return
	}
	if rest, rr := remainder(model.Text(resp.Content), o.text), remainder(resp.Reasoning, o.reasoning); rest != "" || rr != "" {
		m := &outMessage{ReasoningContent: rr}
		if rest != "" {
			m.Content = &rest
		}
		if !o.started {
			m.Role = "assistant"
		}
		o.chunk([]outChoice{{Delta: m}}, nil)
	}
	if len(calls) > 0 {
		m := &outMessage{ToolCalls: calls}
		if !o.started {
			m.Role = "assistant"
		}
		o.chunk([]outChoice{{Delta: m}}, nil)
	}
	o.chunk([]outChoice{{Delta: &outMessage{}, FinishReason: &reason}}, nil)
	if o.usage {
		o.chunk([]outChoice{}, u)
	}
	fmt.Fprint(o.w, "data: [DONE]\n\n")
}

// remainder 是完整内容中尚未以增量发出的部分。增量与完整内容对不上时（提供商的异常）补发全部：
// 客户端拼出的文字可能重复，但不会少。
func remainder(full, sent string) string {
	if rest, ok := strings.CutPrefix(full, sent); ok {
		return rest
	}
	return full
}

// fail 报告调用失败。流已经开始时状态码已发出，以一个错误事件结束流。
func (o *responder) fail(status int, code string) {
	if !o.started {
		writeError(o.w, status, code, "the model call failed")
		return
	}
	b, _ := json.Marshal(errorBody(code, "the model call failed"))
	fmt.Fprintf(o.w, "data: %s\n\n", b)
}

func errorBody(code, msg string) map[string]any {
	return map[string]any{"error": map[string]string{"message": msg, "type": code, "code": code}}
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(errorBody(code, msg))
}
