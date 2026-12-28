package modelapi

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// ErrStepToken 表示步令牌缺失、格式无效、签名不匹配或已过期。
var ErrStepToken = tracing.NewError("invalid_step_token", "invalid or expired step token")

// maxEndpointRequest 是一次请求的上限：上下文视图与每步请求相同（含内联的图片与音频）。
const maxEndpointRequest = 32 << 20

// ModelBasePath 是使用 v2 步令牌的模型 HTTP 入口前缀。
const ModelBasePath = "/v2/model"

// StreamGenerationHeader 携带调用方分配的代次。缺省时通过断开请求取消。
const StreamGenerationHeader = "X-Yanshi-Stream-Generation"

const DefaultEndpointMax = modelgw.DefaultRemoteMax

// ExecutionModelGrant 是通过 v2 令牌验签与执行状态检查后授权的模型范围。
type ExecutionModelGrant struct {
	SessionID, ExecID, BusinessLine, EndUser string
	ExecEpoch, ThroughSeq                    uint64
	Target                                   *v2.TargetRef
	ExpiresAt                                time.Time
	AllowedModels, AllowedSpeech             []string
	// WatchDelta 为流式增量订阅权威与会话事件变更信号，避免逐 token 查库。
	WatchDelta func(context.Context) policy.AuthorityWatch
	recheck    func(context.Context) error
}

// Endpoint 提供纯 v2 步令牌模型网关 HTTP 入口（chat/completions、语音与流取消共用鉴权回调）。
type Endpoint struct {
	Tracer *tracing.Tracer
	// VerifyStepToken 非 nil 时先做无数据库开销的签名与有效期校验，用于在读库前执行限流。
	VerifyStepToken    func(token string) (businessLine, endUser string, err error)
	AuthorizeExecution func(context.Context, string) (ExecutionModelGrant, error)
	Gateway            *modelgw.Gateway
	IDs                ids.Generator
	// AllowRequest 非 nil 时在步令牌鉴权通过后按业务线与用户执行限流。
	AllowRequest func(businessLine, endUser string) bool
	Logger       *slog.Logger
}

// ExecutionGrant 交由 L0/L1 裁决回调校验 Ed25519 步令牌、签名及执行绑定。
func (e *Endpoint) ExecutionGrant(ctx context.Context, token string) (ExecutionModelGrant, error) {
	if e == nil || e.AuthorizeExecution == nil || strings.TrimSpace(token) == "" {
		return ExecutionModelGrant{}, ErrStepToken
	}
	grant, err := e.AuthorizeExecution(ctx, token)
	if err != nil {
		return ExecutionModelGrant{}, err
	}
	// 读正文、排队与审核都可能跨越一次撤权。复核只确认原授权，不允许换身份或改用新授权。
	original := grant
	original.Target = proto.CloneOf(grant.Target)
	original.AllowedModels = slices.Clone(grant.AllowedModels)
	original.AllowedSpeech = slices.Clone(grant.AllowedSpeech)
	grant.recheck = func(check context.Context) error {
		current, err := e.AuthorizeExecution(check, token)
		if err != nil || !original.sameGrant(current) {
			return ErrStepToken
		}
		return nil
	}
	return grant, nil
}

func (g ExecutionModelGrant) sameGrant(other ExecutionModelGrant) bool {
	return g.SessionID == other.SessionID && g.ExecID == other.ExecID && g.ExecEpoch == other.ExecEpoch &&
		g.ThroughSeq != 0 && g.ThroughSeq == other.ThroughSeq &&
		g.BusinessLine == other.BusinessLine && g.EndUser == other.EndUser && g.ExpiresAt.Equal(other.ExpiresAt) &&
		proto.Equal(g.Target, other.Target) && slices.Equal(g.AllowedModels, other.AllowedModels) &&
		slices.Equal(g.AllowedSpeech, other.AllowedSpeech)
}

func (g ExecutionModelGrant) Admission() modelgw.Admission {
	targetLabel := g.Target.GetTargetId()
	if v := g.Target.GetVersion(); v != "" {
		targetLabel += "@" + v
	}
	return modelgw.Admission{
		Scope:         usage.Scope{SessionID: g.SessionID, BusinessLine: g.BusinessLine, EndUser: g.EndUser},
		TargetID:      targetLabel,
		AllowedModels: g.AllowedModels,
		Reauthorize:   g.recheck,
		WatchDelta:    g.WatchDelta,
		ExpiresAt:     g.ExpiresAt,
		StepKey:       fmt.Sprintf("%s/execution/%d", g.ExecID, g.ExecEpoch),
		Stream:        modelgw.Stream{Key: g.ExecID, SessionID: g.SessionID, ExecID: g.ExecID, Epoch: g.ExecEpoch},
	}
}

func (e *Endpoint) ServeExecutionChat(w http.ResponseWriter, r *http.Request) {
	e.ServeExecutionChatLimited(w, r, e.AllowRequest)
}

// ServeExecutionChatLimited 在入口鉴权后只扣一次限流配额，外发时仍须复核步令牌。
func (e *Endpoint) ServeExecutionChatLimited(w http.ResponseWriter, r *http.Request, allow func(businessLine, endUser string) bool) {
	ctx := r.Context()
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || e.Gateway == nil || e.AuthorizeExecution == nil {
		writeError(w, http.StatusUnauthorized, "invalid_api_key", "a step token is required")
		return
	}
	rateChecked := false
	if allow != nil && e.VerifyStepToken != nil {
		bl, eu, err := e.VerifyStepToken(token)
		if err != nil {
			writeError(w, http.StatusUnauthorized, "invalid_api_key", "invalid or expired step token")
			return
		}
		if !allow(bl, eu) {
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusTooManyRequests, "rate_limited", "rate limit exceeded")
			return
		}
		rateChecked = true
	}
	grant, err := e.ExecutionGrant(ctx, token)
	if err != nil {
		writeError(w, http.StatusUnauthorized, "invalid_api_key", "invalid or expired step token")
		return
	}
	if !rateChecked && allow != nil && !allow(grant.BusinessLine, grant.EndUser) {
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, "rate_limited", "rate limit exceeded")
		return
	}
	admission := grant.Admission()
	generation, err := StreamGeneration(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "invalid stream generation")
		return
	}
	admission.Stream.Generation = generation
	span, ctx := e.Tracer.StartWithRemote(ctx, tracing.LoopModel, tracing.Session(grant.SessionID), tracing.Exec(grant.ExecID), tracing.ExecEpoch(grant.ExecEpoch))
	outcome := tracing.Error
	defer func() { span.End(outcome) }()
	ctx, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
	defer cancel()
	_ = http.NewResponseController(w).SetReadDeadline(grant.ExpiresAt)
	admission, err = e.Gateway.Preflight(ctx, admission)
	if err != nil {
		if errors.Is(err, modelgw.ErrDeleted) {
			writeError(w, http.StatusNotFound, "session_deleted", "the session has been deleted")
		} else {
			e.log(ctx, "model endpoint: deletion check failed", grant, err)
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
	if err := admission.CheckModel(req.Model); err != nil {
		writeError(w, http.StatusBadRequest, "model_not_allowed", "the model is outside the execution grant")
		return
	}
	in, err := req.decode()
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	genCtx, abortGen := context.WithCancel(ctx)
	defer abortGen()
	rc := http.NewResponseController(w)
	out := &responder{w: w, rc: rc, abort: abortGen, model: req.Model, stream: req.Stream,
		usage: req.StreamOptions != nil && req.StreamOptions.IncludeUsage}
	defer func() { _ = out.rc.SetWriteDeadline(time.Time{}) }()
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
	resp, callErr := e.Gateway.Generate(genCtx, admission, in, onDelta)
	switch {
	case errors.Is(callErr, ErrStepToken):
		out.fail(http.StatusUnauthorized, "invalid_api_key")
	case errors.Is(callErr, modelgw.ErrQuotaCheck):
		writeError(w, http.StatusServiceUnavailable, "unavailable", "quota check failed")
	case errors.Is(callErr, usage.ErrExceeded):
		writeError(w, http.StatusTooManyRequests, "quota_exceeded", "the quota is exhausted; do not retry within this step")
	case errors.Is(callErr, modelgw.ErrSlots):
		outcome = model.TraceOutcome(callErr)
		status, code := modelStatus(ctx, callErr)
		writeError(w, status, code, "the model endpoint is busy")
	case errors.Is(callErr, modelgw.ErrDeleted):
		out.fail(http.StatusNotFound, "session_deleted")
	case errors.Is(callErr, modelgw.ErrDeletionCheck):
		e.log(ctx, "model endpoint: deletion check failed", grant, callErr)
		out.fail(http.StatusServiceUnavailable, "unavailable")
	case errors.Is(callErr, context.Canceled):
		outcome = tracing.Canceled
		out.fail(http.StatusGatewayTimeout, "timeout")
	case callErr != nil || resp == nil:
		if callErr != nil {
			outcome = model.TraceOutcome(callErr)
		}
		e.log(ctx, "model endpoint: model call failed", grant, callErr)
		status, code := modelStatus(ctx, callErr)
		out.fail(status, code)
	default:
		identify()
		out.finish(resp)
		outcome = tracing.OK
	}
}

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

func (e *Endpoint) CancelStream(ctx context.Context, g ExecutionModelGrant, key string, gen uint64) error {
	stream := g.Admission().Stream
	stream.Generation = gen
	if gen == 0 || key != stream.Key {
		return modelstream.ErrMissing
	}
	return e.Gateway.CancelScoped(ctx, stream)
}

func (e *Endpoint) log(ctx context.Context, msg string, g ExecutionModelGrant, err error) {
	if e.Logger != nil {
		e.Logger.WarnContext(ctx, msg, "session", g.SessionID, "exec", g.ExecID, "err_code", tracing.ErrorCode(err))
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

type chatRequest struct {
	Model         string        `json:"model"`
	Messages      []chatMessage `json:"messages"`
	Tools         []chatTool    `json:"tools"`
	Stream        bool          `json:"stream"`
	StreamOptions *struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
	MaxTokens           int             `json:"max_tokens"`
	MaxCompletionTokens int             `json:"max_completion_tokens"`
	N                   int             `json:"n"`
	Temperature         *float64        `json:"temperature,omitempty"`
	TopP                *float64        `json:"top_p,omitempty"`
	Stop                json.RawMessage `json:"stop,omitempty"`
	ToolChoice          json.RawMessage `json:"tool_choice,omitempty"`
	ResponseFormat      json.RawMessage `json:"response_format,omitempty"`
	Seed                *int64          `json:"seed,omitempty"`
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

const maxStopSequences = 16

func (r *chatRequest) decode() (*model.Request, error) {
	if r.N > 1 {
		return nil, errors.New("n > 1 is not supported")
	}
	out := &model.Request{Model: r.Model, MaxTokens: r.MaxCompletionTokens, Seed: r.Seed}
	if out.MaxTokens == 0 {
		out.MaxTokens = r.MaxTokens
	}
	if r.Temperature != nil {
		if math.IsNaN(*r.Temperature) || math.IsInf(*r.Temperature, 0) || *r.Temperature < 0 || *r.Temperature > 2 {
			return nil, errors.New("temperature must be between 0 and 2")
		}
		v := *r.Temperature
		out.Temperature = &v
	}
	if r.TopP != nil {
		if math.IsNaN(*r.TopP) || math.IsInf(*r.TopP, 0) || *r.TopP < 0 || *r.TopP > 1 {
			return nil, errors.New("top_p must be between 0 and 1")
		}
		v := *r.TopP
		out.TopP = &v
	}
	if stop, err := decodeStop(r.Stop); err != nil {
		return nil, err
	} else if len(stop) > 0 {
		out.Stop = stop
	}
	if tc, err := decodeToolChoice(r.ToolChoice); err != nil {
		return nil, err
	} else if len(tc) > 0 {
		out.ToolChoice = tc
	}
	if rf, err := decodeResponseFormat(r.ResponseFormat); err != nil {
		return nil, err
	} else if len(rf) > 0 {
		out.ResponseFormat = rf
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
				msg.ToolCalls = append(msg.ToolCalls, &model.ToolCall{CallId: c.ID, Capability: c.Function.Name, ArgumentsJson: c.Function.Arguments})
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

func decodeStop(raw json.RawMessage) ([]string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	var single string
	if json.Unmarshal(trimmed, &single) == nil {
		if single == "" {
			return nil, errors.New("stop sequence must not be empty")
		}
		return []string{single}, nil
	}
	var many []string
	if err := json.Unmarshal(trimmed, &many); err != nil {
		return nil, errors.New("stop must be a string or an array of strings")
	}
	if len(many) > maxStopSequences {
		return nil, fmt.Errorf("stop supports at most %d sequences", maxStopSequences)
	}
	for _, s := range many {
		if s == "" {
			return nil, errors.New("stop sequence must not be empty")
		}
	}
	return many, nil
}

func decodeToolChoice(raw json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	var mode string
	if json.Unmarshal(trimmed, &mode) == nil {
		switch mode {
		case "none", "auto", "required":
			return trimmed, nil
		default:
			return nil, errors.New("tool_choice string must be none, auto, or required")
		}
	}
	var obj struct {
		Type     string `json:"type"`
		Function *struct {
			Name string `json:"name"`
		} `json:"function"`
	}
	if err := json.Unmarshal(trimmed, &obj); err != nil || obj.Type != "function" || obj.Function == nil || obj.Function.Name == "" {
		return nil, errors.New("tool_choice must be none/auto/required or a named function selector")
	}
	return trimmed, nil
}

func decodeResponseFormat(raw json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	var obj struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(trimmed, &obj); err != nil || obj.Type == "" {
		return nil, errors.New("response_format must be a JSON object with a non-empty type")
	}
	return trimmed, nil
}

func contentBlocks(raw json.RawMessage, allowMedia bool) ([]*v2.ContentBlock, error) {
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
	var out []*v2.ContentBlock
	for _, p := range parts {
		switch {
		case p.Type == "text":
			out = append(out, model.TextBlocks(p.Text)...)
		case p.Type == "image_url" && allowMedia && p.ImageURL != nil:
			mt, data, ok := dataURL(p.ImageURL.URL)
			if !ok || !imageTypes[mt] {
				return nil, errors.New("image_url must be a base64 data: URL of a png, jpeg, webp or gif image")
			}
			out = append(out, &v2.ContentBlock{Kind: &v2.ContentBlock_Media{Media: &v2.Media{MimeType: mt, Data: data}}})
		case p.Type == "input_audio" && allowMedia && p.InputAudio != nil:
			data, err := base64.StdEncoding.DecodeString(p.InputAudio.Data)
			mt := audioTypes[p.InputAudio.Format]
			if err != nil || mt == "" {
				return nil, errors.New("input_audio must carry base64 data in wav, mp3 or m4a")
			}
			out = append(out, &v2.ContentBlock{Kind: &v2.ContentBlock_Media{Media: &v2.Media{MimeType: mt, Data: data}}})
		default:
			return nil, errors.New("unsupported content part")
		}
	}
	return out, nil
}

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

const sseWriteTimeout = 30 * time.Second

type responder struct {
	w               http.ResponseWriter
	rc              *http.ResponseController
	abort           context.CancelFunc
	writeErr        error
	model           string
	id              string
	created         int64
	stream          bool
	usage           bool
	started         bool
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

func (o *responder) appendChunk(buf []byte, choices []outChoice, u *outUsage) []byte {
	b, _ := json.Marshal(outResponse{ID: o.id, Object: "chat.completion.chunk", Created: o.created, Model: o.model, Choices: choices, Usage: u})
	buf = append(buf, "data: "...)
	buf = append(buf, b...)
	return append(buf, '\n', '\n')
}

func (o *responder) setWriteDeadline() {
	if o.rc != nil {
		_ = o.rc.SetWriteDeadline(time.Now().Add(sseWriteTimeout))
	}
}

func (o *responder) send(data []byte) {
	if o.writeErr != nil {
		return
	}
	if !o.started {
		o.started = true
		o.w.Header().Set("Content-Type", "text/event-stream")
		o.w.Header().Set("Cache-Control", "no-cache")
		o.w.WriteHeader(http.StatusOK)
	}
	o.setWriteDeadline()
	if _, err := o.w.Write(data); err != nil {
		o.writeErr = err
		if o.abort != nil {
			o.abort()
		}
		return
	}
	if f, ok := o.w.(http.Flusher); ok {
		f.Flush()
	}
}

func (o *responder) delta(d model.Delta) {
	if o.writeErr != nil {
		return
	}
	o.text += d.Text
	o.reasoning += d.Reasoning
	m := &outMessage{ReasoningContent: d.Reasoning}
	if !o.started {
		m.Role = "assistant"
	}
	if d.Text != "" {
		m.Content = &d.Text
	}
	o.send(o.appendChunk(nil, []outChoice{{Delta: m}}, nil))
}

func (o *responder) finish(resp *model.Response) {
	if o.writeErr != nil {
		return
	}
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
		o.setWriteDeadline()
		_ = json.NewEncoder(o.w).Encode(outResponse{ID: o.id, Object: "chat.completion", Created: o.created, Model: o.model,
			Choices: []outChoice{{Message: m, FinishReason: &reason}}, Usage: u})
		return
	}
	// 终态只取得一次交付许可。保留 SSE 分帧，在同一次写入中交付余文、工具参数与用量。
	var tail []byte
	if rest, rr := remainder(model.Text(resp.Content), o.text), remainder(resp.Reasoning, o.reasoning); rest != "" || rr != "" {
		m := &outMessage{ReasoningContent: rr}
		if rest != "" {
			m.Content = &rest
		}
		if !o.started && len(tail) == 0 {
			m.Role = "assistant"
		}
		tail = o.appendChunk(tail, []outChoice{{Delta: m}}, nil)
	}
	if len(calls) > 0 {
		m := &outMessage{ToolCalls: calls}
		if !o.started && len(tail) == 0 {
			m.Role = "assistant"
		}
		tail = o.appendChunk(tail, []outChoice{{Delta: m}}, nil)
	}
	tail = o.appendChunk(tail, []outChoice{{Delta: &outMessage{}, FinishReason: &reason}}, nil)
	if o.usage {
		tail = o.appendChunk(tail, []outChoice{}, u)
	}
	o.send(append(tail, "data: [DONE]\n\n"...))
}

func remainder(full, sent string) string {
	if rest, ok := strings.CutPrefix(full, sent); ok {
		return rest
	}
	return full
}

func (o *responder) fail(status int, code string) {
	if o.writeErr != nil {
		return
	}
	o.setWriteDeadline()
	if !o.started {
		writeError(o.w, status, code, "the model call failed")
		return
	}
	b, _ := json.Marshal(errorBody(code, "the model call failed"))
	_, _ = fmt.Fprintf(o.w, "data: %s\n\n", b)
}

func errorBody(code, msg string) map[string]any {
	return map[string]any{"error": map[string]string{"message": msg, "type": code, "code": code}}
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(errorBody(code, msg))
}
